"""PostgreSQL 统计快照与采样：量化不同 Server 版本在同一负载下的写放大、事务量、锁冲突和表级膨胀。

不依赖宿主机上的 PG 驱动：查询通过一条 psql 命令执行（默认 docker exec 进 PG 容器），
每条查询只返回一个 JSON 值（一行一列），由本脚本解析。三种用法：

    # 快照：压测开始前、结束后各一次，输出 JSON
    python telemetry/pg_stats.py snapshot --psql "docker exec -i pg-368 psql -U prefect -d prefect" --out before.json
    # 做差：两次快照之间各计数器 / 体积的增量，输出文字表 + CSV
    python telemetry/pg_stats.py diff before.json after.json --out pg_write_amp.csv
    # 多版本对比：把几个版本的增量 CSV 并成一张表（每个版本一列）
    python telemetry/pg_stats.py compare 3.6.8=data/pg-write-amp-368/pg_delta.csv 3.9.6=.../pg_delta.csv
    # 连续采样：连接数（实例级）、事务速率、WAL 速率、锁等待，每 --interval 秒一行 CSV
    python telemetry/pg_stats.py sample --psql "..." --interval 5 --duration 16m --out pg_stats.csv

写放大最直观的口径是 WAL 生成量：pg_wal_lsn_diff(结束 LSN, 开始 LSN)。
装了 pg_stat_statements（postgresql.conf 里 shared_preload_libraries=pg_stat_statements，
再 CREATE EXTENSION pg_stat_statements）时，快照会多带一份按语句的统计（WAL 最多的 200 条），可以把 WAL 归因到具体 SQL。
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import shlex
import subprocess
import sys
import time
import unicodedata
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

MIB = 1024 * 1024

# 表级统计：pg_stat_user_tables 的计数器 + 三种体积口径
TABLE_STATS = """
select coalesce(json_agg(t), '[]'::json) from (
    select s.relname,
           s.seq_scan, s.idx_scan,
           s.n_tup_ins, s.n_tup_upd, s.n_tup_del, s.n_tup_hot_upd,
           s.n_live_tup, s.n_dead_tup,
           s.vacuum_count, s.autovacuum_count, s.analyze_count,
           pg_relation_size(s.relid) as heap_bytes,
           pg_indexes_size(s.relid) as index_bytes,
           pg_total_relation_size(s.relid) as total_bytes
    from pg_stat_user_tables s
    order by pg_total_relation_size(s.relid) desc
) t
"""
INDEX_STATS = """
select coalesce(json_agg(t), '[]'::json) from (
    select t.relname as table_name, i.relname as index_name, i.idx_scan,
           pg_relation_size(i.indexrelid) as bytes
    from pg_stat_user_indexes i
    join pg_stat_user_tables t on t.relid = i.relid
    order by pg_relation_size(i.indexrelid) desc
) t
"""
STATEMENT_STATS = """
select coalesce(json_agg(t), '[]'::json) from (
    select queryid, left(query, 300) as query, calls, rows,
           round(total_exec_time::numeric, 1) as total_exec_time_ms,
           shared_blks_dirtied, shared_blks_written, temp_blks_written,
           wal_records, wal_fpi, wal_bytes
    from pg_stat_statements
    order by wal_bytes desc
    limit 200
) t
"""
# 语句级统计只保留 WAL 最多的 200 条：同一条语句的不同绑定参数变体各占一行，
# 留少了会被大批量 UPDATE 的变体挤满，别的语句就归因不到。
# 连接数、状态分布、锁等待是实例级的（共用一个 PG 时要看所有库的合计）；
# 事务数、死锁、临时文件是当前库的，WAL 的 LSN 本来就是实例级的。
ACTIVITY = """
select json_build_object(
    'connections', (select count(*) from pg_stat_activity
                    where backend_type = 'client backend' and datname is not null),
    'by_state', (select coalesce(json_object_agg(coalesce(state, 'unknown'), n), '{}'::json)
                 from (select state, count(*) as n from pg_stat_activity
                       where backend_type = 'client backend' and datname is not null
                       group by state) s),
    'lock_waits', (select count(*) from pg_locks where not granted),
    'deadlocks', (select deadlocks from pg_stat_database where datname = current_database()),
    'wal_lsn', pg_current_wal_lsn()::text,
    'xact_commit', (select xact_commit from pg_stat_database where datname = current_database()),
    'xact_commit_total', (select sum(xact_commit) from pg_stat_database),
    'temp_bytes', (select temp_bytes from pg_stat_database where datname = current_database())
)
"""
# xact_commit 是当前库的（给 diff 用）；xact_commit_total 是全实例各库的合计（给 sample 用：
# 采样通常连 postgres 库，看的是整个实例的繁忙程度）。


def parse_duration(text: str) -> float:
    units = {"s": 1.0, "m": 60.0, "h": 3600.0}
    raw = text.strip().lower()
    try:
        return float(raw[:-1]) * units[raw[-1]] if raw and raw[-1] in units else float(raw)
    except (KeyError, ValueError):
        raise argparse.ArgumentTypeError(f"无法解析时长 {text!r}（示例：90s、20m、1.5h）") from None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PostgreSQL 统计快照 / 做差 / 采样。")
    commands = parser.add_subparsers(dest="command", required=True)

    snapshot = commands.add_parser("snapshot", help="采一份统计快照，输出 JSON")
    snapshot.add_argument("--psql", required=True, help='执行查询的 psql 命令，例如 "docker exec -i pg-368 psql -U prefect -d prefect"')
    snapshot.add_argument("--label", default="", help="快照的备注（例如版本号），写进 JSON")
    snapshot.add_argument("--out", default=None, help="输出路径（默认只打印到 stdout）")
    snapshot.add_argument("--reset", action="store_true", help="快照前把 pg_stat_statements 的计数清零（第二次快照时不要加）")

    diff = commands.add_parser("diff", help="两次快照做差")
    diff.add_argument("before")
    diff.add_argument("after")
    diff.add_argument("--out", default=None, help="增量 CSV 的输出路径（可选）")

    compare = commands.add_parser("compare", help="把几个版本的增量 CSV 并成一张对比表")
    compare.add_argument("versions", nargs="+", metavar="标签=增量CSV", help='例如 3.6.8=data/pg-write-amp-368/pg_delta.csv')
    compare.add_argument("--out", default=None, help="对比结果的输出路径（.txt；可选）")

    sample = commands.add_parser("sample", help="连续采样连接数 / 事务 / WAL / 锁等待")
    sample.add_argument("--psql", required=True)
    sample.add_argument("--interval", type=float, default=5.0, help="采样间隔，秒（默认 5）")
    sample.add_argument("--duration", type=parse_duration, default=None, help="采样时长，如 90s / 16m；不指定则一直到 Ctrl+C")
    sample.add_argument("--out", default="data/current/pg_stats.csv")
    sample.add_argument("--quiet", action="store_true", help="不打印每个采样点的摘要行")

    args = parser.parse_args(argv)
    if args.command == "sample" and args.interval <= 0:
        parser.error("--interval 必须是正数")
    if getattr(args, "psql", None) is not None:
        args.psql = shlex.split(args.psql)
    return args


def parse_values(text: str) -> list:
    """从 psql 的输出里依次读出 JSON 值（json_agg 会带换行和缩进排版，不能按行切）。"""
    decoder = json.JSONDecoder()
    values: list = []
    position = 0
    while True:
        while position < len(text) and text[position].isspace():
            position += 1
        if position >= len(text):
            return values
        value, position = decoder.raw_decode(text, position)
        values.append(value)


def query(psql: list[str], statements: list[str]) -> list:
    """依次执行每条查询；每条查询必须恰好返回一个 JSON 值（一行一列）。"""
    command = [*psql, "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1"]
    for statement in statements:
        command += ["-c", statement]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"psql 执行失败（exit {result.returncode}）：{result.stderr.strip()[:500]}")
    values = parse_values(result.stdout)
    if len(values) != len(statements):
        raise RuntimeError(f"psql 返回了 {len(values)} 个值，预期 {len(statements)} 个：{result.stdout[:300]}")
    return values


def take_snapshot(args: argparse.Namespace) -> dict:
    core = [
        "select to_json(version_num) from alembic_version",
        "select to_json(row_to_json(d)) from pg_stat_database d where datname = current_database()",
        "select to_json(pg_database_size(current_database()))",
        TABLE_STATS,
        INDEX_STATS,
        ACTIVITY,
    ]
    (has_statements,) = query(args.psql, ["select to_json(exists(select 1 from pg_extension where extname = 'pg_stat_statements'))"])
    if has_statements and args.reset:
        query(args.psql, ["select to_json(pg_stat_statements_reset())"])
    results = query(args.psql, core + ([STATEMENT_STATS] if has_statements else []))
    alembic, database, size, tables, indexes, activity = results[:6]
    return {
        "label": args.label,
        "taken_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "alembic_version": alembic,
        "database_bytes": size,
        "database": database,
        "tables": tables,
        "indexes": indexes,
        "activity": activity,
        "statements": results[6] if has_statements else [],
    }


def num(value) -> float:
    """计数器统一成 float；视图里的 NULL（例如没有索引的表的 idx_scan）按 0 算。"""
    return 0.0 if value is None else float(value)


# 语句文本里的绑定参数序号（$1、$2……）和字面 UUID 不影响“这是哪条语句”，合并统计时先抹掉
STATEMENT_KEY = re.compile(r"\$\d+\b|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def statement_key(name: str) -> str:
    return " ".join(STATEMENT_KEY.sub(lambda match: "$n" if match.group(0).startswith("$") else "<uuid>", name).split())[:90]


def lsn_to_number(lsn: str) -> int:
    high, _, low = lsn.partition("/")
    return (int(high, 16) << 32) + int(low, 16)


def display_width(text: str) -> int:
    return sum(2 if unicodedata.east_asian_width(char) in "WF" else 1 for char in text)


def render_table(headers: list[str], rows: list[list[str]]) -> list[str]:
    def pad(text: str, size: int, left: bool) -> str:
        gap = " " * max(0, size - display_width(text))
        return text + gap if left else gap + text

    table = [headers, *rows]
    widths = [max(display_width(cell) for cell in column) for column in zip(*table, strict=True)]
    lines = [pad(row[0], widths[0], True) + "  " + "  ".join(pad(cell, w, False) for cell, w in zip(row[1:], widths[1:], strict=True)) for row in table]
    lines.insert(1, "  ".join("-" * width for width in widths))
    return lines


def mib(value: float | None) -> str:
    return "-" if value is None else f"{value / MIB:,.1f}"


def count(value: float | None) -> str:
    return "-" if value is None else f"{value:,.0f}"


TABLE_KEYS = ("n_tup_ins", "n_tup_upd", "n_tup_del", "total_bytes", "heap_bytes", "index_bytes", "vacuum_count", "autovacuum_count", "idx_scan", "seq_scan")
STATEMENT_KEYS = ("calls", "rows", "wal_records", "wal_fpi", "wal_bytes", "total_exec_time_ms", "shared_blks_dirtied")


def build_diff(before: dict, after: dict) -> tuple[list[str], list[dict]]:
    """返回 (文字报告的行, CSV 行)。计数类指标取增量，存量类指标取结束值。"""
    b, a = before["database"], after["database"]
    seconds = (datetime.fromisoformat(after["taken_at"]) - datetime.fromisoformat(before["taken_at"])).total_seconds()
    wal_bytes = lsn_to_number(after["activity"]["wal_lsn"]) - lsn_to_number(before["activity"]["wal_lsn"])
    rows_csv: list[dict] = [
        {"scope": "database", "name": "wal_bytes", "before": None, "after": None, "delta": wal_bytes, "unit": "bytes"},
        {"scope": "database", "name": "database_bytes", "before": before["database_bytes"], "after": after["database_bytes"], "delta": after["database_bytes"] - before["database_bytes"], "unit": "bytes"},
    ]

    lines = [
        f"==== PostgreSQL 统计增量：{after.get('label') or ''} ====".rstrip(),
        f"快照区间 {seconds / 60:.1f} 分钟；alembic {before['alembic_version']} -> {after['alembic_version']}；"
        f"库体积 {mib(before['database_bytes'])} -> {mib(after['database_bytes'])} MB",
        "",
        "【实例 / 库级】",
    ]
    table: list[list[str]] = []
    table.append(["WAL 生成量（LSN 差）", "-", "-", f"+{wal_bytes / MIB:,.1f}", "MB"])
    table.append(["WAL 速率", "-", "-", f"{wal_bytes / MIB / (seconds / 60):,.1f}", "MB/min"])
    for label, key in (("事务提交 xact_commit", "xact_commit"), ("事务回滚 xact_rollback", "xact_rollback"), ("死锁 deadlocks", "deadlocks")):
        table.append([label, count(b[key]), count(a[key]), f"+{a[key] - b[key]:,}", ""])
        rows_csv.append({"scope": "database", "name": key, "before": b[key], "after": a[key], "delta": a[key] - b[key], "unit": ""})
    for label, key in (("元组插入 tup_inserted", "tup_inserted"), ("元组更新 tup_updated", "tup_updated"), ("元组删除 tup_deleted", "tup_deleted")):
        table.append([label, count(b[key]), count(a[key]), f"+{a[key] - b[key]:,}", ""])
        rows_csv.append({"scope": "database", "name": key, "before": b[key], "after": a[key], "delta": a[key] - b[key], "unit": ""})
    for label, key, unit in (("临时文件 temp_bytes", "temp_bytes", "MB"), ("缓冲区读取 blks_read", "blks_read", ""), ("缓冲区命中 blks_hit", "blks_hit", "")):
        scale = MIB if unit == "MB" else 1
        table.append([label, f"{b[key] / scale:,.0f}", f"{a[key] / scale:,.0f}", f"+{(a[key] - b[key]) / scale:,.0f}", unit])
        rows_csv.append({"scope": "database", "name": key, "before": b[key], "after": a[key], "delta": a[key] - b[key], "unit": unit})
    lines.extend(render_table(["指标", "before", "after", "增量", ""], table))

    before_tables = {table_["relname"]: table_ for table_ in before["tables"]}
    table_rows: list[list[str]] = []
    for after_table in after["tables"]:
        name = after_table["relname"]
        gain = {key: int(num(after_table.get(key)) - num(before_tables.get(name, {}).get(key))) for key in TABLE_KEYS}
        pre_size = num(before_tables.get(name, {}).get("total_bytes")) / MIB
        table_rows.append(
            [
                name,
                f"+{gain['n_tup_ins']:,} / +{gain['n_tup_upd']:,} / +{gain['n_tup_del']:,}",
                count(after_table["n_dead_tup"]),
                f"{pre_size:,.1f} -> {num(after_table.get('total_bytes')) / MIB:,.1f}",
                f"+{gain['total_bytes'] / MIB:,.1f}",
                f"{gain['vacuum_count']} / {gain['autovacuum_count']}",
                f"{gain['idx_scan']:,} / {gain['seq_scan']:,}",
            ]
        )
        for key in TABLE_KEYS:
            rows_csv.append({"scope": f"table:{name}", "name": key, "before": num(before_tables.get(name, {}).get(key)), "after": num(after_table.get(key)), "delta": gain[key], "unit": "bytes" if key.endswith("bytes") else ""})
    lines += ["", "【表级增量】插入 / 更新 / 删除（行）；体积 = 数据 + 索引 + TOAST；扫描 = 索引 / 顺序"]
    lines.extend(
        render_table(
            ["表", "ins / upd / del", "dead tup", "体积 before -> after (MB)", "体积增量 (MB)", "vacuum / autovacuum", "扫描 idx / seq"],
            table_rows,
        )
    )

    # 同一条语句的不同绑定参数变体（$1/$2… 的个数不同）在 pg_stat_statements 里是不同的 queryid，
    # 先按抹掉序号的语句文本合并，再排序。区间内才第一次出现的语句从 0 起算。
    before_statements = {statement["queryid"]: statement for statement in before.get("statements", [])}
    merged: dict[str, dict] = {}
    for statement in after.get("statements", []):
        pre = before_statements.get(statement["queryid"]) or dict.fromkeys(STATEMENT_KEYS, 0)
        entry = merged.setdefault(statement_key(statement["query"]), {"query": statement["query"], **dict.fromkeys(STATEMENT_KEYS, 0)})
        for key in STATEMENT_KEYS:
            entry[key] += statement[key] - pre[key]
    statement_rows = []
    rows_csv_statements = []
    for entry in sorted(merged.values(), key=lambda item: -item["wal_bytes"]):
        statement_rows.append(
            [
                entry["query"].replace("\n", " ")[:72],
                f"+{entry['calls']:,}",
                f"+{entry['rows']:,}",
                f"{entry['wal_bytes'] / MIB:,.1f}",
                f"+{entry['wal_records']:,} / +{entry['wal_fpi']:,}",
                f"{entry['total_exec_time_ms'] / 1000:,.1f}",
            ]
        )
        rows_csv_statements.append(
            {
                "scope": f"statement:{statement_key(entry['query'])}",
                "name": entry["query"].replace("\n", " ")[:120],
                "before": None, "after": None, "delta": entry["wal_bytes"], "unit": "wal_bytes",
                "calls": entry["calls"], "rows": entry["rows"],
            }
        )
    rows_csv.extend(rows_csv_statements)
    if statement_rows:
        lines += ["", "【pg_stat_statements：按 WAL 生成量排序的增量】（只含快照里保留的 Top 60 条语句）"]
        lines.extend(render_table(["语句", "calls", "rows", "WAL 增量 (MB)", "wal_records / fpi", "耗时 (s)"], statement_rows))
    return lines, rows_csv


COMPARE_TABLES = (
    "flow_run", "flow_run_state", "events", "event_resources", "log", "task_run", "task_run_state",
    "deployment", "deployment_schedule", "work_queue", "worker", "artifact", "task_run_state_history",
)
COMPARE_METRICS = (  # (显示名, CSV 里的 name, 单位)
    ("WAL 生成量（LSN 差）", "wal_bytes", "bytes"),
    ("事务提交 xact_commit", "xact_commit", ""),
    ("事务回滚 xact_rollback", "xact_rollback", ""),
    ("死锁 deadlocks", "deadlocks", ""),
    ("元组插入 tup_inserted", "tup_inserted", ""),
    ("元组更新 tup_updated", "tup_updated", ""),
    ("元组删除 tup_deleted", "tup_deleted", ""),
    ("库体积增量", "database_bytes", "bytes"),
    ("临时文件 temp_bytes", "temp_bytes", "bytes"),
)


def load_delta(path: str) -> dict[tuple[str, str], dict]:
    frame = pd.read_csv(path)
    return {(row["scope"], row["name"]): row for row in frame.to_dict("records")}


def build_compare(sources: list[tuple[str, str]]) -> list[str]:
    """把几个版本的增量 CSV 并排：行是指标，列是版本。sources 是 [(标签, 路径)]。"""
    deltas = [(label, load_delta(path)) for label, path in sources]
    labels = [label for label, _ in deltas]
    lines = [
        "==== PostgreSQL 写放大 / 事务对比 ====",
        "各版本在自己的 PG 实例上跑同一份标准负载，表中是压测区间内的增量",
        "来源：" + "；".join(f"{label} = {Path(path).name}" for label, path in sources),
        "",
    ]

    def value(delta: dict, scope: str, name: str) -> float | None:
        row = delta.get((scope, name))
        return None if row is None else float(row["delta"])

    def table(title: str, rows: list[tuple[str, str, str, str]]) -> None:
        lines.append(f"【{title}】")
        cells: list[list[str]] = []
        for label, scope, name, unit in rows:
            values = [value(delta, scope, name) for _, delta in deltas]
            cells.append([label] + [scaled(cell, unit) for cell in values])
        lines.extend(render_table(["指标", *labels], cells))
        lines.append("")

    def scaled(cell: float | None, unit: str) -> str:
        if cell is None:
            return "-"
        return f"{cell / MIB:,.1f} MB" if unit == "bytes" else f"{cell:,.0f}"

    table("实例 / 库级", [(label, "database", name, unit) for label, name, unit in COMPARE_METRICS])
    table_rows = []
    for name in COMPARE_TABLES:
        table_rows.append((f"{name} 插入", f"table:{name}", "n_tup_ins", ""))
        table_rows.append((f"{name} 更新", f"table:{name}", "n_tup_upd", ""))
        table_rows.append((f"{name} 体积增量", f"table:{name}", "total_bytes", "bytes"))
    table("表级（行数增量 / 体积增量）", table_rows)

    # 语句级：把各版本里 WAL 增量最大的语句并到一起
    statements: dict[str, dict[str, float]] = {}
    for label, delta in deltas:
        for (scope, name), row in delta.items():
            if scope.startswith("statement:"):
                key = statement_key(name)
                statements.setdefault(key, {})[label] = statements.get(key, {}).get(label, 0.0) + float(row["delta"]) / MIB
    ranked = sorted(statements.items(), key=lambda item: -max(item[1].values()))[:12]
    lines.append("【pg_stat_statements：WAL 增量最大的语句 (MB)】")
    cells = [[key, *(f"{statement.get(label, 0.0):,.1f}" for label in labels)] for key, statement in ranked]
    lines.extend(render_table(["语句（截断）", *labels], cells))
    total_statement_wal = {label: sum(statement.get(label, 0.0) for statement in statements.values()) for label in labels}
    lines.append("（只统计快照里保留的 Top 60 条语句；合计 " + "，".join(f"{label} {total:,.1f} MB" for label, total in total_statement_wal.items()) + "）")
    return lines


def write_csv(path: Path, rows: list[dict]) -> None:
    fields: list[str] = []
    for row in rows:
        fields.extend(key for key in row if key not in fields)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, restval="")
        writer.writeheader()
        writer.writerows(rows)


def sample_loop(args: argparse.Namespace) -> int:
    import signal

    running = True

    def stop(*_: object) -> None:
        nonlocal running
        running = False

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, stop)

    columns = ["ts", "elapsed_s", "connections", "active", "idle_in_transaction", "lock_waits", "xact_per_s", "wal_mb_per_s"]
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    previous: dict | None = None
    rows = 0
    with out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, restval="")
        writer.writeheader()
        while running and (args.duration is None or time.perf_counter() - started < args.duration):
            now = time.perf_counter()
            try:
                (activity,) = query(args.psql, [ACTIVITY])
            except (RuntimeError, OSError) as exc:
                print(f"[pg_stats] 查询失败，跳过本拍: {exc}", file=sys.stderr, flush=True)
                previous = None
                activity = None
            row: dict = {"ts": datetime.now(UTC).isoformat(timespec="seconds"), "elapsed_s": round(now - started, 1)}
            if activity is not None:
                dt = now - previous["at"] if previous else 0.0
                by_state = activity["by_state"]
                row.update(
                    connections=activity["connections"],
                    active=by_state.get("active", 0),
                    idle_in_transaction=by_state.get("idle in transaction", 0),
                    lock_waits=activity["lock_waits"],
                    xact_per_s=round((activity["xact_commit_total"] - previous["xact_commit"]) / dt, 1) if previous and dt > 0 else "",
                    wal_mb_per_s=round((lsn_to_number(activity["wal_lsn"]) - previous["wal_lsn"]) / MIB / dt, 3) if previous and dt > 0 else "",
                )
                previous = {"at": now, "xact_commit": activity["xact_commit_total"], "wal_lsn": lsn_to_number(activity["wal_lsn"])}
            writer.writerow({key: row.get(key, "") for key in columns})
            handle.flush()
            rows += 1
            if not args.quiet:
                print(
                    f"[+{row['elapsed_s']:>7.1f}s] connections={row.get('connections')} active={row.get('active')}"
                    f" idle_in_tx={row.get('idle_in_transaction')} lock_waits={row.get('lock_waits')}"
                    f" xact/s={row.get('xact_per_s')} WAL={row.get('wal_mb_per_s')} MB/s",
                    flush=True,
                )
            if not running or (args.duration is not None and time.perf_counter() - started >= args.duration):
                break
            time.sleep(max(0.0, args.interval - (time.perf_counter() - now)))
    print(f"CSV: {out}（{rows} 个采样点）")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.command == "snapshot":
        snapshot = take_snapshot(args)
        text = json.dumps(snapshot, ensure_ascii=False, indent=1)
        if args.out:
            Path(args.out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.out).write_text(text + "\n", encoding="utf-8")
            print(f"快照已写入 {args.out}（alembic {snapshot['alembic_version']}，{len(snapshot['tables'])} 张表）")
        else:
            print(text)
        return 0
    if args.command == "diff":
        before = json.loads(Path(args.before).read_text(encoding="utf-8"))
        after = json.loads(Path(args.after).read_text(encoding="utf-8"))
        lines, rows = build_diff(before, after)
        text = "\n".join(lines)
        print(text)
        if args.out:
            write_csv(Path(args.out), rows)
            print(f"\n增量 CSV 已写入 {args.out}")
        return 0
    if args.command == "compare":
        sources = []
        for spec in args.versions:
            label, sep, path = spec.partition("=")
            if not sep or not Path(path).is_file():
                sys.exit(f"compare 的参数应为 标签=增量CSV 且文件存在，收到 {spec!r}")
            sources.append((label, path))
        text = "\n".join(build_compare(sources))
        print(text)
        if args.out:
            Path(args.out).write_text(text + "\n", encoding="utf-8")
            print(f"\n对比结果已写入 {args.out}")
        return 0
    return sample_loop(args)


if __name__ == "__main__":
    sys.exit(main())
