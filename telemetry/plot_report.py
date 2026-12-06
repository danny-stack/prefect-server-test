"""把 collector / loadgen 落下的 CSV 画成 A/B 对照图，并输出一份可量化的文字摘要。

必选输入是 telemetry/collector.py 的 metrics.csv；事件风暴、调度压测、强杀时间线三类 CSV
存在就一并纳入（不存在就跳过并提示）。不同量纲的指标各占一个面板，不使用双 Y 轴。

图内文字用英文，是为了不依赖本机是否安装中文字体；文字摘要（report.txt）用中文。

用法：
    python telemetry/plot_report.py                      # 读取 data/current/ 下的全部 CSV
    python telemetry/plot_report.py --metrics data/run1/metrics.csv --out data/run1/report.png
"""
from __future__ import annotations

import argparse
import math
import sys
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.ticker import MaxNLocator  # noqa: E402

DATA_DIR = Path("data/current")

# 图表外观：文字 / 网格 / 坐标轴用中性墨色，数据是唯一“响”的东西
INK = {
    "primary": "#0b0b0b",
    "secondary": "#52514e",
    "muted": "#898781",
    "grid": "#e1e0d9",
    "axis": "#c3c2b7",
    "surface": "#fcfcfb",
}
# 分类色按参考调色板的固定槽位顺序取用，不循环、不现造。
# 颜色跟随实体：槽位 1 蓝 = 对照组 A，槽位 2 绿 = 实验组 B 及其后端 Redis。
CONTROL, EXPERIMENT = "#2a78d6", "#008300"
SERIES_COLORS = (CONTROL, EXPERIMENT, "#e87ba4", "#eda100", "#1baf7a", "#eb6834", "#4a3aa7", "#e34948")
# 状态色只用于 OOM 这类“状态”标记，并且总是带文字标签，绝不单靠颜色表意
STATUS_CRITICAL = "#d03b3b"
SOLID, DASHED = "-", (0, (5, 3))

# 颜色跟随实体：每个容器 / 压测目标有固定的槽位，不随列顺序或本轮出现了哪几组而变。
# 槽位就是参考调色板的固定顺序（蓝 / 绿 / 品红 / 黄 / 青 / 橙 / 紫 / 红）：
#   A / B / C / D 四组占前四个（前四个槽位通过了全配对校验）；
#   组合乙的 F（青）和 E（紫）单独挑过：和 B 的绿同图时三者两两可分（绿 + 橙在红绿色盲下分不开，所以没用橙）。
SERVER_SLOTS = {"server-mem": 0, "server-redis": 1, "server-mem-3629": 2, "server-mem-396": 3, "server-redis-3629": 4, "server-redis-396": 6}
TARGET_SLOTS = {"mem": 0, "redis": 1, "mem3629": 2, "mem396": 3, "redis3629": 4, "redis396": 6}
STACK_LABEL = {
    "server-mem": "A · server-mem (3.6.8, in-memory)",
    "server-redis": "B · server-redis (3.6.8 + prefect-redis 0.2.11)",
    "server-mem-3629": "C · server-mem-3629 (3.6.29, in-memory)",
    "server-mem-396": "D · server-mem-396 (3.9.6, in-memory)",
    "server-mem-368-320m": "A · 3.6.8 in-memory (320m round)",
    "server-redis-3629": "F · server-redis-3629 (3.6.29 + prefect-redis 0.2.11)",
    "server-redis-396": "E · server-redis-396 (3.9.6 + prefect-redis 0.3.2)",
}
TARGET_KIND = {
    "mem": "A · 3.6.8 in-memory",
    "redis": "B · 3.6.8 + Redis",
    "mem3629": "C · 3.6.29 in-memory",
    "mem396": "D · 3.9.6 in-memory",
    "redis3629": "F · 3.6.29 + Redis",
    "redis396": "E · 3.9.6 + Redis",
}
# 不属于任何实验组的基础设施容器（共用的 PostgreSQL）：用弱化的灰，不占分类色槽位
INFRA_COLOR = INK["muted"]
# 分段斜率的段长与“预热基线”的时刻（分钟，相对 collector 起点）
SEGMENT_MINUTES = 5.0
WARMUP_MINUTES = 5.0


@dataclass
class Panel:
    """一个面板 = 一个量纲。series 是 (列名, 图例文字, 颜色, 线型) 的列表。"""

    source: str  # 对应哪份 CSV：metrics / events / churn
    title: str
    ylabel: str
    series: list[tuple[str, str, str, str]] = field(default_factory=list)
    threshold: str | None = None  # 参考线取值的列（内存上限 / maxmemory）
    threshold_label: str = ""
    zero_base: bool = True


@dataclass
class Source:
    frame: pd.DataFrame
    x: np.ndarray  # 相对 collector 起点的分钟数


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="绘制 A/B 内存曲线与 Redis 水位对照图，并输出文字摘要。")
    parser.add_argument("--metrics", default=str(DATA_DIR / "metrics.csv"), help="collector.py 的 CSV（必选）")
    parser.add_argument("--events", default=str(DATA_DIR / "event_storm.csv"), help="event_storm.py 的 CSV（可选）")
    parser.add_argument("--churn", default=str(DATA_DIR / "deployment_churn.csv"), help="deployment_churn.py 的 CSV（可选）")
    parser.add_argument("--chaos", default=str(DATA_DIR / "chaos_kills.csv"), help="chaos_kill.sh 的 CSV（可选）")
    parser.add_argument("--redis-restarts", default=str(DATA_DIR / "redis_restarts.csv"), help="redis_restart.sh 的 CSV（可选）")
    parser.add_argument("--out", default=str(DATA_DIR / "report.png"), help="图片输出路径")
    parser.add_argument("--title", default="Prefect 3.6.8: in-memory (A) vs prefect-redis 0.2.11 + Redis 8.0 (B)", help="图标题")
    parser.add_argument("--smooth", type=int, default=1, help="滑动均值窗口（采样点数），1 表示画原始值（默认 1）")
    args = parser.parse_args(argv)
    if args.smooth < 1:
        parser.error("--smooth 必须 >= 1")
    return args


# ---------------------------------------------------------------- 读取数据


def discover_servers(metrics: pd.DataFrame) -> list[tuple[str, str]]:
    """从列名里找出被采样的容器：返回 (列前缀, 容器名)，保持列顺序。"""
    prefixes: list[str] = []
    for column in metrics.columns:
        if column.startswith("server_") and column.endswith("_rss_mb"):
            prefix = column[: -len("_rss_mb")]
            if prefix not in prefixes:
                prefixes.append(prefix)
    if not prefixes:
        sys.exit("metrics CSV 里找不到 server_*_rss_mb 列，请确认它来自 telemetry/collector.py")
    return [(prefix, prefix.replace("_", "-")) for prefix in prefixes]


def color_slots(keys: list[str], fixed: dict[str, int]) -> list[int]:
    """给每个实体分配调色板槽位：有固定槽位的用固定槽位，其余按出现顺序取还没被占用的。"""
    used = {fixed[key] for key in keys if key in fixed}
    slots: list[int] = []
    for key in keys:
        if key in fixed:
            slots.append(fixed[key])
            continue
        slot = next(i for i in range(len(SERIES_COLORS)) if i not in used)
        used.add(slot)
        slots.append(slot)
    return slots


def discover_redis(metrics: pd.DataFrame) -> list[tuple[str, str, str]]:
    """从列名里找出被采样的 Redis 实例：返回 (列前缀, 所属 Server 容器名, 颜色)。

    前缀为空的是主实例（server-redis 的后端）；其余是 collector 的 --extra-redis 带进来的，
    前缀就是使用它的 Server 容器名。Redis 用它所属 Server 的颜色，读图时一眼能对上是哪一组。
    """
    found: list[tuple[str, str, str]] = []
    for column in metrics.columns:
        if column.endswith("redis_used_mem_mb"):
            prefix = column[: -len("redis_used_mem_mb")]
            owner = "server-redis" if not prefix else prefix.rstrip("_").replace("_", "-")
            slot = SERVER_SLOTS.get(owner)
            found.append((prefix, owner, SERIES_COLORS[slot] if slot is not None else EXPERIMENT))
    return found


def discover_targets(frame: pd.DataFrame, suffix: str) -> list[str]:
    """从 loadgen 的 CSV 里找出压测目标 label（mem / redis），保持列顺序。"""
    labels: list[str] = []
    for column in frame.columns:
        if column.endswith(suffix):
            label = column[: -len(suffix)]
            if label not in labels:
                labels.append(label)
    return labels


def load_sources(args: argparse.Namespace) -> dict[str, Source]:
    metrics_path = Path(args.metrics)
    if not metrics_path.is_file():
        sys.exit(f"找不到 {metrics_path}，请先运行 telemetry/collector.py")
    metrics = pd.read_csv(metrics_path)
    if len(metrics) < 2:
        sys.exit(f"{metrics_path} 只有 {len(metrics)} 行，至少需要 2 个采样点才能出图")
    t0 = pd.to_datetime(metrics["ts"], utc=True).iloc[0]
    sources = {"metrics": Source(metrics, metrics["elapsed_s"].to_numpy(dtype=float) / 60.0)}
    for key, path, label in (
        ("events", Path(args.events), "event_storm.py"),
        ("churn", Path(args.churn), "deployment_churn.py"),
    ):
        if not path.is_file():
            print(f"提示：未找到 {path}（{label}），跳过对应面板", file=sys.stderr)
            continue
        frame = pd.read_csv(path)
        if frame.empty or "ts" not in frame:
            print(f"提示：{path} 没有数据行，跳过对应面板", file=sys.stderr)
            continue
        elapsed = pd.to_datetime(frame["ts"], utc=True) - t0
        sources[key] = Source(frame, elapsed.dt.total_seconds().to_numpy(dtype=float) / 60.0)
    return sources


def load_event_marks(args: argparse.Namespace, sources: dict[str, Source], servers: list[tuple[str, str]]) -> list[tuple[float, str]]:
    """返回 [(分钟, 标签)]：OOM 发生点 + 强杀 / Redis 停机时间线，用于在所有面板上画竖线。"""
    marks: list[tuple[float, str]] = []
    metrics = sources["metrics"]
    for prefix, name in servers:
        column = f"{prefix}_oom_count"
        if column not in metrics.frame:
            continue
        counts = metrics.frame[column].ffill().bfill().to_numpy(dtype=float)
        for index in np.flatnonzero(np.diff(counts) > 0) + 1:
            marks.append((float(metrics.x[index]), f"OOM kill · {name}"))
    chaos_path = Path(args.chaos)
    if chaos_path.is_file() and "ts_kill" in pd.read_csv(chaos_path, nrows=0).columns:
        chaos = pd.read_csv(chaos_path)
        t0 = pd.to_datetime(metrics.frame["ts"], utc=True).iloc[0]
        for value in pd.to_datetime(chaos["ts_kill"], utc=True).dropna():
            marks.append((float((value - t0).total_seconds() / 60.0), "SIGKILL"))
    restart_path = Path(args.redis_restarts)
    if restart_path.is_file() and "ts_down" in pd.read_csv(restart_path, nrows=0).columns:
        restarts = pd.read_csv(restart_path)
        t0 = pd.to_datetime(metrics.frame["ts"], utc=True).iloc[0]
        for value in pd.to_datetime(restarts["ts_down"], utc=True).dropna():
            marks.append((float((value - t0).total_seconds() / 60.0), "Redis down"))
    return sorted(marks)


# ---------------------------------------------------------------- 画图


def smooth(values: np.ndarray, window: int) -> np.ndarray:
    if window <= 1:
        return values
    return pd.Series(values).rolling(window, min_periods=max(1, window // 2)).mean().to_numpy()


def style_axes(ax: plt.Axes) -> None:
    ax.set_facecolor(INK["surface"])
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(INK["axis"])
        ax.spines[side].set_linewidth(0.8)
    ax.tick_params(colors=INK["muted"], labelsize=9, length=3, width=0.8)
    ax.grid(True, axis="y", color=INK["grid"], linewidth=0.6, linestyle="-")
    ax.set_axisbelow(True)
    ax.yaxis.label.set_color(INK["secondary"])
    ax.xaxis.label.set_color(INK["secondary"])
    ax.title.set_color(INK["primary"])


def draw_marks(ax: plt.Axes, marks: list[tuple[float, str]], label: bool) -> None:
    """OOM / 强杀时刻的竖线：细、半透明；文字标签只画在第一个面板的绘图区内。"""
    for position, text in marks:
        color = STATUS_CRITICAL if text.startswith("OOM") else INK["secondary"]
        linestyle = DASHED if text.startswith("Redis down") else SOLID
        ax.axvline(position, color=color, linewidth=0.9, alpha=0.45, linestyle=linestyle, zorder=2)
        if label:
            # 贴在竖线左侧、绘图区顶部内侧，避免压到面板标题
            ax.text(
                position, 0.985, text, transform=ax.get_xaxis_transform(),
                rotation=90, ha="right", va="top", fontsize=7.5, color=INK["secondary"], zorder=4,
            )


def label_line_ends(ax: plt.Axes, lines: list[plt.Line2D]) -> None:
    """末端直接标数值，从高到低逐个判断：与上一个已标的数值在像素上挨得不足两行字高就不标，交给图例。

    线的末端彼此分得开时每条都有直标；几条线在右端汇合时只标得上其中几条——硬把标签错开会
    让读者对不上线，所以宁可少标（图例始终在）。
    """
    ends = []
    for line in lines:
        values = np.asarray(line.get_ydata(), dtype=float)
        if values.size and np.isfinite(values[-1]):
            ends.append(float(values[-1]))
    if len(ends) < 2:
        return
    ymin, ymax = ax.get_ylim()
    figure = ax.get_figure()
    axes_height_px = ax.get_position().height * figure.get_figheight() * figure.get_dpi()
    text_height_px = 8.5 * figure.get_dpi() / 72
    labeled: list[float] = []
    for value in sorted(ends, reverse=True):
        if any(abs(value - other) / (ymax - ymin) * axes_height_px < 2 * text_height_px for other in labeled):
            continue
        labeled.append(value)
        ax.annotate(
            f"{value:,.0f}", (1.0, value), xycoords=ax.get_yaxis_transform(),
            xytext=(5, 0), textcoords="offset points", va="center",
            fontsize=8.5, color=INK["secondary"], annotation_clip=False,
        )


def draw_panel(ax: plt.Axes, panel: Panel, sources: dict[str, Source], marks: list[tuple[float, str]], args: argparse.Namespace, first: bool) -> None:
    style_axes(ax)
    span = ax.get_subplotspec().colspan
    full_width = span.stop - span.start == 2
    # 标题下方留出一行给图例：图例画在绘图区外，不压数据
    ax.set_ylabel(panel.ylabel, fontsize=9)
    source = sources[panel.source]

    top, bottom = 0.0, math.inf
    lines: list[plt.Line2D] = []
    for column, legend, color, linestyle in panel.series:
        if column not in source.frame:
            continue
        values = source.frame[column].to_numpy(dtype=float)
        (line,) = ax.plot(
            source.x, smooth(values, args.smooth), color=color, linewidth=2, linestyle=linestyle,
            solid_capstyle="round", solid_joinstyle="round", label=legend, zorder=3,
        )
        lines.append(line)
        finite = values[np.isfinite(values)]
        if finite.size:
            top = max(top, float(finite.max()))
            bottom = min(bottom, float(finite.min()))

    threshold_value = None
    if panel.threshold and panel.threshold in source.frame:
        thresholds = source.frame[panel.threshold].dropna()
        if not thresholds.empty:
            threshold_value = float(thresholds.iloc[0])
            ax.axhline(threshold_value, color=INK["muted"], linewidth=1.0, linestyle=(0, (4, 3)), zorder=2)
            ax.text(
                1.0, threshold_value, f" {panel.threshold_label} {threshold_value:,.0f}",
                transform=ax.get_yaxis_transform(), ha="right", va="bottom", fontsize=8, color=INK["secondary"],
            )

    # 从 0 起的 Y 轴：曲线离上限多远一眼可见；延迟类面板不从 0 起，免得细节被压平
    ceiling = max(top, threshold_value or 0.0)
    if ceiling <= 0:
        # 还没有数据的面板：给一个 0～1 的整数刻度占位
        ax.set_ylim(0, 1)
        ax.set_yticks([0, 1])
    elif panel.zero_base or bottom <= 0:
        ax.set_ylim(0, ceiling * 1.12)
        if ceiling <= 12:  # 小计数的面板只出整数刻度，避免出现 1.5 / 2.0
            ax.yaxis.set_major_locator(MaxNLocator(integer=True, nbins=7))
    else:
        padding = 0.1 * (top - bottom) or 0.1 * top
        ax.set_ylim(max(0.0, bottom - padding), ceiling + padding)

    # 图例放在标题和绘图区之间，不压数据；通栏面板一行最多 4 项，半宽面板最多 2 项，多了就换行
    columns = min(len(lines), 4 if full_width else 2) if lines else 1
    rows = max(1, math.ceil(len(lines) / columns))
    ax.set_title(panel.title, loc="left", fontsize=11, fontweight="bold", pad=(28 if first else 26) + 15 * (rows - 1))
    if len(lines) >= 2:
        # 两个及以上序列：图例永远在；末端数值标签只画彼此不重叠的那些
        ax.legend(
            loc="lower left", bbox_to_anchor=(0.0, 1.0), ncol=columns, frameon=False, fontsize=9,
            labelcolor=INK["secondary"], borderaxespad=0.2, borderpad=0.0, handlelength=1.8, columnspacing=1.6,
        )
        label_line_ends(ax, lines)

    draw_marks(ax, marks, label=first)
    # 短实验按 0.5 分钟出刻度、长实验按整数分钟，刻度文字去掉多余的 0
    ax.xaxis.set_major_locator(MaxNLocator(nbins=10, steps=[1, 2, 2.5, 5, 10]))
    ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda value, _: f"{value:g}"))
    ax.tick_params(labelbottom=False)  # 只在最底排显示时间刻度，见 render()


def build_panels(servers: list[tuple[str, str]], sources: dict[str, Source]) -> list[Panel]:
    metrics = sources["metrics"].frame
    slots = color_slots([name for _, name in servers], SERVER_SLOTS)

    def stack(metric: str, linestyle: str = SOLID) -> list[tuple[str, str, str, str]]:
        return [
            (f"{prefix}_{metric}", STACK_LABEL.get(name, name), SERIES_COLORS[slot], linestyle)
            for (prefix, name), slot in zip(servers, slots, strict=True)
        ]

    # PostgreSQL 容器：--containers 里带上它时才有这些列（容器名形如 <项目>-postgres-1 或 pg-single-368）
    infra_prefix = next(
        (column[: -len("_rss_mb")] for column in metrics.columns
         if column.endswith("_rss_mb") and ("postgres" in column or column.startswith("pg_"))),
        None,
    )

    def infra(metric: str) -> list[tuple[str, str, str, str]]:
        if infra_prefix is None or f"{infra_prefix}_{metric}" not in metrics:
            return []
        return [(f"{infra_prefix}_{metric}", infra_prefix.replace("_", "-"), INFRA_COLOR, SOLID)]

    panels = [
        Panel(
            "metrics",
            "Server container memory (working set, as in docker stats)",
            "MiB",
            stack("rss_mb"),
            threshold=f"{servers[0][0]}_limit_mb",
            threshold_label="memory limit",
        ),
        Panel("metrics", "Server anonymous memory (page cache excluded)", "MiB", stack("anon_mb")),
    ]
    if any(f"{prefix}_cpu_pct" in metrics for prefix, _ in servers) or infra("cpu_pct"):
        panels.append(
            Panel(
                "metrics",
                "Container CPU (100% = one full core)",
                "%",
                stack("cpu_pct") + infra("cpu_pct"),
            )
        )
    if infra("rss_mb"):
        panels.append(Panel("metrics", "PostgreSQL container memory", "MiB", infra("rss_mb")))
    redis_targets = discover_redis(metrics)

    def redis_series(metric: str) -> list[tuple[str, str, str, str]]:
        # 每个 Redis 实例一条线；只采了主实例时就是一条
        # 图例要短：半宽面板一行只放得下两个
        return [
            (f"{prefix}redis_{metric}", f"{STACK_LABEL.get(owner, owner).split(' ')[0]} · Redis of {owner}", color, SOLID)
            for prefix, owner, color in redis_targets
        ]

    if redis_targets:
        panels += [
            Panel(
                "metrics",
                "Redis used_memory",
                "MiB",
                redis_series("used_mem_mb"),
                threshold="redis_maxmemory_mb" if "redis_maxmemory_mb" in metrics else None,
                threshold_label="maxmemory · noeviction",
            ),
            Panel("metrics", "events stream length (XLEN)", "entries", redis_series("events_xlen")),
            Panel("metrics", "ephemeral-* consumer groups on events", "groups", redis_series("ephemeral_groups")),
            Panel("metrics", "events stream pending entries", "entries", redis_series("events_pending")),
            Panel("metrics", "Docket keys in Redis DB 1", "keys", redis_series("docket_keys")),
        ]

    if "events" in sources:
        targets = discover_targets(sources["events"].frame, "_eps")

        slots = color_slots(targets, TARGET_SLOTS)

        def per_target(metric: str, suffix: str = "", linestyle: str = SOLID) -> list[tuple[str, str, str, str]]:
            return [
                (
                    f"{label}_{metric}",
                    f"{label} · {TARGET_KIND[label]}{suffix}" if label in TARGET_KIND else f"{label}{suffix}",
                    SERIES_COLORS[slot],
                    linestyle,
                )
                for label, slot in zip(targets, slots, strict=True)
            ]

        panels += [
            Panel("events", "Event storm: events accepted per second", "events/s", per_target("eps")),
            Panel("events", "Event storm: p95 latency of POST /api/events", "ms", per_target("p95_ms"), zero_base=False),
            Panel("events", "WebSocket subscribers: events received per second", "events/s", per_target("ws_rxps")),
            Panel(
                "events",
                "Event storm: batches not accepted per interval",
                "batches",
                per_target("err") + per_target("skipped", " (skipped)", DASHED),
            ),
        ]

    if "churn" in sources:
        targets = discover_targets(sources["churn"].frame, "_hb_ok")

        slots = color_slots(targets, TARGET_SLOTS)

        def per_target(metric: str) -> list[tuple[str, str, str, str]]:
            return [
                (f"{label}_{metric}", f"{label} · {TARGET_KIND[label]}" if label in TARGET_KIND else label, SERIES_COLORS[slot], SOLID)
                for label, slot in zip(targets, slots, strict=True)
            ]

        panels += [
            Panel("churn", "Deployment churn: worker heartbeats OK per interval", "heartbeats", per_target("hb_ok")),
            Panel("churn", "Deployment churn: heartbeat p95 latency", "ms", per_target("hb_p95_ms"), zero_base=False),
            Panel("churn", "Deployment churn: flow runs in SCHEDULED state", "runs", per_target("runs_scheduled")),
            Panel("churn", "Deployment churn: flow runs in LATE state", "runs", per_target("runs_late")),
        ]
    return panels


def render(panels: list[Panel], sources: dict[str, Source], marks: list[tuple[float, str]], args: argparse.Namespace) -> plt.Figure:
    """前 2 个面板通栏，其余两列排布；全部共享时间轴。"""
    rest_rows = math.ceil((len(panels) - 2) / 2)
    total_rows = 2 + rest_rows
    height_in = 4.0 + 2.9 + 2.6 * rest_rows + 0.9
    figure = plt.figure(figsize=(14, height_in), facecolor=INK["surface"])
    # 页眉（图题 + 副标题 + 第一个面板的标题和图例）按英寸留白：图矮的时候按比例留会不够
    header_in = 1.6
    # 右侧留出约 105px 给末端的数值标签（6 位数带千分位也不被裁掉）
    figure.subplots_adjust(left=0.055, right=0.95, top=1 - header_in / height_in, bottom=0.05)
    grid = figure.add_gridspec(
        total_rows, 2, height_ratios=[1.3, 1.0] + [1.0] * rest_rows, hspace=0.5,
        # 两列之间要放得下左面板的末端数值标签和右面板的 Y 轴刻度文字
        wspace=0.27,
    )
    slots = [figure.add_subplot(grid[0, :])]
    slots.append(figure.add_subplot(grid[1, :], sharex=slots[0]))
    for index in range(len(panels) - 2):
        slots.append(figure.add_subplot(grid[2 + index // 2, index % 2], sharex=slots[0]))

    for index, (panel, ax) in enumerate(zip(panels, slots, strict=True)):
        draw_panel(ax, panel, sources, marks, args, first=index == 0)

    # 时间轴只覆盖 collector 的采样区间（压测 CSV 若更早开始，早于 0 的部分也带上）
    starts = [float(np.nanmin(source.x)) for source in sources.values()]
    slots[0].set_xlim(min(0.0, min(starts)), max(float(sources["metrics"].x[-1]) * 1.02, 1.0))

    # 只有最下面一排显示时间刻度与轴标题
    for ax in slots:
        span = ax.get_subplotspec().rowspan
        if span.stop - 1 == total_rows - 1:  # 该面板的最后一行就是网格的最底行
            ax.tick_params(labelbottom=True)
            ax.set_xlabel("elapsed time (min, relative to collector start)", fontsize=9)

    metrics = sources["metrics"]
    figure.suptitle(args.title, x=0.012, y=1 - 0.08 / height_in, ha="left", va="top", fontsize=15, fontweight="bold", color=INK["primary"])
    figure.text(
        0.012, 1 - 0.52 / height_in,
        f"elapsed {metrics.x[-1]:.1f} min · {len(metrics.frame)} samples · vertical lines = OOM kills (red) / SIGKILL chaos (gray) / Redis down (dashed)",
        ha="left", va="top", fontsize=9.5, color=INK["secondary"],
    )
    return figure


# ---------------------------------------------------------------- 文字摘要


def fmt(value: float | str | None, digits: int = 0, unit: str = "") -> str:
    if isinstance(value, str):
        return value
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "-"
    return f"{value:,.{digits}f}{unit}"


def display_width(text: str) -> int:
    """终端显示宽度：全角字符按 2 列计，这样中文标签和右侧的数值列才能对齐。"""
    return sum(2 if unicodedata.east_asian_width(char) in "WF" else 1 for char in text)


def pad_right(text: str, width: int) -> str:
    return text + " " * max(0, width - display_width(text))


def pad_left(text: str, width: int) -> str:
    return " " * max(0, width - display_width(text)) + text


def column_values(frame: pd.DataFrame, name: str) -> np.ndarray:
    return frame[name].to_numpy(dtype=float) if name in frame else np.full(len(frame), np.nan)


def peak(values: np.ndarray) -> float | None:
    finite = values[np.isfinite(values)]
    return float(finite.max()) if finite.size else None


def last(values: np.ndarray) -> float | None:
    finite = values[np.isfinite(values)]
    return float(finite[-1]) if finite.size else None


def slope(x: np.ndarray, values: np.ndarray, fraction: float = 0.5) -> float | None:
    """后 fraction 段的最小二乘斜率（每分钟），用来区分“线性攀升”与“走平”。"""
    indices = np.flatnonzero(np.isfinite(values))
    indices = indices[int(indices.size * (1 - fraction)) :]
    if indices.size < 3:
        return None
    try:
        return float(np.polyfit(x[indices], values[indices], 1)[0])
    except (np.linalg.LinAlgError, ValueError):
        return None


def value_at(x: np.ndarray, values: np.ndarray, minute: float) -> float | None:
    """第 minute 分钟（相对 collector 起点）上的值：取第一个不早于它的采样点。"""
    indices = np.flatnonzero((x >= minute) & np.isfinite(values))
    return float(values[indices[0]]) if indices.size else None


def segments(x: np.ndarray, minutes: float) -> list[tuple[float, float]]:
    """把采样区间按 minutes 分钟切段：[(段起点, 段终点)]。"""
    span = float(np.nanmax(x))
    return [(start, min(start + minutes, span)) for start in np.arange(0.0, span, minutes)]


def slope_within(x: np.ndarray, values: np.ndarray, start: float, stop: float) -> float | None:
    """[start, stop) 这一段内的最小二乘斜率（每分钟）；不足 3 个点返回 None。"""
    indices = np.flatnonzero((x >= start) & (x < stop) & np.isfinite(values))
    if indices.size < 3:
        return None
    return slope(x[indices], values[indices], fraction=1.0)


def mean(values: np.ndarray) -> float | None:
    finite = values[np.isfinite(values)]
    return float(finite.mean()) if finite.size else None


def summarize(args: argparse.Namespace, sources: dict[str, Source], servers: list[tuple[str, str]]) -> list[str]:
    metrics = sources["metrics"].frame
    x = sources["metrics"].x
    width = 26
    lines = [
        "==== A/B 对照摘要 ====",
        f"采样：{metrics['elapsed_s'].iloc[-1] / 60:.1f} 分钟，{len(metrics)} 个采样点，来自 {args.metrics}",
    ]

    def table(title: str, names: list[str]) -> None:
        lines.extend(["", f"【{title}】", pad_right("指标", 28) + "".join(pad_left(name, width) for name in names)])

    def line(label: str, cells: list[object], digits: int = 0, unit: str = "") -> None:
        lines.append(pad_right(label, 28) + "".join(pad_left(fmt(cell, digits, unit), width) for cell in cells))

    def values(prefix: str, metric: str) -> np.ndarray:
        return column_values(metrics, f"{prefix}_{metric}")

    table("容器层", [name for _, name in servers])
    for label, metric in (("容器 RSS", "rss_mb"), ("匿名内存", "anon_mb")):
        warmed = [value_at(x, values(p, metric), WARMUP_MINUTES) for p, _ in servers]
        finals = [last(values(p, metric)) for p, _ in servers]
        line(f"{label} 峰值", [peak(values(p, metric)) for p, _ in servers], 0, " MB")
        line(f"{label} 第 {WARMUP_MINUTES:g} 分钟（预热基线）", warmed, 0, " MB")
        line(f"{label} 末值", finals, 0, " MB")
        line(f"{label} 预热后净增量（末值 − 基线）", [None if a is None or b is None else b - a for a, b in zip(warmed, finals, strict=True)], 0, " MB")
        line(f"{label} 后 50% 斜率", [slope(x, values(p, metric)) for p, _ in servers], 2, " MB/min")
    line("CPU 均值", [mean(values(p, "cpu_pct")) for p, _ in servers], 0, " %")
    line("CPU 峰值", [peak(values(p, "cpu_pct")) for p, _ in servers], 0, " %")
    line("重启次数（restart 策略触发）", [last(values(p, "restart_count")) for p, _ in servers])
    line("OOM 次数（docker oom 事件）", [peak(values(p, "oom_count")) for p, _ in servers])

    # 调度负载下 RSS 会被约 60s 一次的调度抖动干扰，整段斜率会盖不住“先快后慢”：按段再看一遍
    table(f"容器 RSS 分段斜率（每 {SEGMENT_MINUTES:g} 分钟一段，MB/min）", [name for _, name in servers])
    for start, stop in segments(x, SEGMENT_MINUTES):
        line(f"{start:.0f}–{stop:.0f} 分钟", [slope_within(x, values(p, "rss_mb"), start, stop) for p, _ in servers], 2)

    # --containers 里带上的其他容器（例如共用的 postgres），确认它没有成为公共瓶颈
    others = [c[: -len("_rss_mb")] for c in metrics.columns if c.endswith("_rss_mb") and not c.startswith("server_")]
    if others:
        table("其他容器", [prefix.replace("_", "-") for prefix in others])
        line("容器 RSS 峰值 / 末值", [f"{fmt(peak(values(p, 'rss_mb')))} / {fmt(last(values(p, 'rss_mb')))}" for p in others])
        line("CPU 均值 / 峰值", [f"{fmt(mean(values(p, 'cpu_pct')), 0, ' %')} / {fmt(peak(values(p, 'cpu_pct')), 0, ' %')}" for p in others])

    for prefix, owner, _ in discover_redis(metrics):
        table("实验组后端 Redis" if not prefix else "其他 Redis 后端", [owner])
        for label, name, unit in (
            ("Redis used_memory 峰值 / 末值", "redis_used_mem_mb", " MB"),
            ("Redis 客户端连接数 峰值 / 末值", "redis_connected_clients", ""),
            ("Redis 命令速率 峰值", "redis_ops_per_s", ""),
            ("events 流 XLEN 峰值 / 末值", "redis_events_xlen", ""),
            ("events 流消费组总数 峰值 / 末值", "redis_events_groups_total", ""),
            ("ephemeral-* 消费组 峰值 / 末值", "redis_ephemeral_groups", ""),
            ("events 流 pending 条目 峰值 / 末值", "redis_events_pending", ""),
            ("DB 0 键数 峰值 / 末值", "redis_db0_keys", ""),
            ("Docket 键数（DB 1）峰值 / 末值", "redis_docket_keys", ""),
        ):
            series = column_values(metrics, f"{prefix}{name}")
            if "峰值 / 末值" in label:
                line(label, [f"{fmt(peak(series), 0, unit)} / {fmt(last(series), 0, unit)}"])
            else:
                line(label, [peak(series)], 0, unit)

    if "events" in sources:
        events = sources["events"].frame
        targets = discover_targets(events, "_eps")
        seconds = float(events["elapsed_s"].iloc[-1])

        def total(label: str, metric: str) -> float:
            return float(events[f"{label}_{metric}"].fillna(0).sum())

        table(f"事件风暴：{seconds / 60:.1f} 分钟，来自 {args.events}", targets)
        line("平均吞吐（ev/s）", [last(column_values(events, f"{t}_events_total")) / seconds if seconds else 0 for t in targets], 1)
        line("HTTP 失败批次", [total(t, "err") for t in targets])
        line("跳过批次（队列满）", [total(t, "skipped") for t in targets])
        line("p95 延迟 中位数", [float(events[f"{t}_p95_ms"].median()) for t in targets], 1, " ms")
        line("WS 建连次数", [total(t, "ws_open") for t in targets])
        line("WS 失败次数", [total(t, "ws_err") for t in targets])
        line("WS 收到事件总数", [total(t, "ws_rx") for t in targets])

    if "churn" in sources:
        churn = sources["churn"].frame
        targets = discover_targets(churn, "_hb_ok")
        table(f"调度压测：{churn['elapsed_s'].iloc[-1] / 60:.1f} 分钟，来自 {args.churn}", targets)
        line("心跳成功", [float(churn[f"{t}_hb_ok"].fillna(0).sum()) for t in targets])
        line("心跳失败", [float(churn[f"{t}_hb_err"].fillna(0).sum()) for t in targets])
        line("心跳 p95 延迟 中位数", [float(churn[f"{t}_hb_p95_ms"].median()) for t in targets], 1, " ms")
        line("SCHEDULED Run 数 末值", [last(column_values(churn, f"{t}_runs_scheduled")) for t in targets])
        line("LATE Run 数 末值", [last(column_values(churn, f"{t}_runs_late")) for t in targets])

    return lines


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    sources = load_sources(args)
    servers = discover_servers(sources["metrics"].frame)
    marks = load_event_marks(args, sources, servers)
    panels = build_panels(servers, sources)
    figure = render(panels, sources, marks, args)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(out, dpi=150, facecolor=INK["surface"])
    plt.close(figure)

    lines = summarize(args, sources, servers)
    summary_path = out.with_suffix(".txt")
    summary_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    print(f"\n图已保存: {out}\n摘要已保存: {summary_path}")
    for key, label in (("events", "事件风暴"), ("churn", "调度压测")):
        if key not in sources:
            print(f"提示：没有{label}数据，对应面板未绘制。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
