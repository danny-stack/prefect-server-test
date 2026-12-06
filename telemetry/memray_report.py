"""解读 memray_launch.py 留下的分窗口 dump（在 profiler 镜像里运行）。

每个窗口的 dump 只含“窗口内分配、到窗口结束时仍然存活”的内存。本脚本按调用栈聚合，输出：
  1. 各窗口的留存量，按内存所在的包拆开——用短窗口（如 60s）时，哪一列逐窗口抬高，
     就说明那个包里有东西在持续累积；
  2. 稳态阶段（最后 --focus 个完整窗口）留存最多的调用栈；
  3. 两个维度的归因：发起方（最内层的 prefect / docket 帧，即哪段业务代码发起的分配）
     和内存所在的包（最内层帧的顶层包，即这块内存物理上属于谁）。

配合 memray_launch.py 的 --skip（预热后再开始跟踪）和一个很长的 --window，
“窗口内分配、窗口结束仍存活”就是预热之后的净增长。

用法（profiler 镜像里自带 memray；编排见 telemetry/probe_memray.sh）：
    python /profiler/memray_report.py /dumps --out /dumps/memray_report.txt
"""
from __future__ import annotations

import argparse
import json
import sys
import unicodedata
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

import memray

MIB = 1024 * 1024
SITE_PACKAGES = "site-packages/"
MANIFEST_NAME = "windows.jsonl"
OTHER = "其他"
Frame = tuple[str, str, int]  # (function, file, line)，由分配点往外


@dataclass
class Window:
    """一个跟踪窗口：start_s / end_s 相对启动器启动时刻，records 是窗口结束时仍存活的分配。"""

    index: int
    start_s: float
    end_s: float
    records: list
    full: bool = True  # 是否跑满了整个窗口（收尾的那个窗口可能被截短）

    @property
    def seconds(self) -> float:
        return self.end_s - self.start_s

    @property
    def total(self) -> int:
        return sum(record.size for record in self.records)


@dataclass
class Stack:
    """一条调用栈在若干窗口里的累计留存。"""

    frames: Frame
    size: int = 0
    allocations: int = 0
    windows: set[int] = field(default_factory=set)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="按调用栈聚合 memray 分窗口 dump，输出留存内存的来源。")
    parser.add_argument("dumps", help="memray_launch.py 的 --out-dir（里面有 windows.jsonl 和 window_*.bin）")
    parser.add_argument("--focus", type=int, default=3, help="用最后几个完整窗口代表稳态（默认 3）")
    parser.add_argument("--top", type=int, default=25, help="最多列出多少条调用栈（默认 25）")
    parser.add_argument("--frames", type=int, default=16, help="每条调用栈从分配点往外最多打印几帧（默认 16）")
    parser.add_argument("--columns", type=int, default=6, help="各窗口表里单列展示的包数，其余并成“其他”（默认 6）")
    parser.add_argument("--out", default=None, help="文字报告的输出路径（默认只打印到 stdout）")
    args = parser.parse_args(argv)
    if min(args.focus, args.top, args.frames, args.columns) < 1:
        parser.error("--focus / --top / --frames / --columns 都必须 >= 1")
    return args


def load_windows(dumps: Path) -> list[Window]:
    """读取 manifest 和每个窗口的 dump；时长不足整窗 80% 的窗口记为“被截短”。"""
    manifest = dumps / MANIFEST_NAME
    if not manifest.is_file():
        sys.exit(f"找不到 {manifest}，请确认它来自 telemetry/memray_launch.py")
    windows: list[Window] = []
    for line in manifest.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        entry = json.loads(line)
        reader = memray.FileReader(str(dumps / entry["file"]))
        # 聚合格式的 dump 里，“泄漏记录”就是窗口结束时仍然存活的分配
        records = list(reader.get_leaked_allocation_records())
        reader.close()
        windows.append(Window(entry["index"], entry["start_s"], entry["end_s"], records))
    if windows:
        # 整窗时长取各窗口时长里的众数，免得被截短的收尾窗口拉偏
        durations = [round(window.seconds) for window in windows]
        expected = max(set(durations), key=durations.count)
        for window in windows:
            window.full = window.seconds >= expected * 0.8
    return windows


def frames_of(record) -> Frame:
    """分配记录的调用栈（由分配点往外），转成可哈希的元组，便于按栈聚合。

    带原生跟踪时用混合调用栈：原生帧的形式是 (符号或 '<unknown>', '<unknown>', 0)，
    没有符号信息的帧函数名就是 '<unknown>'。
    """
    hybrid = record.hybrid_stack_trace() if hasattr(record, "hybrid_stack_trace") else None
    return tuple(hybrid) if hybrid else tuple(record.stack_trace())


def known(frame: Frame) -> bool:
    """这一帧有没有可读的信息（Python 帧有文件名；原生帧至少要有符号名）。"""
    function, file, _ = frame
    return bool(file) and file != "<unknown>" or bool(function) and function != "<unknown>"


def short_path(file: str) -> str:
    return file.split(SITE_PACKAGES, 1)[1] if SITE_PACKAGES in file else file


NATIVE_LIBRARIES = (
    ("lua", "Lua VM（lupa）"), ("lj_", "LuaJIT"), ("CRYPTO_", "OpenSSL"), ("OPENSSL_", "OpenSSL"), ("SSL_", "OpenSSL"),
    ("sqlite", "SQLite"), ("inflate", "zlib"), ("deflate", "zlib"), ("inflateBack", "zlib"),
    ("XML_", "libxml2"), ("html", "libxml2"), ("xml", "libxml2"), ("yaml_", "libyaml"), ("asn1", "OpenSSL"),
    ("EVP_", "OpenSSL"), ("BN_", "OpenSSL"), ("EC_", "OpenSSL"), ("X509", "OpenSSL"), ("RSA_", "OpenSSL"),
    ("uv_", "libuv"), ("nghttp", "nghttp2"), ("brotli", "brotli"), ("zstd", "zstd"), ("pool_", "libxml2"),
)


def native_library(function: str) -> str:
    for prefix, name in NATIVE_LIBRARIES:
        if function.startswith(prefix):
            return f"原生：{name}"
    if function.startswith(("_Py", "PyObject", "Py", "PyUnicode", "PyBytes", "PyList", "PyDict", "PyTuple", "PyMem", "PyASCII", "PyLong", "PyFloat", "PyType")):
        return "原生：CPython 内部"
    return "原生：未解析符号"


def package_of(frame: Frame) -> str:
    """内存所在的包：最内层可读帧的顶层包；原生帧按符号名前缀猜所属库，标准库 / 内建对象单独归类。"""
    function, file, _ = frame
    if not file or file == "<unknown>":
        if function and function != "<unknown>":
            return native_library(function)
        return "<内建>" if not function else "原生：未解析符号"
    if file.startswith("<frozen"):
        return "<标准库>"
    if SITE_PACKAGES in file:
        return file.split(SITE_PACKAGES, 1)[1].split("/", 1)[0]
    return "<标准库>" if "/lib/python" in file else file


def initiator_of(frames: Frame) -> str:
    """发起方：从分配点往外，第一个落在 prefect / docket 里的帧；没有的话退回第一个可读的帧。"""
    for function, file, line in frames:
        if "/prefect/" in file or "/docket/" in file:
            return f"{function or '<unknown>'} ({short_path(file)}:{line})"
    for frame in frames:
        if known(frame):
            function, file, line = frame
            return f"{function} ({short_path(file)}:{line})" if file != "<unknown>" else f"{function} [原生]"
    return "<没有可读的帧>"


def render_frame(frame: Frame) -> str:
    function, file, line = frame
    return f"{function or '<unknown>'} ({short_path(file)}:{line})" if known(frame) else "<原生帧，无符号>"


def top_stacks(windows: list[Window]) -> list[Stack]:
    merged: dict[Frame, Stack] = {}
    for window in windows:
        for record in window.records:
            frames = frames_of(record)
            stack = merged.setdefault(frames, Stack(frames))
            stack.size += record.size
            stack.allocations += record.n_allocations
            stack.windows.add(window.index)
    return sorted(merged.values(), key=lambda stack: -stack.size)


def leaf_totals(windows: list[Window]) -> list[tuple[Frame, int, int]]:
    """按分配点（最内层帧）汇总：(帧, 留存字节, 分配次数)。"""
    leaves: dict[Frame, list[int]] = defaultdict(lambda: [0, 0])
    for window in windows:
        for record in window.records:
            frames = frames_of(record)
            if frames:
                leaves[frames[0]][0] += record.size
                leaves[frames[0]][1] += record.n_allocations
    return sorted(((leaf, size, count) for leaf, (size, count) in leaves.items()), key=lambda item: -item[1])


def group_by(windows: list[Window], key) -> list[tuple[str, int, int, dict[str, int]]]:
    """按 key(调用栈) 聚合稳态窗口的留存：(键, 字节, 分配次数, {内存所在的包: 字节})。"""
    totals: dict[str, list] = defaultdict(lambda: [0, 0, defaultdict(int)])
    for window in windows:
        for record in window.records:
            frames = frames_of(record)
            entry = totals[key(frames)]
            entry[0] += record.size
            entry[1] += record.n_allocations
            entry[2][package_of(frames[0]) if frames else "<内建>"] += record.size
    return sorted(((name, size, count, dict(packages)) for name, (size, count, packages) in totals.items()), key=lambda item: -item[1])


def mb(value: int) -> str:
    return f"{value / MIB:,.1f}"


def display_width(text: str) -> int:
    return sum(2 if unicodedata.east_asian_width(char) in "WF" else 1 for char in text)


def render_table(rows: list[list[str]]) -> list[str]:
    """等宽文本表格：第一列左对齐，其余右对齐（中文按 2 列计），表头下画一条横线。"""
    def pad(text: str, size: int, left: bool) -> str:
        gap = " " * max(0, size - display_width(text))
        return text + gap if left else gap + text

    columns = list(zip(*rows, strict=True))
    sizes = [max(display_width(cell) for cell in column) for column in columns]
    lines = [pad(row[0], sizes[0], True) + "  " + "  ".join(pad(cell, s, False) for cell, s in zip(row[1:], sizes[1:], strict=True)) for row in rows]
    lines.insert(1, "  ".join("-" * size for size in sizes))
    return lines


def build_report(args: argparse.Namespace, dumps: Path, windows: list[Window]) -> list[str]:
    lines = [f"==== memray 探针摘要 ====", f"来源：{dumps}，共 {len(windows)} 个窗口"]
    if not windows:
        return lines
    focus = [window for window in windows if window.full][-args.focus :] or windows[-1:]
    total_focus = sum(window.total for window in focus)

    # 各窗口的留存量，按内存所在的包拆开：取全程合计最多的几列，其余并成“其他”
    per_window: dict[tuple[int, str], int] = defaultdict(int)
    for window in windows:
        for record in window.records:
            frames = frames_of(record)
            per_window[(window.index, package_of(frames[0]) if frames else "<内建>")] += record.size
    package_totals: dict[str, int] = defaultdict(int)
    for (_, name), size in per_window.items():
        package_totals[name] += size
    leading = sorted(package_totals, key=lambda name: -package_totals[name])[: args.columns]
    fold_rest = len(package_totals) > len(leading)

    def rest(index: int) -> int:
        return sum(size for (other, name), size in per_window.items() if other == index and name not in leading)

    lines += ["", "【各窗口留存的内存】窗口内分配、到窗口结束时仍然存活的内存，单位 MB；* = 被截短的收尾窗口"]
    table = [["窗口", "时间段(s)", "合计", *leading, *([OTHER] if fold_rest else [])]]
    for window in windows:
        row = [f"{window.index}{'*' if not window.full else ''}", f"{window.start_s:.0f}–{window.end_s:.0f}", mb(window.total)]
        row += [mb(per_window.get((window.index, name), 0)) for name in leading]
        if fold_rest:
            row.append(mb(rest(window.index)))
        table.append(row)
    lines.extend(render_table(table))

    scope = f"最后 {len(focus)} 个完整窗口（第 {focus[0].index}～{focus[-1].index} 个，{focus[0].start_s:.0f}–{focus[-1].end_s:.0f}s）"
    lines += ["", f"【稳态阶段按内存所在的包】{scope}，合计 {mb(total_focus)} MB，{sum(len(window.records) for window in focus):,} 条分配记录"]
    table = [["包", "留存 MB", "占比"]]
    for name, size, count, _ in group_by(focus, lambda frames: package_of(frames[0]) if frames else "<内建>")[: args.top]:
        table.append([name, mb(size), f"{size / total_focus:.1%}" if total_focus else "-"])
    lines.extend(render_table(table))

    lines += ["", f"【稳态阶段按发起方】最内层的 prefect / docket 帧；{scope}"]
    table = [["发起方", "留存 MB", "占比", "内存所在的包（前 3）"]]
    for name, size, count, packages in group_by(focus, initiator_of)[: args.top]:
        top = ", ".join(f"{package} {mb(bytes_)}" for package, bytes_ in sorted(packages.items(), key=lambda item: -item[1])[:3])
        table.append([name, mb(size), f"{size / total_focus:.1%}" if total_focus else "-", top])
    lines.extend(render_table(table))

    lines += [
        "",
        f"【稳态阶段留存最多的调用栈】从分配点往外列 {args.frames} 帧；"
        "“窗口数”= 在几个稳态窗口里都出现了这条栈",
    ]
    for rank, stack in enumerate(top_stacks(focus)[: args.top], start=1):
        lines += [
            "",
            f"#{rank}  {mb(stack.size)} MB，{stack.allocations:,} 次分配，"
            f"出现在 {len(stack.windows)}/{len(focus)} 个窗口，发起方：{initiator_of(stack.frames)}",
            *(f"      {render_frame(frame)}" for frame in stack.frames[: args.frames]),
        ]

    lines += ["", "【稳态阶段按分配点（最内层帧）汇总】"]
    table = [["留存 MB", "分配次数", "分配点"]]
    for frame, size, count in leaf_totals(focus)[: args.top]:
        table.append([mb(size), f"{count:,}", render_frame(frame)])
    lines.extend(render_table(table))
    return lines


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    dumps = Path(args.dumps)
    report = build_report(args, dumps, load_windows(dumps))
    if args.out:
        Path(args.out).write_text("\n".join(report) + "\n", encoding="utf-8")
        print(f"报告已写入 {args.out}")
    else:
        print("\n".join(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
