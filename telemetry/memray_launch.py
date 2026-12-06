"""阶段 0 探针：在 Prefect Server 进程内用 memray 分窗口跟踪内存分配（在容器里运行）。

由 docker/profiler-compose.yml 挂到 /opt/profiler/，并作为 server-mem 的 command：

    python /opt/profiler/memray_launch.py --out-dir /dumps --window 90 -- prefect server start ...

`--` 之后的参数在本进程内交给 prefect CLI（不另起子进程），所以 API 进程里的 Scheduler、
Docket、内存消息层这些后台服务的分配都会被跟踪到。

跟踪按 --window 秒切成顺序的窗口，每个窗口一份 dump，只包含“该窗口内分配、且到窗口结束
时仍然存活”的内存，也就是这一段时间净留下来的东西：
  * 持续增长的结构会在每个窗口里重复出现，而且各窗口的留存量的走势就是它的增长速度；
  * 带 TTL 或定期回收的缓存只在一部分窗口里出现，总留存量会先涨后稳。

--skip SECONDS 让第一个窗口推迟到进程启动 SECONDS 秒之后才开始：配合一个很大的 --window，
  得到的就是“预热之后分配、直到进程结束都还活着”的内存，也就是预热之后的净增长。
dump 用 memray 的聚合格式（体积小、跟踪开销低），由 telemetry/memray_report.py 解读。
进程收到 SIGTERM 时，进行中的那一个窗口会先落盘、再走正常停机（见 stop_tracking_before_shutdown）；
被 OOM Kill 或 SIGKILL 则不会。

环境变量 MEM_SAMPLE_PATH 设了的话，再按 10 秒一次把进程内存拆开记一份 CSV（RSS、tracemalloc 看到的
Python 堆、glibc 堆的在用 / 空闲字节）。环境变量 MEMRAY_NATIVE=1 时带 --native：连 C 扩展的原生分配
一起跟踪（调用栈里会混进原生帧）。memray 默认只看 Python 分配器，RSS 里它解释不了的那部分
（C 扩展的原生分配、堆碎片）要靠这两样来区分。
"""
from __future__ import annotations

import argparse
import ctypes
import json
import os
import signal
import sys
import threading
import time
from pathlib import Path

FLUSH_TIMEOUT = 120     # 收到 SIGTERM 后最多等跟踪线程多久把当前窗口写完
EXIT_GRACE = 60         # dump 落盘之后，再给正常停机留多久；到点还没退就直接 _exit，反正 dump 已经安全了

DUMP_PREFIX = "window_"
MANIFEST_NAME = "windows.jsonl"


class WindowTracker(threading.Thread):
    """后台线程：一个窗口接一个窗口地开、关 memray Tracker，并把每个窗口的时间写进 manifest。"""

    def __init__(self, out_dir: Path, window: float, skip: float = 0.0, native: bool = False) -> None:
        super().__init__(name="memray-window", daemon=True)
        self.out_dir = out_dir
        self.window = window
        self.skip = skip
        self.native = native
        self.stop_event = threading.Event()

    def run(self) -> None:
        import memray

        started = time.time()
        self.stop_event.wait(self.skip)  # 预热期：不跟踪
        with (self.out_dir / MANIFEST_NAME).open("a", encoding="utf-8") as manifest:
            index = 0
            while not self.stop_event.is_set():
                path = self.out_dir / f"{DUMP_PREFIX}{index:03d}.bin"
                # 容器被 OOM Kill 后自动重启时，上一个进程留下的 0 字节窗口文件还在；memray 遇到已存在的文件会直接报错
                path.unlink(missing_ok=True)
                began = time.time()
                with memray.Tracker(
                    path, native_traces=self.native, file_format=memray.FileFormat.AGGREGATED_ALLOCATIONS
                ):
                    self.stop_event.wait(self.window)
                manifest.write(
                    json.dumps(
                        {
                            "index": index,
                            "file": path.name,
                            "start_s": round(began - started, 1),
                            "end_s": round(time.time() - started, 1),
                        }
                    )
                    + "\n"
                )
                manifest.flush()
                print(f"[memray_launch] 窗口 {index} 已落盘: {path}", flush=True)
                index += 1
        self._force_exit_later()

    def _force_exit_later(self) -> None:
        # 跟踪线程已经收尾（有 dump 的话也已经落盘）：再给正常停机留 EXIT_GRACE 秒，到点还没退就直接退。
        # 实测带着大量在途请求停机时，uvicorn 等请求跑完可能要好几分钟，docker stop 的超时会把退出码变成 137。
        timer = threading.Timer(EXIT_GRACE, self._exit_now)
        timer.daemon = True
        timer.start()

    def _exit_now(self) -> None:
        print(f"[memray_launch] 停机超过 {EXIT_GRACE}s 没有退出，强制退出（跟踪已停，dump 已落盘）", flush=True)
        os._exit(0)


class MemorySampler(threading.Thread):
    """每 interval 秒记一行进程内存拆解。tracemalloc 只留 1 帧调用栈，开销小。"""

    def __init__(self, path: Path, interval: float = 10.0) -> None:
        super().__init__(name="mem-sample", daemon=True)
        self.path = path
        self.interval = interval
        self.stop_event = threading.Event()

    def run(self) -> None:
        import tracemalloc

        tracemalloc.start(1)

        class MallInfo2(ctypes.Structure):
            _fields_ = [(name, ctypes.c_size_t) for name in
                        ("arena", "ordblks", "smblks", "hblks", "hblkhd", "usmblks", "fsmblks", "uordblks", "fordblks", "keepcost")]

        libc = ctypes.CDLL("libc.so.6")
        libc.mallinfo2.restype = MallInfo2  # glibc >= 2.33；统计的是全部 arena 的合计
        mib = 1024 * 1024
        started = time.time()
        with self.path.open("w", encoding="utf-8") as handle:
            handle.write("elapsed_s,rss_mb,python_heap_mb,python_peak_mb,heap_inuse_mb,heap_free_mb,heap_mmap_mb\n")
            while not self.stop_event.is_set():
                rss_mb = next((int(line.split()[1]) / 1024 for line in Path("/proc/self/status").read_text().splitlines()
                               if line.startswith("VmRSS:")), 0.0)
                current, peak = tracemalloc.get_traced_memory()
                info = libc.mallinfo2()
                handle.write(
                    f"{time.time() - started:.0f},{rss_mb:.1f},{current / mib:.1f},{peak / mib:.1f},"
                    f"{info.uordblks / mib:.1f},{info.fordblks / mib:.1f},{info.hblkhd / mib:.1f}\n"
                )
                handle.flush()
                self.stop_event.wait(self.interval)


def parse_args(argv: list[str]) -> tuple[argparse.Namespace, list[str]]:
    parser = argparse.ArgumentParser(
        description="在进程内用 memray 分窗口跟踪内存分配，然后执行 prefect 命令。"
    )
    parser.add_argument("--out-dir", required=True, help="dump 的输出目录")
    parser.add_argument(
        "--window",
        type=float,
        default=90.0,
        help="每个跟踪窗口的时长，秒（默认 90）",
    )
    parser.add_argument(
        "--skip",
        type=float,
        default=0.0,
        help="进程启动后先不跟踪多少秒（默认 0）",
    )
    parser.add_argument(
        "--native",
        action="store_true",
        help="连原生分配一起跟踪（开销更大；用来解释 RSS 里 Python 对象之外的部分）",
    )
    parser.add_argument(
        "command",
        nargs=argparse.REMAINDER,
        help="-- 之后：要执行的命令，目前只支持 prefect <子命令 ...>",
    )
    args = parser.parse_args(argv)
    command = args.command
    if command[:1] == ["--"]:
        command = command[1:]
    if not command:
        parser.error("需要在 -- 之后给出要执行的 prefect 命令")
    if command[0] != "prefect":
        parser.error(f"只支持 prefect 命令，收到 {command[0]!r}")
    if args.window <= 0:
        parser.error("--window 必须是正数")
    if args.skip < 0:
        parser.error("--skip 不能为负")
    return args, command


def stop_tracking_before_shutdown(tracker: WindowTracker) -> None:
    """让 SIGTERM 先停跟踪、落盘，再轮到 uvicorn 停机。

    uvicorn 启动时会用自己的 Server.handle_exit 接管 SIGTERM。实测带着跟踪走优雅停机会卡住
    （120 秒退不出来，docker stop 超时后 SIGKILL，进行中的窗口就丢了）；而每次窗口边界上关 Tracker
    都只要不到一秒。所以这里把 handle_exit 包一层：先停跟踪，再调用原函数。
    """
    import uvicorn

    original = uvicorn.Server.handle_exit

    def handle_exit(server, sig, frame) -> None:
        tracker.stop_event.set()
        tracker.join(timeout=FLUSH_TIMEOUT)
        original(server, sig, frame)

    uvicorn.Server.handle_exit = handle_exit


def main(argv: list[str] | None = None) -> int:
    args, command = parse_args(sys.argv[1:] if argv is None else argv)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    tracker = WindowTracker(out_dir, args.window, args.skip, native=args.native or bool(os.environ.get("MEMRAY_NATIVE")))
    tracker.start()
    sampler = None
    if os.environ.get("MEM_SAMPLE_PATH"):
        sampler = MemorySampler(Path(os.environ["MEM_SAMPLE_PATH"]))
        sampler.start()
    print(
        f"[memray_launch] 跟踪已开始：先跳过 {args.skip:g}s，之后每个窗口 {args.window:g}s，"
        f"输出 {out_dir}；命令 {command!r}",
        flush=True,
    )

    # 容器里本进程是 PID 1：uvicorn 装好它自己的 SIGTERM 处理器之前，SIGTERM 的默认行为是被忽略。
    # 这里先装一个，保证启动阶段收到 docker stop 也能关掉当前窗口后退出。
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    stop_tracking_before_shutdown(tracker)

    # 等价于控制台的 prefect 命令（entry point 就是 prefect.cli:app）
    sys.argv = command
    exit_code: object = 0
    try:
        from prefect.cli import app

        app()
    except SystemExit as exc:
        exit_code = exc.code
    finally:
        if sampler is not None:
            sampler.stop_event.set()
            sampler.join(timeout=5)
        tracker.stop_event.set()
        tracker.join()  # 等进行中的窗口写完再退出
        print(f"[memray_launch] 跟踪已结束，共 {tracker_windows(out_dir)} 个窗口", flush=True)
    return exit_code if isinstance(exit_code, int) else (0 if exit_code is None else 1)


def tracker_windows(out_dir: Path) -> int:
    manifest = out_dir / MANIFEST_NAME
    return len(manifest.read_text(encoding="utf-8").splitlines()) if manifest.is_file() else 0


if __name__ == "__main__":
    sys.exit(main())
