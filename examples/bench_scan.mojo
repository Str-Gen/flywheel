"""Compare FileWindows methods on a private Linux file with a known sum."""

from std.ffi import external_call
from std.sys import argv
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal
from std.time import perf_counter_ns
from max.gpu.host import DeviceContext
from max.gpu.host.info import try_default_accelerator_succeeds

from flywheel import FileWindows, ReadMethod
from bench_batches import byte_at, evict, read_bytes, trial_index
from throughput import Checksum, cpu

comptime _GPU = try_default_accelerator_succeeds()
comptime _MIB = 1 << 20


def fixture(path: String, size: Int) raises -> UInt32:
    var data = List[Byte](length=_MIB, fill=0)
    var expected: UInt32 = 0
    with open(path, "w") as f:
        for start in range(0, size, _MIB):
            var count = min(_MIB, size - start)
            for i in range(count):
                var b = byte_at(start // _MIB, i)
                data[i] = b
                expected += UInt32(b)
            f.write_all(Span(data)[:count])
    return expected


def measure[
    C: Movable & Deinitable, //
](
    path: String,
    expected: UInt32,
    width: Int,
    method: ReadMethod,
    readers: Int,
    trial: Int,
    ctx: C,
    cold: Bool,
) raises:
    if cold:
        evict([path])
    else:
        var warm = FileWindows(path, method=.mmap)
        assert_equal(cpu(warm), expected)
    var before = read_bytes()
    var start = perf_counter_ns()
    var src = FileWindows(
        path, method=method, window_bytes=width, readers=readers
    )
    comptime if C != NoneType:
        src.attach(rebind[DeviceContext[]](ctx))
    var setup = perf_counter_ns() - start
    for run in range(1 if cold else 4):
        var cpu_start = external_call["clock", Int]()
        start = perf_counter_ns()
        var total: UInt32
        comptime if C == NoneType:
            total = cpu(src)
        else:
            ref device = rebind[DeviceContext[]](ctx)
            var sink = Checksum(device)
            src.stream(device, sink)
            total = sink.read(device)
        var elapsed = perf_counter_ns() - start
        var cpu_us = external_call["clock", Int]() - cpu_start
        var after = read_bytes()
        assert_equal(total, expected)
        print(
            "cpu" if C == NoneType else "gpu",
            src.size(),
            width,
            trial,
            method,
            readers,
            src.method(),
            src.transfer_kind(),
            "cold" if cold else ("warm" if not run else "repeat"),
            run,
            setup,
            elapsed,
            Float64(src.size()) / Float64(elapsed),
            after - before,
            cpu_us,
            src.readers(),
            sep=",",
        )
        before = after


def main() raises:
    var args = argv()
    if len(args) != 6 and len(args) != 7:
        raise Error("bench_scan DIR cpu|gpu MiB WINDOW_MiB PASSES [TAIL_BYTES]")
    var size = Int(args[3])
    var width = Int(args[4])
    var reps = Int(args[5])
    var tail = Int(args[6]) if len(args) == 7 else 0
    if not (
        1 <= size <= 2048
        and 1 <= width <= 1024
        and reps >= 1
        and 0 <= tail < _MIB
    ):
        raise Error(
            "Use 1..2048 MiB, 1..1024 MiB windows, positive passes and <1 MiB"
            " tail"
        )
    if args[2] == "cpu":
        run(String(args[1]), size * _MIB + tail, width * _MIB, reps, NoneType())
    elif args[2] == "gpu":
        comptime if _GPU:
            run(
                String(args[1]),
                size * _MIB + tail,
                width * _MIB,
                reps,
                DeviceContext(),
            )
        else:
            raise Error("No GPU in this build")
    else:
        raise Error("Choose cpu or gpu")


def run[
    C: Movable & Deinitable, //
](root: String, size: Int, width: Int, reps: Int, ctx: C) raises:
    var tmp = TemporaryDirectory(dir=root)
    try:
        var path = String(t"{tmp.name}/scan")
        var expected = fixture(path, size)
        var modes: List[Tuple[ReadMethod, Int]] = [
            (ReadMethod.auto, Int(1)),
            (ReadMethod.mmap, Int(1)),
            (ReadMethod.pread, Int(1)),
            (ReadMethod.pread, Int(4)),
            (ReadMethod.pread, Int(6)),
            (ReadMethod.pread, Int(8)),
        ]
        var required: List[ReadMethod] = [.uring, .direct]
        for method in required:
            try:
                _ = FileWindows(path, method=method, window_bytes=width)
            except e:
                print("skipping", method, e)
                continue
            modes.append((method, Int(1)))
        print(
            "backend,bytes,width,trial,requested,readers,actual,transfer,cache,run,setup_ns,elapsed_ns,GBps,read_bytes,cpu_us,active_readers"
        )
        for trial in range(reps):
            for i in range(len(modes)):
                var method, workers = modes[trial_index(trial, i, len(modes))]
                for cold in [False, True]:
                    measure(
                        path,
                        expected,
                        width,
                        method,
                        workers,
                        trial,
                        ctx,
                        cold,
                    )
    finally:
        tmp.__exit__()
