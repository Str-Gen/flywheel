"""Compare warm scans after exactly the same set of cold reads on Linux."""

from std.sys import argv
from std.tempfile import TemporaryDirectory

from max.gpu.host import DeviceContext
from max.gpu.host.info import try_default_accelerator_succeeds

from bench_batches import trial_index
from bench_scan import fixture, measure
from flywheel import ReadMethod


def compare[
    C: Movable & Deinitable, //
](root: String, trials: Int, ctx: C) raises:
    comptime width = 8 << 20
    var tmp = TemporaryDirectory(dir=root)
    try:
        var path = String(t"{tmp.name}/scan")
        var expected = fixture(path, 256 << 20)
        var cold: List[Tuple[ReadMethod, Int]] = [
            (ReadMethod.pread, Int(1)),
            (ReadMethod.pread, Int(4)),
            (ReadMethod.pread, Int(6)),
            (ReadMethod.pread, Int(8)),
            (ReadMethod.direct, Int(1)),
            (ReadMethod.uring, Int(1)),
        ]
        var warm: List[Tuple[ReadMethod, Int]] = [
            (ReadMethod.auto, Int(1)),
            (ReadMethod.pread, Int(4)),
            (ReadMethod.pread, Int(6)),
        ]
        # A rotation of distinct methods omits self-pairs. Include all
        # pairs so each warm reader sees the same preceding workloads.
        var total = len(cold) * len(warm)
        print(
            "backend,bytes,width,trial,requested,readers,actual,transfer,cache,run,setup_ns,elapsed_ns,GBps,read_bytes,cpu_us,active_readers"
        )
        for trial in range(trials):
            for i in range(total):
                var j = trial_index(trial, i, total)
                var prior, n = cold[j % len(cold)]
                var method, workers = warm[j // len(cold)]
                measure(path, expected, width, prior, n, trial, ctx, True)
                measure(
                    path, expected, width, method, workers, trial, ctx, False
                )
    finally:
        tmp.__exit__()


def main() raises:
    var args = argv()
    if len(args) != 4:
        raise Error("bench_scan_order DIR cpu|gpu TRIALS")
    var trials = Int(args[3])
    if trials < 1:
        raise Error("Expected a positive trial count")
    if args[2] == "cpu":
        compare(String(args[1]), trials, NoneType())
    elif args[2] == "gpu":
        comptime if try_default_accelerator_succeeds():
            compare(String(args[1]), trials, DeviceContext())
        else:
            raise Error("No GPU in this build")
    else:
        raise Error("Choose cpu or gpu")
