"""Feed disjoint ranges of one stable file to independent accelerator streams."""

from std.math import ceildiv
from std.sys import argv
from std.time import perf_counter
from max.algorithm import parallelize
from max.gpu.host import DeviceContext
from flywheel import DeviceWindow, FileWindows, ReadMethod, TransferKind
from throughput import Checksum


struct Range(Movable):
    var ctx: DeviceContext[]
    var file: FileWindows
    var first: Int
    var stop: Int
    var value: UInt32
    var seconds: Float64
    var failure: String

    def __init__(
        out self,
        path: StaticString,
        method: ReadMethod,
        width: Int,
        readers: Int,
        index: Int,
        devices: Int,
        lookahead: Int,
        share: Bool,
        first_device: Int,
    ) raises:
        self.ctx = DeviceContext(first_device + index)
        self.file = FileWindows(
            path,
            method=method,
            window_bytes=width,
            readers=readers,
            lookahead=lookahead,
        )
        self.file.attach(self.ctx, share=share)
        var windows = ceildiv(self.file.size(), width)
        self.first = (index * windows // devices) * width
        self.stop = min(
            self.file.size(), ((index + 1) * windows // devices) * width
        )
        self.value = 0
        self.seconds = 0
        self.failure = ""

    def process(mut self) raises:
        var start = perf_counter()
        var sink = Checksum(self.ctx)
        var pos = self.first
        try:
            while pos < self.stop:
                self.file.prefetch(pos)
                var n = min(self.stop, self.file.limit()) - pos
                var bytes = self.file.enqueue(pos, n)
                sink.consume(self.ctx, DeviceWindow(pos, bytes))
                pos += n
                if pos < self.stop:
                    self.file.prepare_next()
        except err:
            try:
                self.file.synchronize()
            except:
                pass
            raise err^
        self.file.synchronize()
        self.value = sink.read(self.ctx)
        self.seconds = perf_counter() - start


def main() raises:
    var args = argv()
    if len(args) != 7 and len(args) != 10:
        raise Error(
            "feed FILE METHOD WINDOW_MiB READERS_PER_DEVICE DEVICES RUNS"
            " [LOOKAHEAD_BYTES auto|pinned|shared FIRST_DEVICE]"
        )
    var width = Int(args[3])
    var readers = Int(args[4])
    var devices = Int(args[5])
    var runs = Int(args[6])
    var ahead = 0
    var first_device = 0
    var transfer: Optional[TransferKind] = None
    if len(args) == 10:
        ahead = Int(args[7])
        first_device = Int(args[9])
        match args[8]:
            case "auto":
                pass
            case "pinned":
                transfer = TransferKind.pinned
            case "shared":
                transfer = TransferKind.shared
            case _:
                raise Error("Choose auto, pinned or shared transfers")
    if (
        width < 1
        or width > 1024
        or runs < 0
        or runs == Int.max
        or devices < 1
        or devices > 256
        or first_device < 0
        or first_device > Int.max - devices
    ):
        raise Error("Invalid window, device or repetition count")
    var method = ReadMethod.parse(args[2])
    if method == .mmap:
        raise Error("Use a bounded staging method")
    var share = False
    if case .some(.shared) = transfer:
        share = True
    var setup = perf_counter()
    var jobs = List[Range](capacity=devices)
    for i in range(devices):
        jobs.append(
            Range(
                args[1],
                method,
                width << 20,
                readers,
                i,
                devices,
                ahead,
                share,
                first_device,
            )
        )
    var size = jobs[0].file.size()
    for i in range(len(jobs)):
        ref job = jobs[i]
        if (
            job.first >= job.stop
            or job.file.size() != size
            or job.file.method() == .mmap
        ):
            raise Error("Need at least one staged window per device")
        if (
            job.file.method() != jobs[0].file.method()
            or job.file.transfer_kind() != jobs[0].file.transfer_kind()
        ):
            raise Error("Devices selected different transfer paths")
        if case .some(wanted) = transfer:
            if job.file.transfer_kind() != wanted:
                raise Error("Requested transfer path unavailable")
    if runs:
        print(
            "setup",
            perf_counter() - setup,
            "bytes",
            size,
            "devices",
            devices,
            "method",
            jobs[0].file.method(),
            "transfer",
            jobs[0].file.transfer_kind(),
            "first_device",
            first_device,
            "lookahead",
            ahead,
        )
    var expected: UInt32 = 0
    var tasks = jobs.unsafe_ptr()

    def feed(i: Int) {imm}:
        # SAFETY: jobs owns one context, descriptor, and pair of staging
        # slots per lane and is not resized before the synchronous join.
        ref job = tasks.unsafe_offset(i)[]
        try:
            job.process()
        except e:
            job.failure = String(e)

    for trial in range(runs + 1):
        var start = perf_counter()
        parallelize(feed, devices, devices)
        var seconds = perf_counter() - start
        var checksum: UInt32 = 0
        var slowest: Float64 = 0
        for i in range(len(jobs)):
            ref job = jobs[i]
            if job.failure:
                raise Error(job.failure)
            checksum += job.value
            slowest = max(slowest, job.seconds)
        if trial and checksum != expected:
            raise Error("Checksum changed during repeated reads")
        expected = checksum
        if not runs:
            print(
                "verified",
                size,
                "checksum",
                checksum,
                "method",
                jobs[0].file.method(),
                "transfer",
                jobs[0].file.transfer_kind(),
            )
            break
        print(
            "trial",
            trial,
            "seconds",
            seconds,
            "GBps",
            Float64(size) / seconds / 1e9,
            "slowest_s",
            slowest,
            "checksum",
            checksum,
            "first_s",
            jobs[0].seconds,
            "last_s",
            jobs[devices - 1].seconds,
        )
    _ = jobs^
