"""Linux synthetic file and shard benchmark. No decoding or model work."""

from std.ffi import external_call
from std.io import FileHandle, RawFileDescriptor
from std.math import gcd
from std.os import listdir
from std.random import seed, shuffle
from std.sys import argv
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal
from std.time import perf_counter_ns

from _checksum import checksum
from flywheel import Batch, BatchReader, FileWindows, ReadMethod, Sample
from io_uring import DirectFile, FileRange, PositionedReader


def byte_at(record: Int, i: Int) -> Byte:
    # Mix the record and position so transparent filesystem compression
    # doesn't turn the disk tests into reads of a short repeating pattern.
    var x = UInt32(i) * 2654435761 + UInt32(record) * 2246822519
    return Byte((x ^ (x >> 15)) * 3266489917 >> 24)


def read_bytes() raises -> Int:
    with open("/proc/self/io", "r") as f:
        var contents = f.read()
        for line in contents.split("\n"):
            if line.startswith("read_bytes: "):
                return Int(line.removeprefix("read_bytes: "))
    raise Error("Missing read_bytes")


def evict(paths: List[String]) raises:
    for path in paths:
        with open(path, "r") as f:
            var fd = RawFileDescriptor(f)._raw()
            # Only our own freshly generated regular files.
            if external_call["fsync", Int32](fd) or external_call[
                "posix_fadvise", Int32
            ](fd, Int(0), Int(0), Int32(4)):
                raise Error("Could not request eviction")


struct Fixture(Movable):
    var paths: List[String]
    var requests: List[Sample]
    var records: List[Int]
    var ranges: List[FileRange]
    var total: Int
    var expected: UInt32
    var histogram: List[Int]

    def __init__(
        out self,
        root: String,
        layout: String,
        n: Int,
        width: Int,
        order: String,
        *,
        take: Optional[Int] = None,
        cycle: Optional[Int] = None,
    ) raises:
        # Keep the entire fixture on disk even for a short job. Replaying a
        # prefix is different from shuffling a smaller, easily cached file.
        var records = take.or_else(n)
        var period = cycle.or_else(records)
        if not 1 <= period <= records <= n:
            raise Error("Expected 1 <= cycle <= take <= N")
        var loose = layout == "loose" or layout == "images"
        var variable = (
            layout == "images" or layout == "vision" or layout == "tokens"
        )
        var robot = layout == "robot"
        if robot and n % 4:
            raise Error("Robot needs a multiple of four records")
        var sparse = layout == "sparse"
        var files = n if loose else (4 if robot else 1)
        self.paths = []
        self.requests = []
        self.records = []
        self.ranges = []
        self.total = 0
        self.expected = 0
        self.histogram = []
        var sources = List[Sample](length=n, fill=Sample(0))
        var sizes = List[Int](length=n, fill=0)
        var data = List[Byte](length=width, fill=0)
        for file in range(files):
            var path = String(t"{root}/{file}")
            var offset = 0
            with open(path, "w") as f:
                for i in range(file, n, files):
                    var count = width
                    if variable:
                        count -= (i * 7919) % max(1, width // 2)
                    elif robot and file == 3:
                        count = min(width, 64)
                    for j in range(count):
                        data[j] = byte_at(i, j)
                    f.write_all(Span(data)[:count])
                    var start = 0
                    var take = count
                    if sparse:
                        start = count // 3
                        take = min(4096, count - start)
                    if robot and i >= files and file != 3:
                        start = -(width // 8)
                    sources[i] = Sample(file, offset + start, take)
                    sizes[i] = take
                    offset += count
            self.paths.append(path^)
        # Keep synchronized robot streams together.
        var streams = 4 if robot else 1
        var units = n // streams
        var sequence = List[Int](length=units, fill_with=lambda i: i)
        if order == "shuffle":
            seed(718)
            shuffle(sequence)
        elif order == "stride":
            # Keep the original stride where it visits every record.
            var step = 40503
            while gcd(step, units) != 1:
                step -= 2
            for i in range(units):
                sequence[i] = (i * step + 13) % units
        for j in range(records):
            var k = j % period
            var i = sequence[k // streams] * streams + k % streams
            var request = sources[i]
            self.requests.append(Sample(i) if loose else request)
            self.records.append(i)
            self.ranges.append(FileRange(request.offset, sizes[i]))
            self.total += sizes[i]

    def visit(
        self,
        mut reader: BatchReader,
        group: Int,
        overlap: Bool,
        body: Some[def[o: ImmOrigin](Batch[o]) raises -> None],
    ) raises:
        if overlap:
            reader.for_each(self.requests, group, body)
        else:
            for i in range(0, len(self.requests), group):
                var end = min(i + group, len(self.requests))
                body(reader.read(Span(self.requests)[i:end]))

    def verify(
        mut self,
        width: Int,
        layout: String,
        group: Int,
        mode: ReadMethod,
        depth: Int,
        overlap: Bool,
        *,
        histogram: Bool = False,
    ) raises:
        var reader = BatchReader(self.paths.copy(), method=mode, depth=depth)
        var total: UInt32 = 0
        var begin = 0
        var counts = List[Int](length=256 if histogram else 0, fill=0)

        def check(
            batch: Batch[_],
        ) raises {mut total, mut begin, mut counts, imm}:
            var end = min(begin + group, len(self.requests))
            assert_equal(len(batch), end - begin)
            var pos = 0
            for j in range(begin, end):
                var info = batch.samples[j - begin]
                var record = self.records[j]
                assert_equal(info.file, self.requests[j].file)
                assert_equal(info.offset, self.ranges[j].offset)
                assert_equal(info.start, pos)
                var data = batch[j - begin]
                assert_equal(len(data), self.ranges[j].length)
                var start = 0
                if layout == "sparse":
                    start = width // 3
                if layout == "robot" and record >= 4 and record % 4 != 3:
                    start = -(width // 8)
                for k in range(len(data)):
                    var idx = k + start
                    var expected = byte_at(
                        record - 4, idx + width
                    ) if idx < 0 else byte_at(record, idx)
                    if data[k] != expected:
                        raise Error(t"wrong record {record}, byte {k}")
                    total += UInt32(expected)
                    if histogram:
                        counts[Int(expected)] += 1
                pos += len(data)
            assert_equal(pos, len(batch.bytes))
            begin = end

        self.visit(reader, group, overlap, check)
        assert_equal(begin, len(self.requests))
        if mode == .auto:
            self.expected = total
            self.histogram = counts^
        else:
            assert_equal(total, self.expected)


def metadata(paths: List[String]) raises:
    """Time the open, size and close operations in groups of up to 32."""
    var handles = List[FileHandle](capacity=32)
    var opens = 0
    var sizes = 0
    var closes = 0
    var total = 0
    for start in range(0, len(paths), 32):
        var t = perf_counter_ns()
        for i in range(start, min(start + 32, len(paths))):
            handles.append(open(paths[i], "r"))
        opens += perf_counter_ns() - t
        t = perf_counter_ns()
        for j in range(len(handles)):
            total += Int(handles[j].seek(0, 2))
        sizes += perf_counter_ns() - t
        t = perf_counter_ns()
        handles.clear()
        closes += perf_counter_ns() - t
    print(
        "metadata",
        len(paths),
        total,
        "open/size/close_ns",
        opens,
        sizes,
        closes,
    )


def high_water() raises -> Int:
    with open("/proc/self/status", "r") as f:
        var status = f.read()
        for line in status.split("\n"):
            if line.startswith("VmHWM:"):
                return Int(
                    line.removeprefix("VmHWM:").removesuffix("kB").strip()
                )
    return 0


def measure(
    data: Fixture,
    mut saved: Optional[BatchReader],
    mode: String,
    group: Int,
    depth: Int,
    trial: Int,
    cold: Bool,
    overlap: Bool,
) raises:
    if cold:
        evict(data.paths)
    var waits = List[Int](capacity=len(data.requests))
    var times = List[Int](capacity=len(data.requests))
    var counts = List[Int](length=len(data.histogram), fill=0)
    var before = read_bytes()
    var t = perf_counter_ns()
    var method = ReadMethod.auto
    var raw = mode == "raw"
    var reference = mode == "sync"
    var prior = mode == "windows" or mode == "mapped"
    var control = raw or reference or prior
    if not control:
        method = ReadMethod.parse(mode)
    if not saved:
        if control:
            saved = BatchReader([])
        elif mode == "auto" and depth == 128:
            saved = BatchReader(data.paths.copy())
        else:
            saved = BatchReader(data.paths.copy(), method=method, depth=depth)
    guard case .some(ref reader) = saved else:
        raise Error("Missing reader")
    var previous = reader.stats()
    var scratch = List[Byte](length=(8 << 20) if control else 0, fill=0)
    var single = len(data.paths) == 1
    var file: Optional[FileHandle] = None
    var windows: Optional[FileWindows] = None
    var positioned: Optional[PositionedReader] = None
    var legacy = ReadMethod.mmap if mode == "mapped" else ReadMethod.auto
    if single:
        if prior:
            windows = FileWindows(data.paths[0], method=legacy)
        elif reference or raw:
            file = open(data.paths[0], "r")
    if raw:
        positioned = PositionedReader(depth=depth)
    var setup = perf_counter_ns() - t
    var cpu = external_call["clock", Int]()
    var sum: UInt32 = 0
    var start = perf_counter_ns()
    var last = start

    def consume(
        bytes: ImmSpan[Byte, _]
    ) {mut waits, mut times, mut sum, mut last, mut counts}:
        waits.append(perf_counter_ns() - last)
        sum += checksum(bytes)
        if len(counts):
            for byte in bytes:
                counts[Int(byte)] += 1
        var now = perf_counter_ns()
        times.append(now - last)
        last = now

    if control:
        for begin in range(0, len(data.requests), group):
            var end = min(begin + group, len(data.requests))
            var requests = Span(data.requests)[begin:end]
            var ranges = Span(data.ranges)[begin:end]
            var n = FileRange.total_bytes(ranges)
            var dst = Span(scratch)[:n]
            if case .some(ref ring) = positioned:
                guard case .some(ref source) = file else:
                    raise Error("raw control needs one shard")
                ring.read_many_into_at(source, ranges, dst)
            else:
                var pos = 0
                for i in range(len(requests)):
                    var r = ranges[i]
                    var part = dst[pos : pos + r.length]
                    ref path = data.paths[requests[i].file]
                    if case .some(ref src) = windows:
                        part.copy_from(src.view_at(r.offset, r.length))
                    elif case .some(ref f) = file:
                        _ = f.seek(r.offset)
                        assert_equal(f.read(part), r.length)
                    elif prior:
                        var src = FileWindows(path, method=legacy)
                        part.copy_from(src.view_at(r.offset, r.length))
                    else:
                        with open(path, "r") as f:
                            if r.offset:
                                _ = f.seek(r.offset)
                            assert_equal(f.read(part), r.length)
                    pos += r.length
            consume(dst)
    else:

        def accept(batch: Batch[_]) raises {mut consume}:
            consume(batch.bytes)

        data.visit(reader, group, overlap, accept)
    var elapsed = perf_counter_ns() - start
    var cpu_us = external_call["clock", Int]() - cpu
    var physical = read_bytes() - before
    assert_equal(sum, data.expected)
    assert_equal(counts, data.histogram)
    var first = times[0]
    sort(Span(waits))
    sort(Span(times))
    var steps = len(waits)
    var stats = reader.stats()
    print(
        mode,
        trial,
        setup,
        first,
        elapsed,
        Float64(data.total) / Float64(elapsed),
        Float64(len(data.requests)) * 1e9 / Float64(elapsed),
        steps,
        waits[steps // 2],
        waits[steps * 95 // 100],
        waits[steps * 99 // 100],
        cpu_us,
        physical,
        stats.opens - previous.opens,
        stats.reads - previous.reads,
        stats.peak_pending,
        String(reader.method()) if not control else "-",
        high_water(),
        len(listdir("/proc/self/fd")),
        times[steps // 2],
        times[steps * 95 // 100],
        times[steps * 99 // 100],
        stats.hints - previous.hints,
        stats.mapped_bytes - previous.mapped_bytes,
        stats.borrowed_bytes - previous.borrowed_bytes,
        stats.hint_bytes - previous.hint_bytes,
        sep=",",
    )
    if cold and reader.method() == .mmap:
        # A cold run can become hot within a pass. Unmap before evicting
        # for the next measurement, including for a different control.
        saved = None


def trial_index(trial: Int, i: Int, n: Int) -> Int:
    """Vary predecessors to balance warmed and displaced cache effects."""
    var j = n - i - 1 if n % 2 and (trial // n) % 2 else i
    var shift = (j + 1) // 2 if j % 2 else n - j // 2
    return (trial + shift) % n


def main() raises:
    var args = argv()
    var overlap = False
    var reopen = False
    var histogram = False
    var take: Optional[Int] = None
    var cycle: Optional[Int] = None
    var argc = len(args)
    while argc > 1:
        var arg = args[argc - 1]
        if arg == "--overlap" and not overlap:
            overlap = True
        elif arg == "--reopen" and not reopen:
            reopen = True
        elif arg == "--histogram" and not histogram:
            histogram = True
        elif arg.startswith("--take=") and not take:
            take = Int(arg.removeprefix("--take="))
        elif arg.startswith("--cycle=") and not cycle:
            cycle = Int(arg.removeprefix("--cycle="))
        elif arg.startswith("--"):
            raise Error(t"Unknown or repeated option {arg}")
        else:
            break
        argc -= 1
    if argc < 7 or argc > 10:
        raise Error(
            "bench_batches DIR loose|packed|images|vision|tokens|robot|sparse N"
            " BYTES GROUP REPS [seq|stride|shuffle] [warm|cold] [depth]"
            " [--overlap] [--reopen] [--histogram] [--take=RECORDS]"
            " [--cycle=RECORDS]"
        )
    var layout = String(args[2])
    var n = Int(args[3])
    var width = Int(args[4])
    var group = Int(args[5])
    var reps = Int(args[6])
    var order = String(args[7]) if argc > 7 else "seq"
    var temp = String(args[8]) if argc > 8 else "warm"
    var depth = Int(args[9]) if argc > 9 else 128
    # Keep the inode budget small even when testing a million ranges.
    var record_limit = 65536 if layout in ("loose", "images") else 1 << 20
    if (
        n < 1
        or n > record_limit
        or width <= 0
        or width > (2 << 30) // n
        or group <= 0
        or group > min(4096, (8 << 20) // width)
        or reps < 1
    ):
        raise Error(
            t"Use 1..{record_limit} records, at most 2 GiB total,"
            t" 4096 samples and 8 MiB per batch"
        )
    if (
        layout
        not in (
            "loose",
            "packed",
            "images",
            "vision",
            "tokens",
            "robot",
            "sparse",
        )
        or order not in ("seq", "stride", "shuffle")
        or temp not in ("warm", "cold")
        or not 1 <= depth <= 1024
    ):
        raise Error("Invalid layout, order or cache setting")
    var tmp = TemporaryDirectory(dir=String(args[1]))
    try:
        var data = Fixture(
            tmp.name, layout, n, width, order, take=take, cycle=cycle
        )
        data.verify(
            width, layout, group, .auto, depth, overlap, histogram=histogram
        )
        data.verify(width, layout, group, .pread, depth, overlap)
        data.verify(width, layout, group, .mmap, depth, overlap)
        var ring = True
        try:
            _ = BatchReader([], method=.uring, depth=depth)
        except e:
            ring = False
            print("skipping ring controls", e)
        if ring:
            data.verify(width, layout, group, .uring, depth, overlap)
        var direct = ring and temp == "cold"
        if direct:
            try:
                _ = DirectFile(data.paths[0])
            except e:
                direct = False
                print("skipping direct control", e)
        if direct:
            data.verify(width, layout, group, .direct, depth, overlap)
        print("overlap", overlap)
        if reopen:
            print("reopen", reopen)
        if histogram:
            print("histogram", histogram)
        if take or cycle:
            var count = len(data.requests)
            print("take", count, "cycle", cycle.or_else(count))
        print(
            "verified",
            layout,
            n,
            width,
            group,
            order,
            temp,
            depth,
            data.total,
            data.expected,
        )
        metadata(data.paths)
        var modes: List[String] = ["auto", "pread", "sync", "mmap"]
        if ring:
            modes.append("uring")
            if len(data.paths) == 1:
                modes.append("raw")
        if layout != "robot" and (len(data.paths) == 1 or n <= 1024):
            modes.append("mapped")
            if order == "seq" or n <= 1024 or len(data.paths) > 1:
                modes.append("windows")
        if direct:
            modes.append("direct")
        var saved = List[Optional[BatchReader]](
            length=len(modes), fill_with=lambda i: Optional[BatchReader]()
        )
        print(
            "mode,trial,setup_ns,first_ns,elapsed_ns,GBps,samples_s,steps,p50_ns,p95_ns,p99_ns,cpu_us,read_bytes,opens,reads,peak,actual,process_hwm_kib,process_fds,step50_ns,step95_ns,step99_ns,hints,mapped_bytes,borrowed_bytes,hint_bytes"
        )
        for trial in range(reps):
            for i in range(len(modes)):
                var index = trial_index(trial, i, len(modes))
                measure(
                    data,
                    saved[index],
                    modes[index],
                    group,
                    depth,
                    trial,
                    temp == "cold",
                    overlap,
                )
                if reopen:
                    # Reset descriptors and scheduling history before any
                    # other trial. The next setup pays for a fresh reader.
                    saved[index] = None
    finally:
        tmp.__exit__()
