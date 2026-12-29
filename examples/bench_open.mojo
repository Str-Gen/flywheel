"""Time a Linux process's first batch reader and two repeats on warm files."""

from std.ffi import external_call
from std.math import ceildiv
from std.sys import argv
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal
from std.time import perf_counter_ns

from _checksum import checksum
from bench_batches import Fixture, byte_at, read_bytes
from flywheel import Batch, BatchReader


def descriptor_slots() raises -> Int:
    """Return the size of the process descriptor table, including free slots."""
    with open("/proc/self/status", "r") as f:
        var contents = f.read()
        for line in contents.split("\n"):
            if line.startswith("FDSize:"):
                return Int(line.removeprefix("FDSize:").strip())
    raise Error("Missing FDSize")


def measure(
    data: Fixture,
    mut reader: BatchReader,
    group: Int,
    overlap: Bool,
    trial: Int,
) raises -> UInt32:
    var times = List[Int](capacity=ceildiv(len(data.requests), group))
    var total: UInt32 = 0
    var opens = reader.stats().opens
    var before = read_bytes()
    var cpu = external_call["clock", Int]()
    var start = perf_counter_ns()
    var last = start

    def consume(batch: Batch[_]) raises {mut total, mut last, mut times}:
        total += checksum(batch.bytes)
        var end = perf_counter_ns()
        times.append(end - last)
        last = end

    data.visit(reader, group, overlap, consume)
    var elapsed = perf_counter_ns() - start
    var cpu_us = external_call["clock", Int]() - cpu
    var physical = read_bytes() - before
    var slowest = 0
    for i in range(1, len(times)):
        if times[i] > times[slowest]:
            slowest = i
    print(
        trial,
        reader.method(),
        times[0],
        slowest,
        times[slowest],
        elapsed,
        cpu_us,
        physical,
        reader.stats().opens - opens,
        descriptor_slots(),
        sep=",",
    )
    return total


def verify(
    data: Fixture,
    mut reader: BatchReader,
    width: Int,
    group: Int,
    overlap: Bool,
) raises -> UInt32:
    """Check a fourth pass with the same reader and descriptor budget."""
    var file = 0
    var total: UInt32 = 0

    def check(batch: Batch[_]) raises {mut file, mut total, imm}:
        assert_equal(len(batch), min(group, len(data.paths) - file))
        assert_equal(len(batch.bytes), width * len(batch))
        for i in range(len(batch)):
            var part = batch.samples[i]
            assert_equal(part.file, file)
            assert_equal(part.offset, 0)
            assert_equal(part.start, i * width)
            assert_equal(part.count, width)
            var sample = batch[i]
            for j in range(width):
                var expected = byte_at(file, j)
                if sample[j] != expected:
                    raise Error(t"wrong file {file}, byte {j}")
                total += UInt32(expected)
            file += 1

    data.visit(reader, group, overlap, check)
    assert_equal(file, len(data.paths))
    return total


def main() raises:
    var args = argv()
    var overlap = args[len(args) - 1] == "--overlap"
    var count = len(args) - Int(overlap)
    if count != 5 and count != 6:
        raise Error("Expected DIR FILES BYTES GROUP [MAX_OPEN] [--overlap]")
    var files = Int(args[2])
    var width = Int(args[3])
    var group = Int(args[4])
    if not 1 <= files <= 65536 or not 1 <= group <= min(files, 4096):
        raise Error("Expected 1..65536 files and groups of 1..4096 files")
    if not 1 <= width <= min((1 << 30) // files, (8 << 20) // group):
        raise Error("Use positive sizes up to 1 GiB total and 8 MiB per group")
    var limit: Optional[Int] = None
    if count == 6:
        var n = Int(args[5])
        if not 1 <= n <= 1 << 20:
            raise Error("Expected MAX_OPEN in 1..1048576")
        limit = n
    var tmp = TemporaryDirectory(dir=String(args[1]))
    try:
        var data = Fixture(tmp.name, "loose", files, width, "seq")
        var slots = descriptor_slots()
        var start = perf_counter_ns()
        var reader: BatchReader
        if case .some(cap) = limit:
            reader = BatchReader(data.paths.copy(), max_open=cap)
        else:
            reader = BatchReader(data.paths.copy())
        var setup = perf_counter_ns() - start
        print("initial_slots", slots, "setup_ns", setup)
        print(
            "trial,method,first_ns,slowest_group,slowest_ns,elapsed_ns,cpu_us,read_bytes,opens,fd_slots"
        )
        var sums = Array[UInt32, 3](fill=0)
        for i in range(len(sums)):
            sums[i] = measure(data, reader, group, overlap, i)

        # A verification pass could grow the process descriptor table.
        var expected = verify(data, reader, width, group, overlap)
        for value in sums:
            assert_equal(value, expected)
        print("verified", files, width, group, overlap)
    finally:
        tmp.__exit__()
