"""Read the whole file in request order and check every byte on one device."""
from std.ffi import external_call
from std.io import RawFileDescriptor
from std.math import ceildiv
from std.random import seed, shuffle
from std.sys import argv
from std.time import perf_counter
from max.gpu.host import DeviceContext
from io_uring import DirectFile, FileRange, PositionedReader
from positioned_feed import PositionedFeed
from throughput import Checksum


def main() raises:
    var args = argv()
    if len(args) != 8 and len(args) != 9:
        raise Error(
            "Expected FILE METHOD BLOCK_KiB SLOT_KiB SLOTS"
            " sequential|permuted|shuffled RUNS [warm|cold]"
        )
    var block = Int(args[3])
    var width = Int(args[4])
    var slots = Int(args[5])
    var runs = Int(args[7])
    if not (
        1 <= block <= 1048576
        and 1 <= width <= 1048576
        and 1 <= slots <= 32
        and 1 <= runs <= 10000
    ):
        raise Error("Invalid block, slot or repetition count")
    var method = args[2]
    var direct: Optional[DirectFile] = None
    match method:
        case "auto" | "pread" | "uring":
            pass
        case "direct":
            direct = DirectFile(args[1])
        case _:
            raise Error("Select auto, pread, uring or direct")
    var shuffled = args[6] == "shuffled"
    var permuted = args[6] == "permuted"
    if not permuted and not shuffled and args[6] != "sequential":
        raise Error("Select sequential, permuted or shuffled order")
    var cold = len(args) == 9 and args[8] == "cold"
    if len(args) == 9 and not cold and args[8] != "warm":
        raise Error("Select cold or warm")
    var file = open(args[1], "r")
    var size = Int(file.seek(0, 2))
    if size <= 0:
        raise Error("Empty input")
    block <<= 10
    width <<= 10
    var pieces = ceildiv(size, block)
    var ranges = List[FileRange](capacity=pieces)
    for i in range(pieces):
        var index = i // 2 + (i % 2) * ceildiv(pieces, 2) if permuted else i
        var pos = index * block
        ranges.append(FileRange(pos, min(size - pos, block)))
    if shuffled:
        seed(1376)
        shuffle(ranges)
    var start = perf_counter()
    var ctx = DeviceContext()
    var ready = perf_counter()
    var reader = (
        PositionedReader.synchronous() if method
        == "pread" else PositionedReader(allow_fallback=method == "auto")
    )
    var feed = PositionedFeed(ctx, reader^, width, slots=slots, chunk=block)
    ctx.synchronize()
    print(
        "setup",
        perf_counter() - ready,
        "context",
        ready - start,
        "bytes",
        size,
        "ranges",
        pieces,
        "method",
        "direct" if direct else feed.method(),
        "slots",
        slots,
        "registered",
        feed.registered_slots(),
    )
    var expected: UInt32 = 0
    for i in range(runs + 1):
        var sink = Checksum(ctx)
        ctx.synchronize()
        if cold:
            # POSIX_FADV_DONTNEED drops the clean pages of this file.
            var rc = external_call["posix_fadvise", Int32](
                RawFileDescriptor(file)._raw(), Int(0), Int(0), Int32(4)
            )
            if rc:
                raise Error("Could not evict the page cache")
        var t = perf_counter()
        if case .some(ref unbuffered) = direct:
            feed.stream(unbuffered, Span(ranges), sink)
        else:
            feed.stream(file, Span(ranges), sink)
        var value = sink.read(ctx)
        var dt = perf_counter() - t
        if not i:
            expected = value
        if value != expected or Int(file.seek(0, 1)) != size:
            raise Error("Checksum or file cursor changed")
        print(
            "trial",
            i,
            "seconds",
            dt,
            "GBps",
            Float64(size) / 1e9 / dt,
            "checksum",
            value,
        )
