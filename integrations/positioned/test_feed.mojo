"""Check every delivered byte after drain, including stopped consumers."""

from std.io import FileHandle
from std.sys import argv
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal, assert_raises, assert_true
from max.gpu.host import DeviceContext, DeviceBuffer
from io_uring import DirectFile, FileRange, PositionedReader
from flywheel import DeviceConsumer, DeviceWindow
from positioned_feed import PositionedFeed


struct Collect(DeviceConsumer):
    var result: List[UInt8]
    var received: Int
    var stop: Int
    var calls: Int

    def __init__(out self, n: Int):
        self.result = List[UInt8](length=n + 2, fill=55)
        self.received = 0
        self.stop = 0
        self.calls = 0

    def consume(
        mut self,
        ctx: DeviceContext[],
        window: DeviceWindow,
    ) raises:
        var offset = window.offset
        assert_equal(offset, self.received)
        assert_true(0 < len(window) <= len(self.result) - 2 - offset)
        # SAFETY: this test keeps the output alive through stream(), including
        # its exceptional exit. Guard bytes surround the output range.
        ctx.enqueue_copy(
            self.result.unsafe_ptr().unsafe_offset(1 + offset), window.bytes
        )
        self.received += len(window)
        self.calls += 1
        if self.stop and self.received >= self.stop:
            raise Error("Consumer cancelled with a queued copy")

    def verify(self, expected: List[UInt8], n: Int) raises:
        assert_equal(self.received, n)
        assert_equal(self.result[0], 55)
        assert_equal(self.result[len(self.result) - 1], 55)
        for i in range(n):
            if self.result[i + 1] != expected[i]:
                raise Error(String("Wrong result at ", i))


def check(
    var feed: PositionedFeed,
    mut file: FileHandle,
    data: List[UInt8],
    width: Int,
) raises:
    _ = file.seek(9)
    var ranges = List[FileRange]()
    var expected = List[UInt8]()
    for i in range(195):
        var pos = (32539 * i) % (len(data) - width - 3)
        var n = width + 3 if i % 17 == 0 else i % 19
        ranges.append(FileRange(pos, n))
        ranges.append(FileRange(Int.max, 0))
        for j in range(n):
            expected.append(data[pos + j])
    var sink = Collect(len(expected))
    var bad: Array[FileRange, 2] = [
        FileRange(0, width + 1),
        FileRange(Int.max, 1),
    ]
    with assert_raises(contains="overflows"):
        feed.stream(file, Span(bad), sink)
    # More ranges than the ring's depth still share one slot.
    var small = List[FileRange]()
    var small_expected = List[UInt8]()
    for i in range(100):
        small.append(FileRange(7 * i, 4))
        for j in range(4):
            small_expected.append(data[7 * i + j])
    var small_sink = Collect(len(small_expected))
    feed.stream(file, Span(small), small_sink)
    small_sink.verify(small_expected, 400)
    assert_equal(small_sink.calls, 1)
    feed.stream(file, Span(ranges)[:0], sink)
    feed.stream(file, Span(ranges)[1:2], sink)
    sink.verify(expected, 0)
    for i in range(1, 5):
        sink.stop = width * i
        with assert_raises(contains="cancelled"):
            feed.stream(file, Span(ranges), sink)
        assert_true(sink.received >= sink.stop)
        sink.verify(expected, sink.received)
        sink.received = 0
        # The preceding complete window may be observed, but the incomplete
        # request must not be sent even when the kernel read a short prefix.
        bad[0] = FileRange(0, width)
        bad[1] = FileRange(len(data) - 2, 3)
        sink.stop = 0
        with assert_raises(contains="unexpected EOF"):
            feed.stream(file, Span(bad), sink)
        sink.verify(expected, width)
        sink.received = 0
        feed.stream(file, Span(ranges), sink)
        sink.verify(expected, len(expected))
        sink.received = 0
    assert_equal(file.seek(0, 1), 9)


def check_direct(
    ctx: DeviceContext[],
    var reader: PositionedReader,
    path: String,
    data: List[UInt8],
) raises:
    var file = DirectFile(path)
    var block = file.offset_alignment()
    var feed = PositionedFeed(ctx, reader^, 8 * block, chunk=4 * block)
    # Whole blocks out of order, then misaligned ranges and the file's tail.
    var ranges = List[FileRange]()
    for i in range(40):
        ranges.append(FileRange((i * 7 % 40) * block, block))
    ranges.append(FileRange(3, 20 * block))
    ranges.append(FileRange(len(data) - block - 5, block + 5))
    var expected = List[UInt8]()
    for r in ranges:
        for j in range(r.length):
            expected.append(data[r.offset + j])
    var sink = Collect(len(expected))
    feed.stream(file, Span(ranges), sink)
    sink.verify(expected, len(expected))
    sink.received = 0
    var late: Array[FileRange, 1] = [FileRange(len(data) - 2, 3)]
    with assert_raises(contains="unexpected EOF"):
        feed.stream(file, Span(late), sink)
    sink.verify(expected, 0)
    feed.stream(file, Span(ranges), sink)
    sink.verify(expected, len(expected))


def main() raises:
    var args = argv()
    var require = len(args) == 2 and args[1] == "--require-ring"
    var fallback = len(args) == 2 and args[1] == "--require-fallback"
    if len(args) != 1 and not (require or fallback):
        raise Error("Expected --require-ring or --require-fallback")
    var ctx = DeviceContext()
    with assert_raises(contains="Positive"):
        _ = PositionedFeed(ctx, PositionedReader.synchronous(), 0)
    with assert_raises(contains="Positive"):
        _ = PositionedFeed(ctx, PositionedReader.synchronous(), 1, slots=0)
    with assert_raises(contains="Positive"):
        _ = PositionedFeed(ctx, PositionedReader.synchronous(), 1, chunk=-1)
    with assert_raises(contains="overflow"):
        _ = PositionedFeed(ctx, PositionedReader.synchronous(), Int.max)
    with TemporaryDirectory() as directory:
        var path = directory + "/input"
        var data = List[UInt8](capacity=2100009)
        for i in range(2100009):
            data.append(UInt8((i * 73) ^ (i >> 9) ^ (i >> 17)))
        with open(path, "w") as f:
            f.write_all(Span(data))
        var file = open(path, "r")
        for slots in [1, 2, 3]:
            for sync in [True, False]:
                var reader = PositionedReader.synchronous() if sync else PositionedReader(
                    allow_fallback=not require
                )
                var width = 511 if slots == 1 else 65537
                var feed = PositionedFeed(
                    ctx, reader^, width, slots=slots, chunk=width // 3
                )
                if sync or require or fallback:
                    assert_equal(
                        feed.method(), "pread" if sync or fallback else "uring"
                    )
                print(
                    "method",
                    feed.method(),
                    "slots",
                    slots,
                    "registered",
                    feed.registered_slots(),
                )
                check(feed^, file, data, width)
        check_direct(ctx, PositionedReader.synchronous(), path, data)
        check_direct(
            ctx, PositionedReader(allow_fallback=not require), path, data
        )
    print("Positioned feed, partial tails, cancellation and reuse passed")
