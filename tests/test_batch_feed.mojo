"""Verify every upload, including cancellation after enqueuing a copy."""

from std.sys import argv
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal, assert_raises, assert_true
from max.gpu.host import DeviceBuffer, DeviceContext

from flywheel import (
    BatchReader,
    BatchFeed,
    Sample,
    SampleInfo,
    ReadMethod,
    TransferKind,
)
from test_batches import byte_at, size, write


def exercise(
    ctx: DeviceContext[],
    paths: List[String],
    mode: ReadMethod,
    slots: Int,
    share: Bool,
) raises:
    var reader = BatchReader(
        paths.copy(), method=mode, max_bytes=65536, max_open=2
    )
    var feed = BatchFeed(ctx, reader, slots=slots, share=share)
    if share:
        assert_true(feed.transfer_kind() == .shared)
    var requests = List[Sample]()
    var expected = List[Byte]()
    for i in range(131):
        var file = 1 + i % 4
        var n = 0 if i < 4 else (i * 127) % 8101
        requests.append(Sample(file, i, n))
        for j in range(n):
            expected.append(byte_at(file, i + j))
    var output = List[Byte](length=len(expected) + 2, fill=91)
    var pos = 0
    var seen = 0
    var cancel = True

    def consume(
        device: DeviceContext[],
        parts: List[SampleInfo],
        data: DeviceBuffer[.uint8],
    ) raises {mut output, mut pos, mut seen, imm}:
        var used = 0
        for part in parts:
            assert_equal(part.file, requests[seen].file)
            assert_equal(part.offset, requests[seen].offset)
            assert_equal(part.start, used)
            assert_equal(part.count, requests[seen].count.or_else(-1))
            used += part.count
            seen += 1
        assert_equal(used, len(data))
        if used:
            # SAFETY: disjoint checked batches. Output stays live through drain.
            device.enqueue_copy(
                output.unsafe_ptr().unsafe_offset(1 + pos), data
            )
            pos += used
            if cancel:
                raise Error("stop after copy")

    with assert_raises(contains="stop after copy"):
        feed.for_each(reader, requests, 4, consume)
    assert_true(pos > 0)
    for i in range(pos):
        assert_equal(output[i + 1], expected[i])
    cancel = False
    for _ in range(3):
        seen = 0
        pos = 0
        feed.for_each(reader, requests, 4, consume)
        assert_equal(pos, len(expected))
        assert_equal(seen, len(requests))
        for i in range(pos):
            if output[i + 1] != expected[i]:
                raise Error(t"wrong byte at {i}")
        assert_equal(output[0], 91)
        assert_equal(output[pos + 1], 91)
    with assert_raises():
        feed.send(reader, [Sample(1, -1, 0)], consume)
    with assert_raises():
        feed.for_each(reader, requests, 0, consume)
    print("feed", mode, feed.transfer_kind(), slots, pos)


def drop_pending(ctx: DeviceContext[], paths: List[String]) raises:
    var reader = BatchReader(paths.copy(), max_bytes=128)
    var output = List[Byte](length=128, fill=0)

    def receive(
        device: DeviceContext[],
        parts: List[SampleInfo],
        data: DeviceBuffer[.uint8],
    ) raises {mut output}:
        # SAFETY: the consuming helper drops the feed before returning.
        device.enqueue_copy(output.unsafe_ptr(), data)

    def finish(var feed: BatchFeed) raises {mut reader, imm receive}:
        feed.send(reader, [Sample(1, 0, 128)], receive)

    for overlap in [True, False]:
        var feed = BatchFeed(ctx, reader, overlap=overlap)
        if not overlap:
            assert_true(not feed.overlaps())
        # A loan can survive a terminal wait error on another reader.
        var outstanding = feed._slots[0].host.storage.copy()
        with assert_raises(contains="Outstanding read"):
            feed.send(reader, [Sample(1, 0, 128)], receive)
        _ = outstanding^
        output[1] = 0
        finish(feed^)
        for i in range(len(output)):
            assert_equal(output[i], byte_at(1, i))


def main() raises:
    var ctx = DeviceContext()
    var tmp = TemporaryDirectory()
    try:
        var paths = List[String]()
        for i in range(5):
            var path = String(t"{tmp.name}/{i}")
            write(path, i, size(i))
            paths.append(path^)
        drop_pending(ctx, paths)
        var modes: List[ReadMethod] = [.auto, .pread]
        for arg in argv()[1:]:
            if arg == "share":
                exercise(ctx, paths, .auto, 2, True)
            else:
                modes.append(ReadMethod.parse(arg))
        for mode in modes:
            for slots in [1, 2, 3]:
                exercise(ctx, paths, mode, slots, False)
    finally:
        tmp.__exit__()
