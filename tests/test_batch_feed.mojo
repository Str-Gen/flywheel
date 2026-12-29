"""Verify every upload, including cancellation after enqueuing a copy."""

from std.sys import argv
from std.sys.info import CompilationTarget
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal, assert_raises, assert_true
from max.gpu.host import DeviceContext

from flywheel import (
    BatchFeed,
    BatchReader,
    DeviceBatch,
    HostWindow,
    ReadMethod,
    Sample,
    TransferKind,
)
from flywheel._binding import CAN_BIND
from test_batches import byte_at, check, quarter_pass, size, write


def exercise(
    ctx: DeviceContext[],
    paths: List[String],
    mode: ReadMethod,
    slots: Int,
    share: Bool,
) raises:
    var reader = BatchReader(
        paths.copy(), method=mode, batch_bytes=65536, max_open=2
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
        batch: DeviceBatch[_],
    ) raises {mut output, mut pos, mut seen, imm}:
        var used = 0
        for i in range(len(batch)):
            var part = batch.samples[i]
            assert_equal(len(batch[i]), part.count)
            assert_equal(part.file, requests[seen].file)
            assert_equal(part.offset, requests[seen].offset)
            assert_equal(part.start, used)
            assert_equal(part.count, requests[seen].count.or_else(-1))
            used += part.count
            seen += 1
        assert_equal(used, len(batch.bytes))
        assert_true(
            batch.bytes.context_unknown() == device.copy().into_unknown_target()
        )
        if used:
            device.enqueue_copy(
                Span(output)[1 + pos : 1 + pos + used], batch.bytes
            )
            pos += used
            if cancel:
                raise Error("stop after copy")

    with assert_raises(contains="stop after copy"):
        feed.for_each(reader, requests, 4, consume)
    assert_true(not feed._pending)
    assert_true(not feed._failed)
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


def slices(ctx: DeviceContext[], paths: List[String]) raises:
    # Reverse the samples to prove each slice starts at its own boundary.
    var reader = BatchReader(paths.copy(), batch_bytes=128)
    var feed = BatchFeed(ctx, reader)
    var output = List[Byte](length=96, fill=0)

    def reverse(
        device: DeviceContext[], batch: DeviceBatch[_]
    ) raises {mut output}:
        assert_equal(len(batch), 3)
        assert_equal(len(batch[1]), 0)
        device.enqueue_copy(Span(output)[:64], batch[2])
        device.enqueue_copy(Span(output)[64:], batch[0])

    var requests = [Sample(1, 5, 32), Sample(2, 9, 0), Sample(3, 7, 64)]
    feed.for_each(reader, requests, 3, reverse)
    for i in range(64):
        assert_equal(output[i], byte_at(3, 7 + i))
    for i in range(32):
        assert_equal(output[64 + i], byte_at(1, 5 + i))


def drop_pending(ctx: DeviceContext[], paths: List[String]) raises:
    var reader = BatchReader(paths.copy(), batch_bytes=128)
    var output = List[Byte](length=128, fill=0)

    def receive(
        device: DeviceContext[],
        batch: DeviceBatch[_],
    ) raises {mut output}:
        # The consuming helper drops the feed before returning.
        device.enqueue_copy(Span(output), batch.bytes)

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


def lost_wait(
    ctx: DeviceContext[], paths: List[String], output: MutSpan[Byte, _]
) raises:
    var reader = BatchReader(paths.copy(), method=.pread, batch_bytes=128)
    var feed = BatchFeed(ctx, reader)

    def receive(
        device: DeviceContext[],
        batch: DeviceBatch[_],
    ) raises {imm output}:
        # The caller owns output through the final drain of this feed.
        device.enqueue_copy(output, batch.bytes)

    def interrupt(var other: BatchReader) raises {mut feed, mut reader}:
        # Start a real pair of reads in the second slot, then inject the
        # terminal state reached after both completion waits fail.
        var requests = [Sample(1, 64, 64), Sample(1, 0, 64)]
        ref slot = feed._slots[1].host
        other._io.plan(requests)
        other._io.start(slot, requests)
        guard case .some(ref queue) = other._io.queue else:
            raise Error("Missing queue")
        queue._failed = True
        with assert_raises(contains="Reopen"):
            other._io.finish(slot)
        assert_equal(slot.storage.count(), 3)
        with assert_raises(contains="Outstanding read"):
            feed.prepare(reader, requests)
        assert_equal(feed._slots[1].host.storage.count(), 3)
        # Keep the queue alive until after the attempted reuse.
        assert_true(other._io.poisoned)

    var other = BatchReader(paths.copy(), method=.uring, batch_bytes=128)
    feed.send(reader, [Sample(1, 0, 128)], receive)
    interrupt(other^)
    assert_true(not feed._pending)
    for i in range(len(output)):
        assert_equal(output[i], byte_at(1, i))
    assert_equal(feed._slots[1].host.storage.count(), 1)
    feed.send(reader, [Sample(2, 0, 128)], receive)
    feed.synchronize()
    for i in range(len(output)):
        assert_equal(output[i], byte_at(2, i))


def nested(ctx: DeviceContext[], paths: List[String]) raises:
    var reader = BatchReader(paths.copy(), batch_bytes=128, max_open=1)
    var left = BatchFeed(ctx, reader)
    var right = BatchFeed(DeviceContext(), reader)
    var a = List[Byte](length=128, fill=0)
    var b = List[Byte](length=128, fill=0)
    var stop = True

    def outer(
        ca: DeviceContext[],
        first: DeviceBatch[_],
    ) raises {mut a, mut b, mut right, imm}:
        def inner(
            cb: DeviceContext[],
            second: DeviceBatch[_],
        ) raises {mut a, mut b, imm}:
            assert_equal(first.samples[0].file, 1)
            assert_equal(second.samples[0].file, 2)
            # Keep both destinations through both drains.
            ca.enqueue_copy(Span(a), first.bytes)
            cb.enqueue_copy(Span(b), second.bytes)
            if stop:
                raise Error("nested stop")

        right.consume(inner)

    with assert_raises(contains="prepare"):
        left.consume(outer)
    left.prepare(reader, [Sample(1, 0, 128)])
    with assert_raises(contains="cancel"):
        left.prepare(reader, [Sample(1, 0, 128)])
    left.cancel()
    left.prepare(reader, [Sample(1, 0, 128)])
    right.prepare(reader, [Sample(2, 7, 128)])
    with assert_raises(contains="nested stop"):
        left.consume(outer)
    for i in range(128):
        assert_equal(a[i], byte_at(1, i))
        assert_equal(b[i], byte_at(2, i + 7))
    stop = False
    for i in range(32):
        left.prepare(reader, [Sample(1, i, 128)])
        right.prepare(reader, [Sample(2, 7, 128)])
        left.consume(outer)
        left.synchronize()
        right.synchronize()
        assert_equal(a[0], byte_at(1, i))


def mapped_input(ctx: DeviceContext[], paths: List[String], share: Bool) raises:
    var reader = BatchReader(
        paths.copy(), method=.mmap, max_open=1, batch_bytes=128
    )
    var first = [Sample(1, 17, 128)]
    check(reader.read(first), first)
    var feed = BatchFeed(ctx, reader, slots=1, share=share)
    var result = List[Byte](length=128, fill=0)

    def collect(
        device: DeviceContext[],
        batch: DeviceBatch[_],
    ) raises {mut result}:
        assert_equal(len(batch.bytes), len(result))
        device.enqueue_copy(Span(result), batch.bytes)

    feed.for_each(reader, [Sample(2, 13, 64), Sample(2, 77, 64)], 2, collect)
    for i in range(len(result)):
        assert_equal(result[i], byte_at(2, 13 + i))
    # Only CPU results may borrow directly from the file.
    assert_equal(reader.stats().borrowed_bytes, 128)
    assert_equal(reader.stats().mapped_bytes, 128)
    check(reader.current(), first)


def kept_slot(reader: BatchReader) -> Int:
    """Find the reader's first upload slot, or zero without one."""
    comptime if CAN_BIND:
        if case .some(ref feed) = reader._feed:
            return Int(feed._slots[0].host.storage[].bytes().unsafe_ptr())
    return 0


def from_reader(ctx: DeviceContext[], paths: List[String]) raises:
    var reader = BatchReader(paths.copy(), batch_bytes=128)
    var first = [Sample(1, 17, 128)]
    check(reader.read(first), first)
    var result = List[Byte](length=320, fill=0)
    var pos = 0
    var stop = True

    def collect(
        device: DeviceContext[], batch: DeviceBatch[_]
    ) raises {mut result, mut pos, imm stop}:
        var n = len(batch.bytes)
        device.enqueue_copy(Span(result)[pos : pos + n], batch.bytes)
        pos += n
        if stop:
            raise Error("stop after copy")

    var requests = [Sample(2, 64 * i, 64) for i in range(5)]
    with assert_raises(contains="stop after copy"):
        reader.for_each(ctx, requests, 2, collect)
    assert_equal(pos, 128)
    for i in range(pos):
        assert_equal(result[i], byte_at(2, i))
    stop = False
    pos = 0
    reader.for_each(ctx, requests, 2, collect)
    assert_equal(pos, len(result))
    for i in range(pos):
        assert_equal(result[i], byte_at(2, i))
    check(reader.current(), first)
    # Later calls reuse the registered slots, even one batch at a time.
    var slot = kept_slot(reader)
    assert_true(slot != 0)
    pos = 0
    for i in range(len(requests)):
        reader.for_each(ctx, Span(requests)[i : i + 1], 1, collect)
        assert_equal(kept_slot(reader), slot)
    assert_equal(pos, len(result))
    for i in range(pos):
        assert_equal(result[i], byte_at(2, i))
    # A second stream gets its own slots and still delivers every byte.
    var other = DeviceContext()
    pos = 0
    reader.for_each(other, requests, 2, collect)
    comptime if CAN_BIND:
        assert_true(reader._feed.value()._ctx == other)
    for i in range(pos):
        assert_equal(result[i], byte_at(2, i))
    # An error releases the slots. The next call starts again.
    pos = 0
    stop = True
    with assert_raises(contains="stop after copy"):
        reader.for_each(other, requests, 2, collect)
    assert_equal(kept_slot(reader), 0)
    stop = False
    pos = 0
    reader.for_each(ctx, requests, 2, collect)
    assert_equal(pos, len(result))
    with assert_raises(contains="batch_size"):
        reader.for_each(ctx, requests, 0, collect)
    reader.submit(first)
    with assert_raises(contains="cancel()"):
        reader.for_each(ctx, requests, 2, collect)
    reader.cancel()


def following_files(
    ctx: DeviceContext[], paths: List[String], share: Bool
) raises:
    var reader = BatchReader(
        paths.copy(), max_samples=2, batch_bytes=32768, depth=4, max_open=4
    )
    reader._io._fallback(Error("ring denied"))
    reader._io.policy.probe_in = 8
    # A previous feed warmed the reader's last cache probe.
    reader._io.policy.advise = False
    var a = [Sample(1), Sample(2)]
    var b = [Sample(3), Sample(4)]
    var feed = BatchFeed(ctx, reader, slots=1, share=share)
    var result = List[Byte](length=size(1) + size(2), fill=0)

    def collect(
        device: DeviceContext[],
        batch: DeviceBatch[_],
    ) raises {mut result}:
        assert_equal(len(batch.bytes), len(result))
        assert_equal(batch.samples[0].file, 1)
        assert_equal(batch.samples[1].file, 2)
        # SAFETY: synchronize drains this copy before we inspect the result.
        device.enqueue_copy(Span(result), batch.bytes)

    feed.prepare(reader, a, following=b)
    assert_equal(reader.stats().reads, 2)
    comptime if CompilationTarget.is_linux():
        assert_equal(reader.stats().opens, 4)
    assert_true(reader.stats().hint_bytes <= size(3) + size(4))
    b[1] = Sample(-1)
    feed.consume(collect)
    # A bad prediction cannot spoil this batch or hide the later error.
    feed.prepare(reader, a, following=b)
    feed.cancel()
    # Cancelling forgets the input and leaves the earlier copy queued.
    assert_true(feed._pending)
    with assert_raises(contains="prepare"):
        feed.consume(collect)
    feed.synchronize()
    assert_true(not feed._pending)
    assert_equal(reader.stats().reads, 4)
    for i in range(len(result)):
        if i < size(1):
            assert_equal(result[i], byte_at(1, i))
        else:
            assert_equal(result[i], byte_at(2, i - size(1)))
    with assert_raises(contains="sample 1"):
        feed.prepare(reader, b, following=a)
    feed.prepare(reader, a, following=Span(a)[:1])
    feed.cancel()


def reuse_busy_slot(
    ctx: DeviceContext[], paths: List[String], share: Bool
) raises:
    # Cross the large-page threshold with an unaligned slot. Only the
    # requested bytes should reach the callback, including on reuse.
    var reader = BatchReader(
        paths.copy(), max_open=4, depth=4, batch_bytes=(2 << 20) + 17
    )
    reader._io._fallback(Error("ring denied"))
    reader._io.policy.probe_in = 8
    var feed = BatchFeed(ctx, reader, slots=1, share=share)
    var result = List[Byte](length=2 * (size(1) + size(2)), fill=0)
    var pos = 0

    def collect(
        device: DeviceContext[],
        batch: DeviceBatch[_],
    ) raises {mut result, mut pos}:
        assert_equal(len(batch), 2)
        assert_equal(len(batch.bytes), size(1) + size(2))
        assert_true(len(batch.bytes) <= len(result) - pos)
        device.enqueue_copy(
            Span(result)[pos : pos + len(batch.bytes)], batch.bytes
        )
        pos += len(batch.bytes)

    var groups = [
        Sample(1),
        Sample(2),
        Sample(2),
        Sample(1),
        Sample(1),
        Sample(-1),
    ]
    # A speculative open cannot suppress the error or expose an incomplete
    # group. The failure must drain both earlier copies.
    with assert_raises(contains="sample 1"):
        feed.for_each(reader, groups, 2, collect)
    assert_true(not feed._pending)
    assert_true(reader.stats().hints <= 5)
    assert_true(reader.stats().hint_bytes <= 3 * size(1) + 2 * size(2))
    assert_equal(pos, len(result))
    pos = 0
    for file in [1, 2, 2, 1]:
        for i in range(size(file)):
            if result[pos] != byte_at(file, i):
                raise Error(t"wrong byte at {pos}")
            pos += 1


def partial_pass(ctx: DeviceContext[], path: String) raises:
    var reader, requests = quarter_pass(path)
    var feed = BatchFeed(ctx, reader)
    var output = List[Byte](length=len(requests) * 4096, fill=0)
    var seen = 0

    def consume(
        device: DeviceContext[],
        batch: DeviceBatch[_],
    ) raises {mut output, mut seen, imm requests}:
        assert_equal(len(batch.bytes), 32 * 4096)
        var start = seen * 4096
        for part in batch.samples:
            assert_equal(part.offset, requests[seen].offset)
            seen += 1
        # The disjoint destinations stay live through the final drain.
        device.enqueue_copy(Span(output)[start : seen * 4096], batch.bytes)

    feed.for_each(reader, requests, 32, consume)
    assert_equal(seen, len(requests))
    assert_equal(reader.stats().hint_bytes, 0)
    for i in range(len(requests)):
        for j in range(4096):
            if output[i * 4096 + j] != byte_at(0, requests[i].offset + j):
                raise Error(t"wrong byte at sample {i}, offset {j}")


def main() raises:
    var ctx = DeviceContext()
    var tmp = TemporaryDirectory()
    try:
        var paths = List[String]()
        for i in range(5):
            var path = String(t"{tmp.name}/{i}")
            write(path, i, size(i))
            paths.append(path^)
        slices(ctx, paths)
        drop_pending(ctx, paths)
        nested(ctx, paths)
        from_reader(ctx, paths)
        mapped_input(ctx, paths, False)
        following_files(ctx, paths, False)
        reuse_busy_slot(ctx, paths, False)
        var modes: List[ReadMethod] = [.auto, .pread, .mmap]
        for arg in argv()[1:]:
            if arg == "share":
                mapped_input(ctx, paths, True)
                following_files(ctx, paths, True)
                reuse_busy_slot(ctx, paths, True)
                exercise(ctx, paths, .auto, 2, True)
            else:
                modes.append(ReadMethod.parse(arg))
        for mode in modes:
            if mode == .uring:
                partial_pass(ctx, String(t"{tmp.name}/partial"))
                var output = HostWindow[.uint8](ctx, 128)
                lost_wait(ctx, paths, output.span())
            for slots in [1, 2, 3]:
                exercise(ctx, paths, mode, slots, False)
    finally:
        tmp.__exit__()
