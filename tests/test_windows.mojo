"""Exercise both sides of each allocation and verify every returned byte."""

from flywheel import (
    DeviceConsumer,
    DeviceWindow,
    FileWindows,
    HostWindow,
    ReadMethod,
)
from max.gpu import WARP_SIZE, global_idx
from max.gpu.host import DeviceBuffer, DeviceContext
from max.gpu.host.info import try_default_accelerator_succeeds
from std.math import ceildiv
from std.sys import argv
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal, assert_raises, assert_true

comptime _WIDTH = 2 << 20
comptime _SIZE = 3 * _WIDTH + 8191
comptime _GPU = try_default_accelerator_succeeds()


def byte_at(i: Int) -> UInt8:
    return UInt8((i * 73) ^ (i >> 7) ^ (i >> 17))


def write_file(path: String, size: Int) raises:
    var file = open(path, "w")
    var bytes = List[UInt8](capacity=size)
    for i in range(size):
        bytes.append(byte_at(i))
    file.write_all(Span(bytes))
    file^.close()


def check(data: ImmSpan[UInt8, _], offset: Int, mask: UInt8 = 0) raises:
    for i in range(len(data)):
        if data[i] != (byte_at(i + offset) ^ mask):
            raise Error(String("Bad byte at offset ", i + offset))


def host(path: String, mode: ReadMethod) raises:
    var src = FileWindows(
        path, method=mode, window_bytes=_WIDTH, lookahead=91, readers=3
    )
    assert_equal(src.size(), _SIZE)
    assert_equal(src.readers(), 3 if src.method() == .pread else 0)
    assert_true(src.transfer_kind() == .host)
    assert_equal(String(src.transfer_kind()), "host")
    var i = 0
    while i < src.size():
        src.select(i)
        src.prefetch(i)
        src.prepare_next()
        src.prepare_next()
        var span = src.view(i)
        assert_equal(len(span), min(src.size(), src.limit() + 91) - i)
        check(span, i)
        i = src.limit()
    # Seek backwards with an outstanding read, skip a window, force
    # a record larger than the normal window, then resume sequential reads.
    for pos in [23, 2 * _WIDTH + 11, 77, _WIDTH - 9, _WIDTH, 0]:
        src.select(pos)
        src.prepare_next()
        check(src.view(pos)[:19], pos)
    src.select(31, minimum=_WIDTH + 977)
    check(src.view(31)[: _WIDTH + 977], 31)
    src.select(5)
    check(src.view(5)[:91], 5)
    var data = List[UInt8](length=_WIDTH + 25, fill=91)
    # Direct reads accept unaligned ranges too.
    src.read_into(83, Span(data)[3 : len(data) - 7])
    check(Span(data)[3 : len(data) - 7], 83)
    assert_equal(data[2], 91)
    assert_equal(data[len(data) - 7], 91)
    check(src.view(5)[:91], 5)
    src.read_into(src.size(), Span(data)[:0])
    for offset in [-1, _SIZE, Int.max]:
        var failed = False
        try:
            src.select(offset)
        except:
            failed = True
        assert_true(failed)
        failed = False
        try:
            src.read_into(offset, Span(data))
        except:
            failed = True
        assert_true(failed)
    src.select(src.size(), minimum=0)
    assert_equal(len(src.view(src.size())), 0)
    print("host", mode, src.method(), "OK")
    # Switch while lookahead is in flight. A former direct descriptor
    # must accept ordinary unaligned positioned reads again.
    if src.method() != .mmap:
        src.select(11)
    src.use_mapping()
    src.select(src.size(), minimum=0)
    src.use_mapping()
    assert_true(src.method() == .mmap)
    assert_equal(src.limit(), src.size())
    check(src.view(11), 11)
    src.read_into(83, Span(data)[3:71])
    check(Span(data)[3:71], 83)


def invert(
    src: ImmPointer[UInt8, ImmUntrackedOrigin],
    dst: MutPointer[UInt8, MutUntrackedOrigin],
    n: UInt32,
):
    var i = global_idx.x
    if i < Int(n):
        dst.unsafe_offset(i)[] = src.unsafe_offset(i)[] ^ 0xFF


struct Collect(DeviceConsumer):
    """Keep host destinations alive across queued copies, even on failure."""

    var bytes: List[UInt8]
    var received: Int
    var stop: Bool

    def __init__(out self, n: Int):
        self.bytes = List[UInt8](length=n, fill=0)
        self.received = 0
        self.stop = True

    def consume(mut self, ctx: DeviceContext[], window: DeviceWindow) raises:
        var offset = window.offset
        ref data = window.bytes
        assert_equal(offset, self.received)
        assert_equal(len(data), min(_WIDTH, len(self.bytes) - offset))
        ctx.enqueue_copy(Span(self.bytes)[offset : offset + len(data)], data)
        self.received += len(data)
        if self.stop and offset:
            raise Error("Consumer stopped")


def gpu(path: String, mode: ReadMethod, share: Bool) raises:
    var ctx = DeviceContext()
    var src = FileWindows(path, method=mode, window_bytes=_WIDTH)
    src.attach(ctx, share=share)
    if share:
        assert_true(src.transfer_kind() == .shared)
    var sink = Collect(src.size())
    with assert_raises(contains="Consumer stopped"):
        src.stream(ctx, sink)
    assert_equal(sink.received, 2 * _WIDTH)
    check(Span(sink.bytes)[: sink.received], 0)
    sink.received = 0
    sink.stop = False
    src.stream(ctx, sink)
    assert_equal(sink.received, src.size())
    check(Span(sink.bytes), 0)
    # Both whole-file scans attach a new source and reject another stream.
    var fresh = FileWindows(path, method=mode, window_bytes=_WIDTH)
    sink.received = 0
    fresh.stream(ctx, sink)
    assert_equal(sink.received, fresh.size())
    check(Span(sink.bytes), 0)
    with assert_raises(contains="different device context"):
        fresh.stream(DeviceContext(), sink)
    var host = List[UInt8](length=src.size(), fill=0)
    var i = 3
    while i < src.size():
        src.select(i)
        src.prefetch(i)
        var n = min(_WIDTH, src.limit() - i)
        var buf = src.enqueue(i, n)
        var dst = ctx.enqueue_create_buffer[.uint8](n)
        comptime threads = WARP_SIZE * 4
        ctx.enqueue_function[invert](
            buf, dst, UInt32(n), grid_dim=ceildiv(n, threads), block_dim=threads
        )
        ctx.enqueue_copy(Span(host)[i : i + n], dst)
        src.prepare_next()
        i += n
    src.synchronize()
    check(Span(host)[3:], 3, 0xFF)
    assert_equal(host[2], 0)
    print("gpu", mode, src.method(), src.transfer_kind(), "OK")
    # A range larger than the staging slot uses a separate mapping.
    # Copy an interior slice across a boundary, even in shared mode.
    var offset = _WIDTH + 73
    src.select(offset, minimum=_WIDTH + 809)
    if src.method() != .mmap:
        assert_true(Bool(src._spill))
    var across = 2 * _WIDTH - 29
    var target = HostWindow[.uint8](ctx, 713)
    ctx.enqueue_copy(target.span(), src.enqueue(across, len(target)))
    src.synchronize()
    check(target.span(), across)
    src.prefetch(3)
    src.use_mapping()
    src.select(_WIDTH + 7)
    var part = src.enqueue(_WIDTH + 7, 793)
    ctx.enqueue_copy(Span(host)[: len(part)], part)
    src.synchronize()
    check(Span(host)[:793], _WIDTH + 7)
    # Drop a fresh source with the device copy and disk read still queued.
    # The destructor must fence both before returning the pages to the OS.
    var witness = HostWindow[.uint8](ctx, _WIDTH)
    witness.span()[0] = 77

    def finish(var pending: FileWindows):
        pass

    var pending = FileWindows(path, method=mode, window_bytes=_WIDTH)
    pending.attach(ctx, share=share)
    pending.prefetch(0)
    ctx.enqueue_copy(witness.span(), pending.enqueue(0, _WIDTH))
    # Keep the source alive past submission, then force its destruction
    # before reading the destination.
    finish(pending^)
    check(witness.span(), 0)


def closures(path: String, mode: ReadMethod, share: Bool) raises:
    var ctx = DeviceContext()
    var src = FileWindows(path, method=mode, window_bytes=_WIDTH)
    if share:
        src.attach(ctx, share=True)
    var bytes = List[Byte](length=src.size(), fill=0)
    var received = 0
    var stop = True

    def collect(
        ctx: DeviceContext[], window: DeviceWindow
    ) raises {mut bytes, mut received, imm stop}:
        var offset = window.offset
        ref data = window.bytes
        assert_equal(offset, received)
        assert_true(len(data) <= _WIDTH)
        ctx.enqueue_copy(Span(bytes)[offset : offset + len(data)], data)
        received += len(data)
        if stop and offset:
            raise Error("Body stopped")

    with assert_raises(contains="Body stopped"):
        src.for_each(ctx, collect)
    # The queued copies were drained before the error was raised.
    assert_equal(received, 2 * _WIDTH)
    check(Span(bytes)[:received], 0)
    var kind = src.transfer_kind()
    if share:
        assert_true(kind == .shared)
    received = 0
    stop = False
    src.prefetch(0)
    src.for_each(ctx, collect)
    assert_equal(received, src.size())
    check(Span(bytes), 0)
    if mode != .mmap:
        # A previous exact selection can leave a temporary mapping.
        # Finish its upload before replacing it with a staging slot.
        src.select(0, minimum=_WIDTH + 133)
        received = 0
        bytes = List[Byte](length=src.size(), fill=0)
        src.for_each(ctx, collect)
        assert_equal(received, src.size())
        check(Span(bytes), 0)
    with assert_raises(contains="different device context"):
        src.for_each(DeviceContext(), collect)
    assert_true(src.transfer_kind() == kind)


def cached_stream(path: String, mode: ReadMethod) raises:
    var ctx = DeviceContext()
    var src = FileWindows(path, method=mode)
    var bytes = List[Byte](length=_SIZE, fill=0)
    var stop = True

    def collect(
        ctx: DeviceContext[], window: DeviceWindow
    ) raises {mut bytes, imm stop}:
        var offset = window.offset
        ref data = window.bytes
        assert_equal(offset, 0)
        assert_equal(len(data), _SIZE)
        ctx.enqueue_copy(Span(bytes), data)
        if stop:
            raise Error("Stop after upload")

    with assert_raises(contains="Stop after upload"):
        src.for_each(ctx, collect)
    check(Span(bytes), 0)
    stop = False
    for _ in range(3):
        bytes = List[Byte](length=_SIZE, fill=0)
        src.for_each(ctx, collect)
        check(Span(bytes), 0)
        assert_equal(src.tell(), 0)
        if src.transfer_kind() != .shared:
            assert_true(Bool(src._device.value().cache))
    var slice = List[Byte](length=201, fill=0)
    ctx.enqueue_copy(Span(slice), src.enqueue(73, len(slice)))
    src.synchronize()
    check(Span(slice), 73)
    # Reattaching replaces the binding and its cached allocation.
    src.attach(ctx)
    assert_true(not src._device.value().cache)
    bytes = List[Byte](length=_SIZE, fill=0)
    src.for_each(ctx, collect)
    check(Span(bytes), 0)


def parallel_stream(path: String, width: Int) raises:
    # A cached scan with more than one large window may use parallel
    # pread. The exact choice depends on affinity and residency.
    var ctx = DeviceContext()
    var bytes = List[Byte]()
    for method in [ReadMethod.auto, ReadMethod.pread]:
        var multi = FileWindows(path, method=method, window_bytes=width)
        multi.attach(ctx)
        if method == .pread:
            assert_equal(multi.readers(), 1)
        elif multi.method() == .pread:
            assert_true(1 <= multi.readers() <= min(6, width // (512 << 10)))
        else:
            assert_equal(multi.readers(), 0)
        var pos = 0

        def part(
            ctx: DeviceContext[], window: DeviceWindow
        ) raises {mut bytes, mut pos}:
            var offset = window.offset
            ref data = window.bytes
            assert_equal(offset, pos)
            assert_true(len(data) <= _SIZE - pos)
            ctx.enqueue_copy(Span(bytes)[pos : pos + len(data)], data)
            pos += len(data)

        for _ in range(2):
            pos = 0
            bytes = List[Byte](length=_SIZE, fill=0)
            multi.for_each(ctx, part)
            assert_equal(pos, _SIZE)
            check(Span(bytes), 0)


def backpressure(path: String, mode: ReadMethod, share: Bool = False) raises:
    # A mapped file stays selected throughout the scan. A callback can
    # still have at most one preceding consumer in flight on this stream.
    comptime width = 4096
    var ctx = DeviceContext()
    var src = FileWindows(path, method=mode, window_bytes=width)
    src.attach(ctx, share=share)
    var host = HostWindow[.uint8](ctx, 128 * width)
    for i in range(len(host)):
        host.span()[i] = 0
    var lag = width if share else 2 * width

    def collect(
        ctx: DeviceContext[], window: DeviceWindow
    ) raises {mut host, imm lag}:
        var offset = window.offset
        ref data = window.bytes
        if offset >= lag:
            var start = offset - lag
            check(host.span()[start : start + width], start)
        if offset == len(host):
            raise Error("Stop after 128 windows")
        # The reader waits for the earlier use before we check its bytes.
        ctx.enqueue_copy(host.span()[offset : offset + len(data)], data)

    with assert_raises(contains="Stop after 128 windows"):
        src.for_each(ctx, collect)
    check(host.span(), 0)
    if share or mode == .mmap:
        assert_true(not src.overlaps())


def digest(
    src: ImmPointer[Byte, ImmUntrackedOrigin],
    dst: MutPointer[UInt32, MutUntrackedOrigin],
    count: UInt32,
):
    # One deliberately slow thread reads the entire window in order.
    var value: UInt32 = 0
    for i in range(Int(count)):
        value = (value ^ (value >> 13)) * 33 + UInt32(src.unsafe_offset(i)[])
    dst[] = value


def rotating(path: String, mode: ReadMethod) raises:
    # Avoid lining up the windows with the fixture's repeating low bits.
    comptime width = 60 << 10
    var ctx = DeviceContext()
    var src = FileWindows(path, method=mode, window_bytes=width, lookahead=13)
    var word = ctx.enqueue_create_buffer[.uint32](1)
    var count = ceildiv(src.size(), width)
    var host = HostWindow[.uint32](ctx, count)
    var expected = List[UInt32](capacity=count)
    for start in range(0, src.size(), width):
        var value: UInt32 = 0
        for i in range(start, min(start + width, src.size())):
            value = (value ^ (value >> 13)) * 33 + UInt32(byte_at(i))
        assert_true(value not in expected)
        expected.append(value)
    var stop = False
    var seen = 0

    def collect(
        stream: DeviceContext[], window: DeviceWindow
    ) raises {mut host, mut seen, imm}:
        var offset = window.offset
        ref data = window.bytes
        assert_equal(offset, seen * width)
        assert_equal(len(data), min(width, _SIZE - offset))
        assert_true(
            data.context_unknown() == stream.copy().into_unknown_target()
        )
        if seen >= 2:
            assert_equal(host.span()[seen - 2], expected[seen - 2])
        stream.enqueue_function[digest](
            data, word, UInt32(len(data)), grid_dim=1, block_dim=1
        )
        stream.enqueue_copy(host.span()[seen : seen + 1], word)
        seen += 1
        if stop and seen == 7:
            raise Error("Stop with a kernel outstanding")

    for overlap in [True, False]:
        src.attach(ctx, overlap=overlap)
        assert_true(not src.overlaps())
        for cancel in [True, False]:
            stop = cancel
            seen = 0
            for i in range(count):
                host.span()[i] = ~expected[i]
            if stop:
                with assert_raises(contains="kernel outstanding"):
                    src.for_each(ctx, collect)
                assert_equal(seen, 7)
            else:
                src.for_each(ctx, collect)
                assert_equal(seen, count)
            for i in range(seen):
                assert_equal(host.span()[i], expected[i])
            if not overlap:
                assert_true(not src.overlaps())
        print("rotating", mode, src.transfer_kind(), src.overlaps())


def early_drop(path: String, mode: ReadMethod) raises:
    var src = FileWindows(path, method=mode, window_bytes=_WIDTH)
    src.select(0)
    check(src.view(1)[:128], 1)


def short_read(path: String, mode: ReadMethod) raises:
    # A range accepted at open time may encounter EOF at completion. Use
    # positioned reads only. A mapping must never be truncated in use.
    write_file(path, _SIZE)
    var src = FileWindows(path, method=mode, window_bytes=_WIDTH, readers=3)
    # The first portion succeeds and a later one hits EOF.
    write_file(path, _WIDTH // 2 + 113)
    var failed = False
    try:
        src.select(0)
    except:
        failed = True
    assert_true(failed)
    with assert_raises():
        _ = src.next_window()
    # Every request was drained, so the same ring can be used again.
    write_file(path, _SIZE)
    src.select(0)
    check(src.view(0), 0)
    # A failed next_window did not skip anything.
    if case .some(window) = src.next_window():
        assert_equal(window.offset, 0)
        check(window.bytes, 0)
    else:
        raise Error("Expected the first window")


def failed_read_into(path: String, mode: ReadMethod) raises:
    """A failed request returns caller storage and leaves the queue usable."""
    write_file(path, _SIZE)
    var src = FileWindows(path, method=mode, window_bytes=_WIDTH)
    # Truncate before starting lookahead, leaving both windows intact.
    var offset = _SIZE - 8191
    write_file(path, offset + 113)
    src.select(0)
    var scratch = List[UInt8](length=8193, fill=91)
    with assert_raises():
        src.read_into(offset, Span(scratch)[1:8192])
    assert_equal(scratch[0], 91)
    assert_equal(scratch[8192], 91)
    check(src.view(0), 0)
    write_file(path, _SIZE)
    src.read_into(offset, Span(scratch)[1:8192])
    check(Span(scratch)[1:8192], offset)
    assert_equal(scratch[0], 91)
    assert_equal(scratch[8192], 91)
    assert_true(src.method() == mode)


def unselected_view(path: String, mode: ReadMethod) raises:
    var src = FileWindows(path, method=mode, window_bytes=_WIDTH)
    if src.method() == .mmap:
        # A mapping is available in full from the start.
        check(src.view(0)[:128], 0)
        return
    with assert_raises(contains="Call select before view"):
        _ = src.view(0)
    src.select(0)
    check(src.view(0)[:128], 0)


def keep_lookahead(path: String, mode: ReadMethod) raises:
    write_file(path, _SIZE)
    var src = FileWindows(path, method=mode, window_bytes=_WIDTH)
    src.select(0)
    src.prepare_next()
    # Exercise the aligned fast path for direct reads.
    var scratch = List[UInt8](length=3 * 4096, fill=0)
    var skip = -Int(scratch.unsafe_ptr()) & 4095
    src.read_into(4096, Span(scratch)[skip : skip + 4096])
    check(Span(scratch)[skip : skip + 4096], 4096)
    check(src.view(0), 0)
    # Changing the file breaks the stability contract on purpose. Only a
    # window that is not read a second time still has the original bytes.
    var zeros = List[UInt8](length=_SIZE, fill=0)
    var file = open(path, "w")
    file.write_all(Span(zeros))
    file^.close()
    src.select(_WIDTH)
    check(src.view(_WIDTH), _WIDTH)
    # The retained window is used once. Later reads see the file again.
    src.select(0)
    assert_equal(src.view(0)[1], 0)
    write_file(path, _SIZE)


def exact_ranges(path: String, mode: ReadMethod) raises:
    var src = FileWindows(path, method=mode, window_bytes=_WIDTH, lookahead=16)
    assert_equal(src.tell(), 0)
    src.seek(37)
    # Within one body, across lookahead, past lookahead, and at EOF.
    for offset in [0, _WIDTH - 27, _WIDTH - 1, _SIZE - 32]:
        var data = src.view_at(offset, 32)
        assert_equal(len(data), 32)
        check(data, offset)
    assert_equal(len(src.view_at(_SIZE, 0)), 0)
    for invalid in [-1, Int.max]:
        with assert_raises(contains="offset="):
            _ = src.view_at(invalid, 0)
        with assert_raises(contains="count="):
            _ = src.view_at(1, invalid)
    with assert_raises(contains="size="):
        _ = src.view_at(_SIZE - 1, 2)
    assert_equal(src.tell(), 37)
    guard case .some(window) = src.next_window() else:
        raise Error("Expected a window after positioned reads")
    assert_equal(window.offset, 37)
    assert_equal(src.tell(), window.offset + len(window))
    src.seek(src.size())
    assert_true(not src.next_window())
    assert_equal(src.tell(), _SIZE)


def next_windows(path: String, mode: ReadMethod) raises:
    var src = FileWindows(
        path, method=mode, window_bytes=_WIDTH, lookahead=91, readers=3
    )
    assert_equal(src.window_bytes(), _WIDTH)
    # Seeking back to the start must restart the same sequence.
    for _ in range(2):
        var pos = 0
        while case .some(window) = src.next_window():
            assert_equal(window.offset, pos)
            assert_equal(len(window.body()), len(window))
            var ahead = min(src.size() - pos - len(window), 91)
            assert_equal(len(window.bytes), len(window) + ahead)
            check(window.bytes, pos)
            pos += len(window)
            if src.method() == .mmap:
                assert_equal(pos, src.size())
        assert_equal(pos, src.size())
        assert_true(not src.next_window())
        src.seek(0)
    # Finish a record in the lookahead and continue right after it.
    var starts = 0
    while case .some(window) = src.next_window():
        assert_equal(window.offset, starts * (_WIDTH + 7))
        check(window.bytes, window.offset)
        starts += 1
        src.seek(min(window.offset + _WIDTH + 7, src.size()))
    assert_equal(starts, 4)
    # select moves the window, but not the position of next_window.
    src.seek(5)
    src.select(2 * _WIDTH + 3)
    if case .some(window) = src.next_window():
        assert_equal(window.offset, 5)
        check(window.bytes, 5)
    src.select(0)
    if src.method() != .mmap:
        if case .some(window) = src.next_window():
            assert_equal(window.offset, _WIDTH)
            check(window.bytes, _WIDTH)
    # An oversized record selected first is returned in one piece.
    src.seek(31)
    src.select(31, minimum=_WIDTH + 977)
    if case .some(window) = src.next_window():
        assert_equal(window.offset, 31)
        assert_true(len(window) >= _WIDTH + 977)
        check(window.bytes, 31)
    src.seek(77)
    for bad in [-1, _SIZE + 1, Int.min, Int.max]:
        with assert_raises(contains="Seek position"):
            src.seek(bad)
    if case .some(window) = src.next_window():
        assert_equal(window.offset, 77)
    src.seek(src.size())
    assert_true(not src.next_window())


def speculative_eof(path: String) raises:
    write_file(path, _SIZE)
    var src = FileWindows(path, method=.pread, window_bytes=_WIDTH, readers=3)
    src.select(0)
    # Force an error in the idle slot. Until it is selected the caller
    # can still finish using the current, fully initialized window.
    write_file(path, _WIDTH + 113)
    src.prepare_next()
    check(src.view(0), 0)
    with assert_raises():
        src.select(_WIDTH)
    write_file(path, _SIZE)
    src.select(_WIDTH)
    check(src.view(_WIDTH), _WIDTH)


def failed_lookahead(path: String, mode: ReadMethod) raises:
    write_file(path, _SIZE)
    var src = FileWindows(path, method=mode, window_bytes=_WIDTH)
    # The first window is intact, but the one after it ends early.
    write_file(path, _WIDTH + 113)
    src.select(0)
    src.prepare_next()
    check(src.view(0), 0)
    # The failure surfaces only when its window is selected.
    with assert_raises():
        src.select(_WIDTH)
    write_file(path, _SIZE)
    src.select(_WIDTH)
    check(src.view(_WIDTH), _WIDTH)
    # Two reads ran at once, so check that no slot got the other's bytes.
    src.select(2 * _WIDTH)
    check(src.view(2 * _WIDTH), 2 * _WIDTH)
    src.select(3 * _WIDTH)
    check(src.view(3 * _WIDTH), 3 * _WIDTH)


def many_windows(path: String, mode: ReadMethod) raises:
    # Small windows keep both slots busy, and each must hold its own bytes.
    comptime width = 64 << 10
    write_file(path, _SIZE)
    var src = FileWindows(path, method=mode, window_bytes=width, lookahead=5)
    for jump in [1, 3, 2]:
        for i in range(0, _SIZE, jump * width):
            src.select(i)
            check(src.view(i), i)
    # Leave the lookahead of an abandoned position running, then go back.
    for i in [9, 40, 10, 0, 41, 42, 9]:
        src.select(i * width + 3)
        check(src.view(i * width + 3), i * width + 3)


def beside_file_handle(path: String) raises:
    """Use FileHandle.seek and FileWindows in one program.

    Both call lseek. Mojo rejects a program that declares one C function with
    two signatures, so this fails to compile if they differ.
    """
    var file = open(path, "r")
    assert_equal(Int(file.seek(0, 2)), _SIZE)
    _ = file.seek(41)
    var src = FileWindows(path, window_bytes=_WIDTH)
    assert_equal(src.size(), _SIZE)
    src.select(7)
    check(src.view(7)[:19], 7)
    # Neither moves the other's position.
    check(Span(file.read_bytes(19)), 41)


def auto_scan(path: String) raises:
    # A single-window scan can skip staging. Exact positioned access and
    # device attachment can still request the normal slot before scanning.
    write_file(path, 8191)
    var exact = FileWindows(path)
    check(exact.view_at(73, 201), 73)
    assert_equal(exact.tell(), 0)
    for width in [1024, 8192]:
        var src = FileWindows(path, window_bytes=width)
        for _ in range(3):
            var pos = 0
            src.seek(0)
            while case .some(window) = src.next_window():
                assert_equal(window.offset, pos)
                check(window.body(), pos)
                pos += len(window)
            assert_equal(pos, 8191)
        check(src.view_at(8190, 1), 8190)
    var changed = FileWindows(path)
    write_file(path, 3)
    with assert_raises():
        _ = changed.next_window()
    assert_equal(changed.tell(), 0)


def cached_scan(path: String) raises:
    # A cached file can be mapped even on the first scan. Seeking into
    # that mapping and returning to the start must preserve byte offsets.
    # Include the partial last page of a parallel mapping.
    for size in [(32 << 20) + 137, _SIZE]:
        write_file(path, size)
        var src = FileWindows(path, window_bytes=_WIDTH)
        for start in [0, _WIDTH + 7, size - 1, 0]:
            src.seek(start)
            var pos = start
            while case .some(window) = src.next_window():
                assert_equal(window.offset, pos)
                check(window.body(), pos)
                pos += len(window)
                assert_equal(src.tell(), pos)
                if src.method() == .mmap:
                    assert_equal(pos, size)
            assert_equal(pos, size)

    # Requesting lookahead retains the staged boundaries.
    var parser = FileWindows(path, window_bytes=_WIDTH, lookahead=1)
    guard case .some(first) = parser.next_window() else:
        raise Error("Missing first window")
    assert_equal(len(first), _WIDTH)
    check(first.bytes, 0)
    assert_equal(len(first.bytes), _WIDTH + 1)


def run(path: String) raises:
    var modes: List[ReadMethod] = [.auto, .mmap, .pread]
    for name in ["auto", "mmap", "pread", "uring", "direct"]:
        assert_equal(String(ReadMethod.parse(name)), name)
    with assert_raises(contains="Choose"):
        _ = ReadMethod.parse("Mmap")
    var with_gpu = False
    var share = False
    var args = argv()
    for i in range(1, len(args)):
        if args[i] == "--gpu":
            with_gpu = True
        elif args[i] == "--share":
            share = True
        elif args[i] == "--uring":
            modes.append(.uring)
        elif args[i] == "--direct":
            modes.append(.direct)
        else:
            raise Error("Expected --uring, --direct, --gpu or --share")
    write_file(path, 0)
    with assert_raises(contains="NUL"):
        _ = FileWindows(String(path, "\x00suffix"))
    for invalid in [0, -1, 257]:
        with assert_raises(contains="readers"):
            _ = FileWindows(path, readers=invalid)
    for invalid in [-1, Int.max]:
        with assert_raises(contains="window_bytes"):
            _ = FileWindows(path, window_bytes=invalid)
        with assert_raises(contains="lookahead"):
            _ = FileWindows(path, lookahead=invalid)
    with assert_raises(contains="multiple"):
        _ = FileWindows(path, method=.direct, window_bytes=1)
    for mode in modes:
        var empty = FileWindows(path, method=mode)
        assert_equal(len(empty.view_at(0, 0)), 0)
        empty.select(0, minimum=0)
        assert_equal(len(empty.view(0)), 0)
        assert_true(not empty.next_window())
        empty.seek(0)
        assert_true(not empty.next_window())
        with assert_raises(contains="Seek position"):
            empty.seek(1)
    auto_scan(path)
    cached_scan(path)
    speculative_eof(path)
    write_file(path, _SIZE)
    beside_file_handle(path)
    if with_gpu:
        comptime if _GPU:
            for width in [1 << 20, 2 << 20, 4 << 20]:
                parallel_stream(path, width)
            backpressure(path, .mmap)
            backpressure(path, .pread)
            if share:
                backpressure(path, .pread, share=True)
    for mode in modes:
        host(path, mode)
        for _ in range(4):
            early_drop(path, mode)
        unselected_view(path, mode)
        exact_ranges(path, mode)
        next_windows(path, mode)
        if mode != .mmap:
            if mode == .uring or mode == .direct:
                failed_read_into(path, mode)
            short_read(path, mode)
            keep_lookahead(path, mode)
            failed_lookahead(path, mode)
            many_windows(path, mode)
        if with_gpu:
            comptime if _GPU:
                cached_stream(path, mode)
                gpu(path, mode, False)
                closures(path, mode, False)
                if mode != .mmap:
                    rotating(path, mode)
                if share and mode != .mmap:
                    gpu(path, mode, True)
                    closures(path, mode, True)
            else:
                raise Error("No GPU in this build")


def main() raises:
    var tmp = TemporaryDirectory()
    try:
        run(String(tmp.name, "/fixture.bin"))
    finally:
        tmp.__exit__()
