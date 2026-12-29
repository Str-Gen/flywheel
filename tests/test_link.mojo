"""Cross-context transfer ownership, offsets, asymmetric tails and reuse."""

from flywheel import DeviceLink, HostCopy, HostWindow, LinkMethod
from flywheel._binding import join_streams
from max.gpu.host import DeviceBuffer, DeviceContext
from std.sys import argv, size_of
from std.testing import _assert_aborts, assert_equal, assert_raises, assert_true


def check_join() raises:
    # Exercise every nonempty subset of failed completions and the clean
    # path. A preceding enqueue error always wins over a later fence error.
    for count in [1, 2, 4]:
        for mask in range(1 << count):
            for enqueue in [False, True]:
                var visits = List[Int](length=count, fill=0)
                var failure: Optional[Error] = None
                if enqueue:
                    failure = Error("enqueue")

                def fence(i: Int) raises {mut visits, imm}:
                    visits[i] += 1
                    if visits[i] == 1 and mask & (1 << i):
                        raise Error(String("fence ", i))

                var error = String()
                try:
                    join_streams(fence, count, failure^)
                except e:
                    error = String(e)
                var expected = String("enqueue" if enqueue else "")
                for i in range(count):
                    assert_equal(visits[i], 1 + ((mask >> i) & 1))
                    if not expected and mask & (1 << i):
                        expected = String("fence ", i)
                assert_equal(error, expected)

    def broken(i: Int) raises:
        raise Error(t"failed wait {i}")

    with assert_raises(contains="failed wait 0"):
        join_streams(broken, 2, borrowed=False)

    # Run before creating any device contexts. A terminal wait cannot
    # return ownership of the caller's buffers.
    def terminal() raises:
        join_streams(broken, 2)

    _assert_aborts(terminal, contains="still borrowed")


def check[dt: DType](buf: DeviceBuffer[dt], n: Int, expected: Int) raises:
    with buf.map_to_host() as values:
        for i in range(len(buf)):
            var value = expected if 1 <= i <= n else 101
            assert_equal(Int(values[i]), value)


def exercise[
    dt: DType
](a: DeviceContext[], b: DeviceContext[], method: LinkMethod) raises:
    comptime item = size_of[Scalar[dt]]()
    var link = DeviceLink[dt](a, b, method=method, window_bytes=17 * item)
    assert_equal(link.staged_bytes(), 0)
    if method != .auto:
        assert_equal(link.uses_peer(), method == .peer)
    var x = a.enqueue_create_buffer[dt](128)
    var y = b.enqueue_create_buffer[dt](128)
    var u = a.enqueue_create_buffer[dt](128)
    var v = b.enqueue_create_buffer[dt](128)
    var retained = 0
    for n in [1, 17, 35, 55, 5, 16]:
        var m = n + 1 if n < 18 else 7
        var left = x.create_sub_buffer[dt](2, n)
        var right = y.create_sub_buffer[dt](3, m)
        var dest_a = u.create_sub_buffer[dt](1, m)
        var dest_b = v.create_sub_buffer[dt](1, n)
        u.enqueue_fill(101)
        v.enqueue_fill(101)
        x.enqueue_fill(Scalar[dt](10 + n))
        y.enqueue_fill(Scalar[dt](31 + m))
        link.exchange(left, right, dest_a, dest_b)
        check(u, m, 31 + m)
        check(v, n, 10 + n)
        x.enqueue_fill(Scalar[dt](42 + n))
        y.enqueue_fill(Scalar[dt](19 + m))
        link.send(left, dest_b)
        link.send(right, dest_a)
        check(u, m, 19 + m)
        check(v, n, 42 + n)
        retained = max(retained, min(n, 17) + min(m, 17))
        assert_equal(
            link.staged_bytes(), 0 if link.uses_peer() else retained * item
        )
    var empty_a = x.create_sub_buffer[dt](0, 0)
    var empty_b = y.create_sub_buffer[dt](0, 0)
    link.send(empty_a, empty_b)
    link.exchange(empty_a, empty_b, empty_a, empty_b)
    var fresh = link.fresh()
    assert_equal(fresh.staged_bytes(), 0)
    assert_equal(fresh.uses_peer(), link.uses_peer())
    var outsider = DeviceContext(0)
    var z = outsider.enqueue_create_buffer[dt](128)
    with assert_raises(contains="stream"):
        link.exchange(z, y, u, v)
    with assert_raises(contains="stream"):
        link.send(x, u)
    with assert_raises(contains="stream"):
        link.send(z, v)
    with assert_raises(contains="length"):
        link.send(x.create_sub_buffer[dt](0, 3), v)
    with assert_raises(contains="disjoint"):
        link.exchange(x, y, x, v)
    with assert_raises(contains="disjoint"):
        link.exchange(
            x.create_sub_buffer[dt](2, 8),
            y.create_sub_buffer[dt](3, 7),
            x.create_sub_buffer[dt](8, 7),
            v.create_sub_buffer[dt](1, 8),
        )
    with assert_raises(contains="length"):
        link.exchange(x, y, u, v.create_sub_buffer[dt](1, 8))
    # Adjacent views in the same allocation are legal.
    link.exchange(
        x.create_sub_buffer[dt](0, 64),
        y.create_sub_buffer[dt](0, 64),
        x.create_sub_buffer[dt](64, 64),
        y.create_sub_buffer[dt](64, 64),
    )
    with x.map_to_host() as data:
        assert_equal(Int(data[64]), 36)
    with y.map_to_host() as data:
        assert_equal(Int(data[64]), 58)


def patterned(
    a: DeviceContext[], b: DeviceContext[], method: LinkMethod
) raises:
    comptime n = 4099
    comptime m = 518
    var x = a.enqueue_create_buffer[.uint32](n)
    var y = b.enqueue_create_buffer[.uint32](m)
    var u = a.enqueue_create_buffer[.uint32](m)
    var v = b.enqueue_create_buffer[.uint32](n)
    var host_x = List[UInt32](unsafe_uninit_length=n)
    var host_y = List[UInt32](unsafe_uninit_length=m)
    var link = DeviceLink[.uint32](a, b, method=method, window_bytes=1025)
    for rep in range(3):
        for i in range(n):
            host_x[i] = UInt32(i * 1237 + rep)
        for i in range(m):
            host_y[i] = UInt32(194811 - i * 19 - rep)
        try:
            a.enqueue_copy(x, host_x[:])
            b.enqueue_copy(y, host_y[:])
            link.exchange(x, y, u, v)
        finally:
            try:
                a.synchronize()
            finally:
                b.synchronize()
        with u.map_to_host() as result:
            for i in range(m):
                assert_equal(result[i], host_y[i])
        with v.map_to_host() as result:
            for i in range(n):
                assert_equal(result[i], host_x[i])
        if not link.uses_peer():
            assert_equal(link.staged_bytes(), 2048)


def check_range(
    buf: DeviceBuffer[.uint32], data: List[UInt32], count: Int
) raises:
    with buf.map_to_host() as result:
        for i in range(len(buf)):
            var expected = data[i + 2] if 1 <= i <= count else UInt32.max
            if result[i] != expected:
                raise Error(String("Wrong staged word at ", i))


def external_aliases(a: DeviceContext[], b: DeviceContext[]) raises:
    # Same-device contexts can wrap overlapping ranges of one allocation
    # with different stream identities. Keep the true owner alive throughout.
    var link = DeviceLink[.uint32](a, b, method=.staged)
    var x = a.enqueue_create_buffer[.uint32](40)
    var y = b.enqueue_create_buffer[.uint32](12)
    var z = a.enqueue_create_buffer[.uint32](12)
    x.enqueue_fill(101)
    y.enqueue_fill(102)
    z.enqueue_fill(103)
    a.synchronize()
    b.synchronize()
    var from_a = x.create_sub_buffer[.uint32](0, 12)
    var overlap = DeviceBuffer[.uint32](
        b, x.unsafe_ptr().unsafe_offset(3), 12, owning=False
    )
    with assert_raises(contains="disjoint"):
        link.send(from_a, overlap)
    with assert_raises(contains="disjoint"):
        link.send(overlap, from_a)
    with assert_raises(contains="disjoint"):
        link.exchange(z, y, from_a, overlap)
    assert_equal(link.staged_bytes(), 0)
    var adjacent = DeviceBuffer[.uint32](
        b, x.unsafe_ptr().unsafe_offset(12), 12, owning=False
    )
    link.exchange(z, y, from_a, adjacent)
    with x.map_to_host() as values:
        for i in range(len(x)):
            assert_equal(
                Int(values[i]), 102 if i < 12 else 103 if i < 24 else 101
            )


def large(
    a: DeviceContext[],
    b: DeviceContext[],
    method: LinkMethod,
    overlap: Bool,
    require: Bool,
) raises:
    # Deliberately leave both an incomplete element and an incomplete
    # last slot in the budget. The short side sometimes fits in one slot.
    comptime width = (2 << 20) + 11
    comptime room = width // 4
    comptime n = 3 * room + 37
    var x = a.enqueue_create_buffer[.uint32](n + 4)
    var y = b.enqueue_create_buffer[.uint32](n + 4)
    var u = a.enqueue_create_buffer[.uint32](n + 2)
    var v = b.enqueue_create_buffer[.uint32](n + 2)
    var host_x = List[UInt32](unsafe_uninit_length=n + 4)
    var host_y = List[UInt32](unsafe_uninit_length=n + 4)
    var link = DeviceLink[.uint32](
        a, b, method=method, window_bytes=width, overlap=overlap
    )
    assert_equal(link.staging_slots(), 0)
    var retained_a = 0
    var retained_b = 0
    var rep = 0
    for p in [
        ((2 << 18) - 1, 0),
        (0, 2 << 18),
        ((2 << 18) + 1, 13),
        (3 << 18, (2 << 18) - 1),
        (1, (4 << 18) - 1),
        (4 << 18, (4 << 18) + 1),
        (77, (5 << 18) + 1),
        (6 << 18, 91),
        (n, 0),
        (33, n),
        (n, room // 3 + 11),
        (0, n),
        (n - 1, n - 7),
        (3, 1),
    ]:
        var (na, nb) = p
        for i in range(n + 4):
            host_x[i] = UInt32(11 * i + rep)
            host_y[i] = UInt32(89325 + 23 * i + rep)
        u.enqueue_fill(UInt32.max)
        v.enqueue_fill(UInt32.max)
        try:
            a.enqueue_copy(x, host_x[:])
            b.enqueue_copy(y, host_y[:])
            link.exchange(
                x.create_sub_buffer[.uint32](3, na),
                y.create_sub_buffer[.uint32](3, nb),
                u.create_sub_buffer[.uint32](1, nb),
                v.create_sub_buffer[.uint32](1, na),
            )
        finally:
            try:
                a.synchronize()
            finally:
                b.synchronize()
        check_range(u, host_y, nb)
        check_range(v, host_x, na)
        rep += 1
        retained_a = max(retained_a, min(room, na))
        retained_b = max(retained_b, min(room, nb))
        if link.uses_peer():
            assert_equal(link.staging_slots(), 0)
            assert_equal(link.staged_bytes(), 0)
        else:
            assert_equal(link.staged_bytes(), 4 * (retained_a + retained_b))
            if not overlap or rep == 1:
                assert_equal(link.staging_slots(), 1)
            elif require:
                assert_true(link.staging_slots() > 1)
    var fresh = link.fresh()
    assert_equal(fresh.staging_slots(), 0)
    print("Staging slots", link.staging_slots(), "overlap requested", overlap)


def staging(ctx: DeviceContext[]) raises:
    with assert_raises(contains="length"):
        _ = HostWindow[.float32](ctx, 0)
    with assert_raises(contains="length"):
        _ = HostWindow[.uint64](ctx, Int.max)
    with assert_raises(contains="length"):
        _ = HostWindow[.uint8](ctx, -1)
    for invalid in [0, -1, Int.max // 8 + 1]:
        with assert_raises(contains="length"):
            _ = HostWindow[.uint64](_unregistered=ctx, count=invalid)
    var other = DeviceContext()
    var gpu = ctx.enqueue_create_buffer[.uint32](64)
    with assert_raises(contains="different stream"):
        var window = HostWindow[.uint32](ctx, 64)
        _ = window^.download(other, gpu).wait()
    with assert_raises(contains="different stream"):
        var window = HostWindow[.uint32](ctx, 64)
        _ = window^.upload(other, gpu).wait()
    with assert_raises(contains="count"):
        var window = HostWindow[.uint32](ctx, 32)
        _ = HostCopy(ctx, window^, gpu, 64, upload=False).wait()
    for count in [1, 257, 1024, 1025, 8191]:
        var window = HostWindow[.uint32](ctx, count)
        var gpu = ctx.enqueue_create_buffer[.uint32](count)
        assert_equal(len(window), count)
        var registered = window.registered()
        var data = window.span()
        for i in range(count):
            data[i] = UInt32(i + 73)
        try:
            ctx.enqueue_copy(gpu, data)
            ctx.synchronize()
            for i in range(count):
                data[i] = 0
            ctx.enqueue_copy(data, gpu)
        finally:
            ctx.synchronize()
        for i in range(count):
            assert_equal(data[i], UInt32(i + 73))
        var moved = window^
        assert_equal(moved.registered(), registered)
        assert_equal(moved.span()[count - 1], UInt32(count + 72))
        owned_copies(ctx, moved^, count)
        # Force the MAX host buffer that a declined registration falls back to.
        var fallback = HostWindow[.uint32](_unregistered=ctx, count=count)
        assert_true(not fallback.registered())
        owned_copies(ctx, fallback^, count)
    failed_wait(ctx, HostWindow[.uint32](ctx, _LARGE))
    failed_wait(ctx, HostWindow[.uint32](_unregistered=ctx, count=_LARGE))


def check_download(host: HostWindow[.uint32], count: Int) raises:
    var data = host.span()
    assert_equal(len(data), count)
    for i in range(count):
        assert_equal(data[i], UInt32(i ^ 0x5A5A))


def owned_copies(
    ctx: DeviceContext[], var host: HostWindow[.uint32], count: Int
) raises:
    var gpu = ctx.enqueue_create_buffer[.uint32](count)
    assert_equal(len(host.span()), count)
    for i in range(count):
        host.span()[i] = UInt32(i ^ 0x5A5A)
    host = host^.upload(ctx, gpu).wait()
    for i in range(count):
        host.span()[i] = 7
    # A prefix leaves the rest of the destination alone, in both directions.
    var part = count // 2
    host = host^.download(ctx, gpu, count=part).wait()
    for i in range(count):
        assert_equal(host.span()[i], UInt32(i ^ 0x5A5A) if i < part else 7)
    host = host^.upload(ctx, gpu, count=0).wait()
    host = host^.download(ctx, gpu).wait()
    check_download(host, count)
    for bad in [-1, count + 1, Int.max]:
        with assert_raises(contains="count"):
            var window = HostWindow[.uint32](ctx, count)
            _ = window^.upload(ctx, gpu, count=bad).wait()
    var longer = ctx.enqueue_create_buffer[.uint32](count + 1)
    with assert_raises(contains="lengths differ"):
        var window = HostWindow[.uint32](ctx, count)
        _ = window^.upload(ctx, longer).wait()
    with assert_raises(contains="lengths differ"):
        var window = HostWindow[.uint32](ctx, count)
        _ = window^.download(ctx, longer).wait()
    with assert_raises(contains="count"):
        _ = host^.download(ctx, longer, count=count + 1).wait()


comptime _LARGE = 16 << 20


def _broken(ctx: DeviceContext[]) raises:
    raise Error("Injected fence failure")


def failed_wait(ctx: DeviceContext[], var host: HostWindow[.uint32]) raises:
    """A failed wait must drain the stream before it releases the window."""
    var gpu = ctx.enqueue_create_buffer[.uint32](_LARGE)
    gpu.enqueue_fill(41)
    var witness = HostWindow[.uint32](ctx, _LARGE)
    witness.span()[_LARGE - 1] = 0
    ctx.synchronize()
    var copy = host^.download(ctx, gpu)
    # Queued behind the owned copy. It is only complete after a full drain.
    # A raising call may not skip wait, so its error is handled here.
    var queued = True
    try:
        ctx.enqueue_copy(witness.span(), gpu)
    except:
        queued = False
    with assert_raises(contains="Injected"):
        _ = copy^._wait[_broken]()
    assert_true(queued)
    var last = witness.span()[_LARGE - 1]
    ctx.synchronize()
    assert_equal(last, 41)


def main() raises:
    check_join()
    var args = argv()
    var ordinal = Int(args[1]) if len(args) > 1 else 0
    var method = (
        LinkMethod.parse(args[2]) if len(args) > 2 else LinkMethod.staged
    )
    var a = DeviceContext(0)
    var b = DeviceContext(ordinal)
    staging(a)
    with assert_raises(contains="distinct"):
        _ = DeviceLink[.uint8](a, a, method=.staged)
    with assert_raises(contains="window"):
        _ = DeviceLink[.uint32](a, b, method=method, window_bytes=3)
    for name in ["auto", "peer", "staged"]:
        assert_equal(String(LinkMethod.parse(name)), name)
    with assert_raises(contains="Choose"):
        _ = LinkMethod.parse("unknown")
    if ordinal == 0:
        external_aliases(a, b)
        with assert_raises(contains="Same-device"):
            _ = DeviceLink[.uint8](a, b, method=.peer)
    exercise[.uint8](a, b, method)
    exercise[.float32](a, b, method)
    exercise[.uint64](a, b, method)
    patterned(a, b, method)
    var require = len(args) > 3 and args[3] == "--require-overlap"
    if require:
        assert_true(method == .staged)
    large(a, b, method, True, require)
    if method == .staged:
        large(a, b, method, False, False)
    print("Transfer tests passed", ordinal, method)
