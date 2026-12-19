"""Completed, typed transfers between a pair of exclusive MAX streams."""

from max.gpu.host import DeviceContext, DeviceBuffer
from .host import HostWindow
from std.sys import size_of


def _peer(
    a: DeviceContext[], b: DeviceContext[], method: StringSpan
) raises -> Bool:
    if a == b:
        raise Error("Expected distinct device contexts")
    if method == "staged":
        return False
    if method != "auto" and method != "peer":
        raise Error("Choose auto, peer or staged for device transfers")
    if a.device().id == b.device().id:
        raise Error("Same-device checks require explicit staged mode")
    try:
        if a.device().can_access_peer(
            b.device()
        ) and b.device().can_access_peer(a.device()):
            return True
    except e:
        if method == "peer":
            raise e^
    if method == "peer":
        raise Error("Bidirectional peer access unavailable")
    return False


def _owns[
    dt: DType
](ctx: DeviceContext[], buf: DeviceBuffer[dt]) raises -> Bool:
    # DeviceBuffer erases the static target. Compare the underlying stream
    # identity rather than only the ordinal shared by unrelated contexts.
    return buf.context_unknown() == ctx.copy().into_unknown_target()


def _overlap[dt: DType](a: DeviceBuffer[dt], b: DeviceBuffer[dt]) -> Bool:
    if not len(a) or not len(b):
        return False
    # Compare addresses on one device without forming an out-of-range end.
    var x = UInt(Int(a.unsafe_ptr()))
    var y = UInt(Int(b.unsafe_ptr()))
    comptime width = UInt(size_of[Scalar[dt]]())
    if x <= y:
        return (y - x) // width < UInt(len(a))
    return (x - y) // width < UInt(len(b))


def _join[
    F: def(Int) raises -> None
](fence: F, count: Int, var failure: Optional[Error] = None) raises:
    """Drain every stream, preserving the first enqueue or completion error."""
    for i in range(count):
        try:
            fence(i)
        except e:
            if not failure:
                failure = e^
    if failure:
        raise failure.take()


def _wait(
    a: DeviceContext[], b: DeviceContext[], var failure: Optional[Error] = None
) raises:
    def complete(i: Int) raises {imm}:
        if i:
            b.synchronize()
        else:
            a.synchronize()

    _join(complete, 2, failure^)


struct DeviceLink[dtype: DType](Movable):
    """Reuse bounded pinned storage for transfers on two borrowed streams.

    A and B are distinct contexts. All source and destination allocations
    must belong to their designated context and be disjoint during each
    transfer. The caller must exclusively control both streams throughout
    each call. Transfers return after both contexts complete. An enqueue
    failure can leave destination contents incomplete.
    """

    var _a: DeviceContext[]
    var _b: DeviceContext[]
    var _peer: Bool
    var _same_device: Bool
    var _width: Int
    var _from_a: Optional[HostWindow[Self.dtype]]
    var _from_b: Optional[HostWindow[Self.dtype]]

    def __init__(
        out self,
        a: DeviceContext[],
        b: DeviceContext[],
        *,
        method: StringSpan = "auto",
        window_bytes: Int = 16 << 20,
    ) raises:
        """Choose a transport once. The window bounds pinned bytes per direction.
        """
        comptime item = size_of[Scalar[Self.dtype]]()
        comptime assert item > 0
        if window_bytes < item:
            raise Error("The staging window must hold at least one element")
        self._width = window_bytes // item
        self._peer = _peer(a, b, method)
        self._same_device = not self._peer and a.device().id == b.device().id
        self._a = a.copy()
        self._b = b.copy()
        self._from_a = None
        self._from_b = None

    def __init__(out self, other: Self):
        """Start a fresh workspace on the same pair of streams.

        This shares contexts only. All calls using those streams still need
        external serialization.
        """
        self._width = other._width
        self._peer = other._peer
        self._same_device = other._same_device
        self._a = other._a.copy()
        self._b = other._b.copy()
        self._from_a = None
        self._from_b = None

    def uses_peer(self) -> Bool:
        """True for MAX device copies. Hardware counters establish the physical route.
        """
        return self._peer

    def staged_bytes(self) -> Int:
        """Total retained pinned capacity in bytes, excluding driver overhead.
        """
        var n = len(self._from_a.value()) if self._from_a else 0
        if self._from_b:
            n += len(self._from_b.value())
        return n * size_of[Scalar[Self.dtype]]()

    def send(
        mut self, src: DeviceBuffer[Self.dtype], dst: DeviceBuffer[Self.dtype]
    ) raises:
        """Copy the entire source into an equal-length destination on the other stream.
        """
        if len(src) != len(dst):
            raise Error("Transfer buffers must have identical lengths")
        # Empty reverse slices share the backing handles. They contribute
        # no bytes, staging allocation or memory dependency of their own.
        if _owns(self._a, src):
            self.exchange(
                src,
                dst.create_sub_buffer[Self.dtype](0, 0),
                src.create_sub_buffer[Self.dtype](0, 0),
                dst,
            )
        else:
            self.exchange(
                dst.create_sub_buffer[Self.dtype](0, 0),
                src,
                dst,
                src.create_sub_buffer[Self.dtype](0, 0),
            )

    @staticmethod
    def _reserve(
        stream: DeviceContext[],
        mut pool: Optional[HostWindow[Self.dtype]],
        n: Int,
    ) raises:
        if n and (not pool or len(pool.value()) < n):
            # Both streams have completed. Release the old registration
            # before growing so two windows are never live on one side.
            pool = None
            pool = HostWindow[Self.dtype](stream, n)

    @staticmethod
    def _down(
        ctx: DeviceContext[],
        src: DeviceBuffer[Self.dtype],
        mut stage: HostWindow[Self.dtype],
        base: Int,
        n: Int,
    ) raises:
        ctx.enqueue_copy(
            stage.span().unsafe_ptr(),
            src.create_sub_buffer[Self.dtype](base, n),
        )

    @staticmethod
    def _up(
        ctx: DeviceContext[],
        dst: DeviceBuffer[Self.dtype],
        stage: HostWindow[Self.dtype],
        base: Int,
        n: Int,
    ) raises:
        ctx.enqueue_copy(
            dst.create_sub_buffer[Self.dtype](base, n),
            stage.span().unsafe_ptr(),
        )

    def exchange(
        mut self,
        send_a: DeviceBuffer[Self.dtype],
        send_b: DeviceBuffer[Self.dtype],
        receive_a: DeviceBuffer[Self.dtype],
        receive_b: DeviceBuffer[Self.dtype],
    ) raises:
        """Send A to B and B to A. The two directions may have different lengths.
        """
        if (
            not _owns(self._a, send_a)
            or not _owns(self._a, receive_a)
            or not _owns(self._b, send_b)
            or not _owns(self._b, receive_b)
        ):
            raise Error("A transfer buffer belongs to a different stream")
        if len(send_a) != len(receive_b) or len(send_b) != len(receive_a):
            raise Error(
                "Each direction needs equal source and destination lengths"
            )
        # On one physical device, non-owning buffers can expose the
        # same allocation through both streams. Only sources may overlap.
        if (
            _overlap(send_a, receive_a)
            or _overlap(send_b, receive_b)
            or (
                self._same_device
                and (
                    _overlap(send_a, receive_b)
                    or _overlap(send_b, receive_a)
                    or _overlap(receive_a, receive_b)
                )
            )
        ):
            raise Error("Sending and receiving ranges must be disjoint")
        _wait(self._a, self._b)
        var failure: Optional[Error] = None
        if self._peer:
            # DMA only. Neither device executes a kernel on a remote pointer.
            try:
                if len(send_a):
                    self._b.enqueue_copy_no_cross_stream_sync(receive_b, send_a)
                if len(send_b):
                    self._a.enqueue_copy_no_cross_stream_sync(receive_a, send_b)
            except e:
                failure = e^
            _wait(self._a, self._b, failure^)
            return
        Self._reserve(self._a, self._from_a, min(len(send_a), self._width))
        Self._reserve(self._b, self._from_b, min(len(send_b), self._width))
        try:
            for i in range(0, max(len(send_a), len(send_b)), self._width):
                var na = min(len(send_a) - i, self._width)
                var nb = min(len(send_b) - i, self._width)
                if na > 0:
                    Self._down(self._a, send_a, self._from_a.value(), i, na)
                if nb > 0:
                    Self._down(self._b, send_b, self._from_b.value(), i, nb)
                _wait(self._a, self._b)
                if na > 0:
                    Self._up(self._b, receive_b, self._from_a.value(), i, na)
                if nb > 0:
                    Self._up(self._a, receive_a, self._from_b.value(), i, nb)
                # Wait before the next refill. The final join below also
                # covers exceptions between launches.
                if max(len(send_a), len(send_b)) - i > self._width:
                    _wait(self._a, self._b)
        except e:
            failure = e^
        _wait(self._a, self._b, failure^)
