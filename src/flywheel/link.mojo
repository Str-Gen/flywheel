"""Completed, typed transfers between a pair of exclusive MAX streams."""

from max.gpu.host import DeviceBuffer, DeviceContext, DeviceEvent
from std.sys import size_of

from ._binding import join_pair, join_streams, owns
from .host import HostWindow
from .method import LinkMethod


def _peer(
    a: DeviceContext[], b: DeviceContext[], method: LinkMethod
) raises -> Bool:
    if a == b:
        raise Error("Expected distinct device contexts")
    if method == .staged:
        return False
    if a.device().id == b.device().id:
        raise Error("Same-device checks require explicit staged mode")
    try:
        if a.device().can_access_peer(
            b.device()
        ) and b.device().can_access_peer(a.device()):
            return True
    except e:
        if method == .peer:
            raise e^
    if method == .peer:
        raise Error("Bidirectional peer access unavailable")
    return False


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


comptime _SLOTS = 3
comptime _CHUNK_BYTES = 2 << 20
comptime _MIN_BYTES = 2 << 20


struct _Slot(Movable):
    # The host waits on just the slot it needs. Each event is recorded
    # and completed on its own stream. No peer access is required.
    var ready: DeviceEvent
    var sent: DeviceEvent

    def __init__(out self, down: DeviceContext[], up: DeviceContext[]) raises:
        self.ready = down.create_event()
        self.sent = up.create_event()


struct _Channel(Movable):
    """One direction with an upload stream independent of the return leg."""

    var up: DeviceContext[]
    var slots: List[_Slot]

    def __init__(out self, src: DeviceContext[], dst: DeviceContext[]) raises:
        self.up = DeviceContext(Int(dst.device().id), api=dst.api())
        self.slots = [_Slot(src, self.up) for _ in range(_SLOTS)]

    def download[
        dt: DType
    ](
        self,
        ctx: DeviceContext[],
        src: DeviceBuffer[dt],
        mut stage: HostWindow[dt],
        step: Int,
        chunk: Int,
    ) raises:
        var base = step * chunk
        if base >= len(src):
            return
        var slot = step % _SLOTS
        if step >= _SLOTS:
            self.slots[slot].sent.synchronize()
        # The previous upload has finished with this slot.
        var n = min(chunk, len(src) - base)
        var start = slot * chunk
        ctx.enqueue_copy(
            stage.span()[start : start + n],
            src.create_sub_buffer[dt](base, n),
        )
        ctx.stream().record_event(self.slots[slot].ready)

    def upload[
        dt: DType
    ](
        self,
        dst: DeviceBuffer[dt],
        stage: HostWindow[dt],
        step: Int,
        chunk: Int,
    ) raises:
        var base = step * chunk
        if base >= len(dst):
            return
        var slot = step % _SLOTS
        self.slots[slot].ready.synchronize()
        # Keep the downloaded range intact until sent.
        var n = min(chunk, len(dst) - base)
        var start = slot * chunk
        self.up.enqueue_copy(
            dst.create_sub_buffer[dt](base, n),
            stage.span()[start : start + n],
        )
        self.up.stream().record_event(self.slots[slot].sent)


struct _Pipeline(Movable):
    var ab: _Channel
    var ba: _Channel

    def __init__(out self, a: DeviceContext[], b: DeviceContext[]) raises:
        self.ab = _Channel(a, b)
        self.ba = _Channel(b, a)

    def join(
        self,
        a: DeviceContext[],
        b: DeviceContext[],
        var failure: Optional[Error] = None,
    ) raises:
        def complete(i: Int) raises {imm}:
            match i:
                case 0:
                    a.synchronize()
                case 1:
                    b.synchronize()
                case 2:
                    self.ab.up.synchronize()
                case _:
                    self.ba.up.synchronize()

        join_streams(complete, 4, failure^)


struct DeviceLink[dtype: DType](Movable):
    """Completed transfers between two exclusive MAX streams.

    The link retains both contexts and reuses bounded host storage when
    staging. Successful calls complete both streams before returning.

    Parameters:
        dtype: The common element type of the transfer buffers.

    Preconditions:
        Use distinct contexts and serialize access to both streams for
        the duration of a call. Each destination must be disjoint from
        every other participating range.
    """

    var _a: DeviceContext[]
    var _b: DeviceContext[]
    var _peer: Bool
    var _same_device: Bool
    var _allow_overlap: Bool
    var _pipeline: Optional[_Pipeline]
    var _width: Int
    var _from_a: Optional[HostWindow[Self.dtype]]
    var _from_b: Optional[HostWindow[Self.dtype]]

    def __init__(
        out self,
        a: DeviceContext[],
        b: DeviceContext[],
        *,
        method: LinkMethod = .auto,
        window_bytes: Int = 16 << 20,
        overlap: Bool = True,
    ) raises:
        """Selects a transport for the lifetime of the link.

        Args:
            a: The first device context.
            b: The second device context. Two streams on the same device
                require explicit `.staged` mode.
            method: Transport policy. Defaults to `.auto`, which can use
                staging when peer access is unavailable.
            window_bytes: Maximum host payload per direction. Defaults
                to 16 MiB. Any partial element is excluded.
            overlap: Whether to try an extra upload stream per device for
                large staged transfers. Defaults to `True`.

        Raises:
            Error: If the contexts are incompatible, the window cannot
                hold one element or required peer access is unavailable.
        """
        comptime item = size_of[Scalar[Self.dtype]]()
        comptime assert item > 0
        if window_bytes < item:
            raise Error("The staging window must hold at least one element")
        self._width = window_bytes // item
        self._allow_overlap = overlap
        self._pipeline = None
        self._peer = _peer(a, b, method)
        self._same_device = not self._peer and a.device().id == b.device().id
        self._a = a.copy()
        self._b = b.copy()
        self._from_a = None
        self._from_b = None

    @doc_hidden
    def __init__(out self, *, _like: Self):
        """Reuses a link's contexts and policy with empty staging pools.

        Args:
            _like: The original link. Use `fresh` to request a new link.
        """
        self._width = _like._width
        self._allow_overlap = _like._allow_overlap
        self._pipeline = None
        self._peer = _like._peer
        self._same_device = _like._same_device
        self._a = _like._a.copy()
        self._b = _like._b.copy()
        self._from_a = None
        self._from_b = None

    def fresh(self) -> Self:
        """Creates an independent staging pool on the same streams.

        Returns:
            A link with the same contexts and transport and no staged
            bytes. Calls through either link still need serialization.
        """
        return Self(_like=self)

    def uses_peer(self) -> Bool:
        """Reports the transport selected by the link.

        Returns:
            `True` for MAX device copies. Establishing the physical route
            requires hardware counters.
        """
        return self._peer

    def staged_bytes(self) -> Int:
        """Counts retained host capacity in both directions.

        Returns:
            The total payload bytes, excluding driver overhead and
            allocation padding.
        """
        var n = 0
        if case .some(ref pool) = self._from_a:
            n += len(pool)
        if case .some(ref pool) = self._from_b:
            n += len(pool)
        return n * size_of[Scalar[Self.dtype]]()

    def staging_slots(self) -> Int:
        """Reports the number of staging slots per active direction.

        Returns:
            Zero before staging, one for synchronous staging or three
            when rotating slots are available. Small transfers still
            use the full window synchronously.
        """
        if not self.staged_bytes():
            return 0
        return _SLOTS if self._pipeline else 1

    def send(
        mut self, src: DeviceBuffer[Self.dtype], dst: DeviceBuffer[Self.dtype]
    ) raises:
        """Copies one buffer to the other stream and waits for completion.

        Args:
            src: The source buffer on either stream.
            dst: An equal-length destination on the opposite stream.

        Raises:
            Error: If a buffer is invalid or a transfer or wait fails.
                A failed transfer can leave the destination incomplete.
        """
        if len(src) != len(dst):
            raise Error("Transfer buffers must have identical lengths")
        # Empty reverse slices share the backing handles. They contribute
        # no bytes, staging allocation or memory dependency of their own.
        if owns(self._a, src):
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
            stage.span()[:n],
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
            stage.span()[:n],
        )

    def exchange(
        mut self,
        send_a: DeviceBuffer[Self.dtype],
        send_b: DeviceBuffer[Self.dtype],
        receive_a: DeviceBuffer[Self.dtype],
        receive_b: DeviceBuffer[Self.dtype],
    ) raises:
        """Exchanges buffers and waits for both directions to complete.

        The two directions may have different lengths. Either may be
        empty. All buffers must belong to their indicated streams.

        Args:
            send_a: Source on the first stream.
            send_b: Source on the second stream.
            receive_a: Destination on the first stream matching `send_b`.
            receive_b: Destination on the second stream matching `send_a`.

        Raises:
            Error: If buffer validation, staging, transfer or a wait
                fails. Either destination can be incomplete after a
                failed transfer.

        Safety:
            Do not access any destination concurrently. A terminal wait
            failure after submission aborts the process to prevent reuse
            of memory still in flight.
        """
        if (
            not owns(self._a, send_a)
            or not owns(self._a, receive_a)
            or not owns(self._b, send_b)
            or not owns(self._b, receive_b)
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
        # Only the caller's streams can have new work at entry. No link
        # transfer has borrowed the buffers yet.
        join_pair(self._a, self._b, borrowed=False)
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
            join_pair(self._a, self._b, failure^)
            return
        Self._reserve(self._a, self._from_a, min(len(send_a), self._width))
        Self._reserve(self._b, self._from_b, min(len(send_b), self._width))
        var stop = max(len(send_a), len(send_b))
        comptime item = size_of[Scalar[Self.dtype]]()
        if self._allow_overlap and min(stop, self._width) >= _MIN_BYTES // item:
            if not self._pipeline:
                try:
                    self._pipeline = _Pipeline(self._a, self._b)
                except:
                    # Optional resources may be unavailable. No data has
                    # been submitted, so the two-stream path is still safe.
                    self._allow_overlap = False
            if case .some(ref pair) = self._pipeline:
                # Scheduling an additional chunk adds two event waits.
                # Use fewer chunks for short messages, still allowing all
                # three slots to fit within the registered window.
                comptime half = (_CHUNK_BYTES // item) // 2
                var target = min(
                    2 * _SLOTS, max(_SLOTS, 1 + (stop - 1) // half)
                )
                var chunk = min(
                    self._width // _SLOTS,
                    _CHUNK_BYTES // item,
                    1 + (stop - 1) // target,
                )
                var steps = 1 + (stop - 1) // chunk
                try:
                    # Download the next block before waiting for the
                    # preceding one. Drain that last upload after the loop.
                    for step in range(steps + 1):
                        if step < steps:
                            if len(send_a):
                                pair.ab.download(
                                    self._a,
                                    send_a,
                                    self._from_a.value(),
                                    step,
                                    chunk,
                                )
                            if len(send_b):
                                pair.ba.download(
                                    self._b,
                                    send_b,
                                    self._from_b.value(),
                                    step,
                                    chunk,
                                )
                        if step:
                            if len(send_a):
                                pair.ab.upload(
                                    receive_b,
                                    self._from_a.value(),
                                    step - 1,
                                    chunk,
                                )
                            if len(send_b):
                                pair.ba.upload(
                                    receive_a,
                                    self._from_b.value(),
                                    step - 1,
                                    chunk,
                                )
                except e:
                    failure = e^
                pair.join(self._a, self._b, failure^)
                return
        try:
            for i in range(0, stop, self._width):
                var na = min(len(send_a) - i, self._width)
                var nb = min(len(send_b) - i, self._width)
                if na > 0:
                    Self._down(self._a, send_a, self._from_a.value(), i, na)
                if nb > 0:
                    Self._down(self._b, send_b, self._from_b.value(), i, nb)
                join_pair(self._a, self._b)
                if na > 0:
                    Self._up(self._b, receive_b, self._from_a.value(), i, na)
                if nb > 0:
                    Self._up(self._a, receive_a, self._from_b.value(), i, nb)
                # Wait before the next refill. The final join below also
                # covers exceptions between launches.
                if stop - i > self._width:
                    join_pair(self._a, self._b)
        except e:
            failure = e^
        join_pair(self._a, self._b, failure^)
