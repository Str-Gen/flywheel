"""Device delivery for one or more consumers of the same BatchReader."""

from std.os import abort
from max.gpu.host import DeviceContext, DeviceEvent

from ._binding import Binding, Bytes
from .batch import BatchReader, Sample, SampleInfo, _Slot
from .method import TransferKind


comptime _Body = def(DeviceContext[], List[SampleInfo], Bytes) raises -> None


struct _Stage(Movable):
    var host: _Slot
    var binding: Binding
    var device: Optional[Bytes]
    var ready: DeviceEvent
    var consumed: Optional[DeviceEvent]
    var busy: Bool

    def __init__(
        out self,
        ctx: DeviceContext[],
        up: DeviceContext[],
        width: Int,
        share: Bool,
    ) raises:
        self.host = _Slot(width)
        self.binding = Binding(up, self.host.storage[].bytes(), share=share)
        self.ready = up.create_event()
        self.consumed = None
        self.busy = False
        if case .shared(_) = self.binding.pages:
            self.device = None
        else:
            if ctx != up:
                self.consumed = ctx.create_event()
            self.device = up.enqueue_create_buffer[.uint8](width)

    def transfer_kind(self) -> TransferKind:
        if not self.device:
            return .shared
        return .pinned if self.binding.registered() else .pageable

    def _upload(
        self,
        ctx: DeviceContext[],
        up: DeviceContext[],
        dst: Bytes,
        body: Some[_Body],
    ) raises:
        if len(dst):
            # SAFETY: this is the completed prefix of a live slot. Its next
            # writer waits for ready, even if the device consumer is slow.
            up.enqueue_copy(dst, self.host.storage[].bytes().unsafe_ptr())
        up.stream().record_event(self.ready)
        if self.consumed:
            ctx.stream().enqueue_wait_for(self.ready)
        body(ctx, self.host.samples, dst)
        if case .some(ref done) = self.consumed:
            ctx.stream().record_event(done)

    def deliver(
        mut self, ctx: DeviceContext[], up: DeviceContext[], body: Some[_Body]
    ) raises:
        var n = self.host.used
        if case .some(ref device) = self.device:
            if n == len(device):
                self._upload(ctx, up, device, body)
            else:
                self._upload(
                    ctx, up, device.create_sub_buffer[.uint8](0, n), body
                )
        else:
            guard case .shared(ref pages) = self.binding.pages else:
                raise Error("Missing shared registration")
            if n == len(pages):
                body(ctx, self.host.samples, pages)
            else:
                body(
                    ctx,
                    self.host.samples,
                    pages.create_sub_buffer[.uint8](0, n),
                )
            # Shared storage must outlive the last consumer kernel too.
            ctx.stream().record_event(self.ready)
        self.busy = True

    def __deinit__(deinit self):
        _ = self.binding^
        _ = self.host^


struct BatchFeed(Movable):
    """Reusable upload slots on one exclusive stream.

    Use a feed per device and pass the same reader to each in turn.
    The callback may enqueue work only on its supplied context. Treat
    the device buffer as read-only and never retain it after returning.
    """

    var _ctx: DeviceContext[]
    var _up: DeviceContext[]
    var _slots: List[_Stage]
    var _next: Int
    var _pending: Bool
    var _prepared: Bool
    var _failed: Bool

    def __init__(
        out self,
        ctx: DeviceContext[],
        reader: BatchReader,
        *,
        slots: Int = 2,
        share: Bool = False,
        overlap: Bool = True,
    ) raises:
        """Reserve slots of reader.max_bytes() each on host and device."""
        if not 1 <= slots <= 16:
            raise Error("slots must be in 1..16")
        self._ctx = ctx.copy()
        self._up = ctx.copy()
        if (
            overlap
            and slots > 1
            and not share
            and not ctx.device().is_host_unified()
        ):
            try:
                self._up = DeviceContext(Int(ctx.device().id), api=ctx.api())
            except:
                # A single stream also orders the copy before the consumer.
                pass
        self._slots = List[_Stage](capacity=slots)
        self._next = 0
        self._pending = False
        self._prepared = False
        self._failed = False
        for _ in range(slots):
            self._slots.append(_Stage(ctx, self._up, reader.max_bytes(), share))

    def overlaps(self) -> Bool:
        """Whether uploads use an independent stream."""
        return self._up != self._ctx

    def transfer_kind(self, slot: Int = 0) raises -> TransferKind:
        """Inspect the transfer policy of this slot."""
        if slot < 0 or slot >= len(self._slots):
            raise Error("Invalid transfer slot")
        return self._slots[slot].transfer_kind()

    def synchronize(mut self) raises:
        """Drain device work. Preserve any prepared host batch."""
        if self._pending:
            self._failed = True
            self._ctx.synchronize()
            if self._up != self._ctx:
                self._up.synchronize()
            self._failed = False
            self._pending = False
            for i in range(len(self._slots)):
                self._slots[i].busy = False

    def send(
        mut self,
        mut reader: BatchReader,
        requests: ImmSpan[Sample, _],
        body: Some[_Body],
    ) raises:
        """Enqueue one batch. Drain on error, explicit synchronize or drop."""
        self.prepare(reader, requests)
        self.consume(body)

    def prepare(
        mut self, mut reader: BatchReader, requests: ImmSpan[Sample, _]
    ) raises:
        """Fill one host slot for a later consume or cancel."""
        _ = self._prepare(reader, requests, requests[:0], hinted=False)

    def _prepare(
        mut self,
        mut reader: BatchReader,
        requests: ImmSpan[Sample, _],
        following: ImmSpan[Sample, _],
        *,
        hinted: Bool,
    ) raises -> Bool:
        """Prepare this group and report whether we hinted the next one."""
        if self._failed:
            self.synchronize()
        try:
            if self._prepared:
                raise Error(
                    "Call consume or cancel before preparing another batch"
                )
            reader._idle()
            ref stage = self._slots[self._next]
            # A different reader may have lost its completion queue. In
            # that case its outstanding loans still own this slot, even
            # after this feed has drained both GPU streams.
            if stage.host.storage.count() != 1:
                raise Error("Outstanding read on this slot. Reopen the feed")
            if reader.max_bytes() > stage.host.storage[].length:
                raise Error("Reader max_bytes exceeds the feed capacity")
            reader._io.plan(requests)
            # Start fetching the current files first. The page cache can
            # work on both groups even while the GPU owns this slot.
            var advised = hinted or reader._io.hint_files(requests)
            var ahead = advised and reader._io.hint_files(
                following, after=len(requests)
            )
            if stage.busy:
                stage.ready.synchronize()
                # Refill the host immediately. Order only the next device
                # write after the last callback on the consumer stream.
                if case .some(ref done) = stage.consumed:
                    self._up.stream().enqueue_wait_for(done)
                stage.busy = False
            reader._io.start(stage.host, requests, hinted=advised)
            reader._io.finish(stage.host)
            self._prepared = True
            return ahead
        except e:
            self._drain_on_error()
            raise e^

    def consume(mut self, body: Some[_Body]) raises:
        """Enqueue the prepared upload and scope its use to body."""
        if self._failed:
            self.synchronize()
        try:
            if not self._prepared:
                raise Error("Call prepare before consume")
            self._prepared = False
            self._pending = True
            self._slots[self._next].deliver(self._ctx, self._up, body)
            self._next = (self._next + 1) % len(self._slots)
        except e:
            self._drain_on_error()
            raise e^

    def cancel(mut self) raises:
        """Discard the prepared batch and drain earlier uploads and uses."""
        self._prepared = False
        self.synchronize()

    def _drain_on_error(mut self):
        try:
            self.synchronize()
        except:
            # Preserve the original error. Retry the drain before reuse.
            pass

    def for_each(
        mut self,
        mut reader: BatchReader,
        requests: ImmSpan[Sample, _],
        batch_size: Int,
        body: Some[_Body],
    ) raises:
        """Deliver groups of batch_size samples and drain, including a tail."""
        if batch_size <= 0 or batch_size > reader._io.limit:
            self.synchronize()
            raise Error("batch_size must be positive and within max_samples")
        var hinted = False
        for i in range(0, len(requests), batch_size):
            var end = i + min(len(requests) - i, batch_size)
            var limit = end + min(len(requests) - end, batch_size)
            hinted = self._prepare(
                reader, requests[i:end], requests[end:limit], hinted=hinted
            )
            self.consume(body)
        self.synchronize()

    def __deinit__(deinit self):
        if self._pending:
            try:
                self.synchronize()
            except:
                abort("Cannot release batch slots with device work outstanding")
        _ = self._slots^
        _ = self._ctx^
