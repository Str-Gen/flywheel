"""Device delivery for one or more consumers of the same BatchReader."""

from std.os import abort
from max.gpu.host import DeviceBuffer, DeviceContext, DeviceEvent

from ._binding import Binding, Bytes, Upload, join_pair
from .batch import BatchReader, _Slot
from .method import TransferKind
from .sample import Sample, SampleInfo


struct DeviceBatch[origin: ImmOrigin](Copyable, Sized):
    """Packed device bytes and their boundaries in request order.

    This is the device counterpart of `Batch`. The compiler ends the
    borrow of `samples` when the callback returns. It cannot do so for
    the device buffer.

    Parameters:
        origin: The lifetime of the sample boundaries.

    Safety:
        Queue every use of `bytes` and its slices on the callback's
        context before returning. Never write to or retain them.
    """

    var bytes: DeviceBuffer[.uint8]
    """The packed payload, with no gaps between consecutive samples."""
    var samples: ImmSpan[SampleInfo, Self.origin]
    """One entry per request, including duplicates and empty ranges."""

    def __init__(
        out self,
        bytes: DeviceBuffer[.uint8],
        samples: ImmSpan[SampleInfo, Self.origin],
    ):
        """Describes a packed device buffer.

        Args:
            bytes: The payload of every sample in order.
            samples: Boundaries that lie within `bytes`.
        """
        self.bytes = bytes
        self.samples = samples

    def __len__(self) -> Int:
        """Counts logical samples.

        Returns:
            The number of requests in this batch.
        """
        return len(self.samples)

    def __getitem__(self, i: Int) raises -> DeviceBuffer[.uint8]:
        """Slices one sample out of the packed buffer without a copy.

        Args:
            i: The zero-based position in request order.

        Returns:
            A possibly empty view on the same device stream.

        Raises:
            Error: If the runtime cannot create the view.

        Preconditions:
            The index satisfies `0 <= i < len(self)`.
        """
        var part = self.samples[i]
        return self.bytes.create_sub_buffer[.uint8](part.start, part.count)


comptime _Body = def[o: ImmOrigin](
    DeviceContext[], DeviceBatch[o]
) raises -> None


struct _Stage(Movable):
    var host: _Slot
    var binding: Binding
    var device: Optional[Upload]
    var ready: DeviceEvent
    var busy: Bool

    def __init__(
        out self,
        ctx: DeviceContext[],
        up: DeviceContext[],
        width: Int,
        share: Bool,
    ) raises:
        self.host = _Slot(width)
        self.host.storage[].prefer_large_pages()
        self.binding = Binding(up, self.host.storage[].bytes(), share=share)
        self.ready = up.create_event()
        self.busy = False
        if case .shared(_) = self.binding.pages:
            self.device = None
        else:
            self.device = Upload(ctx, width, overlap=ctx != up)

    def transfer_kind(self) -> TransferKind:
        if not self.device:
            return .shared
        return .pinned if self.binding.registered() else .pageable

    def deliver(
        mut self, ctx: DeviceContext[], up: DeviceContext[], body: Some[_Body]
    ) raises:
        var n = self.host.used
        var samples = Span(self.host.samples).as_imm()
        if case .some(ref upload) = self.device:

            def consume(dst: Bytes) raises {imm}:
                body(ctx, DeviceBatch(dst, samples))

            upload.send(
                ctx, up, self.host.storage[].bytes()[:n], self.ready, consume
            )
        else:
            guard case .shared(ref pages) = self.binding.pages else:
                raise Error("Missing shared registration")
            if n == len(pages):
                body(ctx, DeviceBatch(pages, samples))
            else:
                var part = pages.create_sub_buffer[.uint8](0, n)
                body(ctx, DeviceBatch(part, samples))
            # Shared storage must outlive the last consumer kernel too.
            ctx.stream().record_event(self.ready)
        self.busy = True

    def __deinit__(deinit self):
        _ = self.binding^
        _ = self.host^


struct BatchFeed(Movable):
    """Reusable upload slots on one exclusive stream.

    Pass one reader to several feeds in turn. Each feed owns its host
    and device slots. The reader retains the queue and file cache.

    Safety:
        Enqueue all uses of the read-only device buffer on the supplied
        context before the callback returns. Never retain the handle or
        use it on another stream. MAX cannot enforce this borrow.
        Keep other memory used by queued work alive through the drain.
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
        """Reserves host slots and any device buffers needed for copies.

        Args:
            ctx: The context for consumer work.
            reader: The source of the per-slot byte limit. The feed
                retains the capacity and does not retain the reader.
            slots: The number of rotating slots from 1 to 16. Defaults to 2.
            share: Whether to require device access to the host pages in
                place. Defaults to `False`.
            overlap: Whether to try a separate upload stream for multiple
                copied slots on a discrete GPU. Defaults to `True`.

        Raises:
            Error: If the slot count is invalid, allocation fails or the
                requested sharing mode is unavailable.
        """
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
            self._slots.append(
                _Stage(ctx, self._up, reader.batch_bytes(), share)
            )
        if self.overlaps():
            self._up.enqueue_wait_for(ctx)

    def overlaps(self) -> Bool:
        """Reports how the feed schedules uploads.

        Returns:
            `True` when an independent upload stream is active.
        """
        return self._up != self._ctx

    def transfer_kind(self, slot: Int = 0) raises -> TransferKind:
        """Inspects one slot after registration.

        Args:
            slot: The zero-based slot index. Defaults to 0.

        Returns:
            The slot's shared, pinned or pageable delivery path.

        Raises:
            Error: If the slot index is out of range.
        """
        if slot < 0 or slot >= len(self._slots):
            raise Error("Invalid transfer slot")
        return self._slots[slot].transfer_kind()

    def synchronize(mut self) raises:
        """Drains queued device work and preserves any prepared batch.

        Raises:
            Error: If a stream wait fails. The feed must drain
                successfully before it can reuse the slots.
        """
        self._join(None, borrowed=False)

    def _join(mut self, var failure: Optional[Error], *, borrowed: Bool) raises:
        if not self._pending:
            if failure:
                raise failure.take()
            return
        self._failed = True
        join_pair(self._ctx, self._up, failure^, borrowed=borrowed)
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
        """Reads one batch and enqueues its upload and consumer work.

        Call `synchronize` before inspecting results. The feed also
        attempts to drain on error or destruction.

        Args:
            reader: An idle reader whose maximum batch fits each slot.
            requests: Samples in delivery order.
            body: Callback receiving the context and this `DeviceBatch`.

        Raises:
            Error: If preparation, submission or the callback fails.
        """
        self.prepare(reader, requests)
        self.consume(body)

    def prepare(
        mut self,
        mut reader: BatchReader,
        requests: ImmSpan[Sample, _],
        *,
        following: ImmSpan[Sample, _] = ImmSpan[Sample, ImmStaticOrigin](),
    ) raises:
        """Fills one host slot for a later `consume` or `cancel`.

        The reader is free for another feed once this call returns. A
        copy releases host pages at upload completion. Shared pages
        remain busy through the previous consumer's last use.

        Args:
            reader: An idle reader whose maximum batch fits each slot.
            requests: The group to read now, in delivery order.
            following: Optional whole-file requests for the next group.
                Defaults to an empty span. After ring failure the reader
                can open files and hint pages even if the group changes.
                Pass the requests again to validate and read them.

        Raises:
            Error: If a group is already prepared, the reader is busy or
                too large, a slot cannot be reclaimed or a read fails.
                After a terminal disk wait failure, replace both the
                reader and the feed.
        """
        _ = self._prepare(reader, requests, requests[:0], hinted=False)
        if len(following):
            reader._io.hint_following(following)

    def _prepare(
        mut self,
        mut reader: BatchReader,
        requests: ImmSpan[Sample, _],
        following: ImmSpan[Sample, _],
        *,
        hinted: Bool,
        remaining: Int = Int.max,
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
            if reader.batch_bytes() > stage.host.storage[].length:
                raise Error("Reader batch_bytes exceeds the feed capacity")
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
                if case .some({consumed = .some(ref done)}) = stage.device:
                    self._up.stream().enqueue_wait_for(done)
                stage.busy = False
            reader._io.start(
                stage.host, requests, hinted=advised, remaining=remaining
            )
            reader._io.finish(stage.host)
            self._prepared = True
            return ahead
        except e:
            self._drain_on_error()
            raise e^

    def consume(mut self, body: Some[_Body]) raises:
        """Enqueues the prepared batch and calls its consumer once.

        Args:
            body: Callback receiving the context and a `DeviceBatch`.
                Enqueue all uses on that context before returning.

        Raises:
            Error: If no batch is prepared, submission fails or the
                callback raises. A failed delivery attempts a drain.
        """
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

    def cancel(mut self):
        """Discards a prepared batch without waiting for the device.

        Does nothing when there is no prepared batch. Work from earlier
        batches stays queued. Call `synchronize` to wait for it.
        """
        self._prepared = False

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
        """Delivers consecutive groups and drains after the final group.

        The last group may be short. The feed can hint one following
        group before the callback, even if the callback raises.
        Keep host destinations of queued copies alive through this call.
        The final drain retries a failed wait and aborts if it cannot
        safely return that storage.

        Args:
            reader: An idle reader whose maximum batch fits each slot.
            requests: Samples in delivery order.
            batch_size: Positive number of samples per group, up to the
                reader's sample limit.
            body: Callback receiving the context and a `DeviceBatch` for
                each group.

        Raises:
            Error: If the group size is invalid, delivery fails, the
                callback raises or a stream wait fails. Earlier groups
                may already have run.
        """
        if batch_size <= 0 or batch_size > reader._io.limit:
            self.synchronize()
            raise Error("batch_size must be positive and within max_samples")
        var failure: Optional[Error] = None
        try:
            var hinted = False
            for i in range(0, len(requests), batch_size):
                var end = i + min(len(requests) - i, batch_size)
                var limit = end + min(len(requests) - end, batch_size)
                hinted = self._prepare(
                    reader,
                    requests[i:end],
                    requests[end:limit],
                    hinted=hinted,
                    remaining=len(requests) - end,
                )
                self.consume(body)
        except e:
            failure = e^
        # A callback may have enqueued writes into the caller's memory.
        # Deferring a failed drain until feed reuse is unsafe here.
        self._join(failure^, borrowed=True)

    def __deinit__(deinit self):
        """Drains outstanding work before releasing registered storage.

        A failed final wait aborts the process to avoid freeing live slots.
        """
        if self._pending:
            try:
                self.synchronize()
            except:
                abort("Cannot release batch slots with device work outstanding")
        _ = self._slots^
        _ = self._ctx^
