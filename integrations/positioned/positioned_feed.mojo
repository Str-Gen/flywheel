"""Optional Linux bridge between exact positioned reads and Flywheel."""

from std.io import FileHandle
from std.sys import size_of
from max.gpu.host import DeviceContext, DeviceEvent, DeviceBuffer
from io_uring import DirectFile, FileRange, PositionedReader
from flywheel import DeviceConsumer, DeviceWindow, HostWindow

# Ranges packed into one slot. The reader keeps 32 reads in flight and takes
# the next as each finishes, so small ranges need many more than 32 per call.
# This bounds the request list to 64 KiB.
comptime _MAX_REQUESTS = 4096


struct _Slot(Movable):
    var host: HostWindow[DType.uint8]
    var device: DeviceBuffer[DType.uint8]
    var uploaded: DeviceEvent

    def __init__(out self, ctx: DeviceContext[], width: Int) raises:
        self.host = HostWindow[DType.uint8](ctx, width)
        self.device = ctx.enqueue_create_buffer[DType.uint8](width)
        self.uploaded = ctx.create_event()


struct PositionedFeed(Movable):
    """Stream a logical concatenation of ranges without a payload scratch copy.

    Use an exclusive stream. The consumer may enqueue device work on that
    stream during consume(). It must not retain data or switch streams.
    A later file or consumer error may follow earlier successful deliveries.
    """

    var _ctx: DeviceContext[]
    var _reader: PositionedReader
    var _slots: List[_Slot]
    var _width: Int
    var _chunk: Int
    var _busy: Bool

    def __init__(
        out self,
        ctx: DeviceContext[],
        var reader: PositionedReader,
        width: Int,
        *,
        slots: Int = 2,
        chunk: Int = 1 << 20,
    ) raises:
        """Reserve slots of width bytes on each side. Chunk bounds each read."""
        if width <= 0 or slots <= 0 or chunk <= 0:
            raise Error("Positive window size, slot count and chunk required")
        if slots > Int.max // max(width, size_of[_Slot]()):
            raise Error("Staging size overflow")
        self._width = width
        self._chunk = chunk
        self._ctx = ctx.copy()
        self._reader = reader^
        self._slots = List[_Slot](capacity=slots)
        self._busy = False
        for _ in range(slots):
            self._slots.append(_Slot(ctx, width))

    def method(self) -> StaticString:
        """Report the reader's actual method after fallback."""
        return self._reader.method()

    def registered_slots(self) -> Int:
        """Count slots that use registered mappings instead of MAX host buffers.
        """
        var registered = 0
        for i in range(len(self._slots)):
            registered += Int(self._slots[i].host.registered())
        return registered

    def _drain(mut self) raises:
        if self._busy:
            self._ctx.synchronize()
            self._busy = False

    def stream(
        mut self,
        file: FileHandle,
        ranges: Span[FileRange, _],
        mut consumer: Some[DeviceConsumer],
    ) raises:
        """Deliver all requested bytes in order with offsets relative to the batch.
        """
        self._drained(file, ranges, consumer)

    def stream(
        mut self,
        file: DirectFile,
        ranges: Span[FileRange, _],
        mut consumer: Some[DeviceConsumer],
    ) raises:
        """Deliver the ranges without filling the page cache.

        Ranges whose offsets and lengths are multiples of
        file.offset_alignment() are read straight into the staging slots, as
        long as every range before them in the slot is too. Others are copied
        once more.
        """
        self._drained(file, ranges, consumer)

    def _drained[
        File: AnyType, //
    ](
        mut self,
        file: File,
        ranges: Span[FileRange, _],
        mut consumer: Some[DeviceConsumer],
    ) raises:
        _ = FileRange.total_bytes(ranges)
        self._drain()
        self._busy = True
        try:
            self._stream(file, ranges, consumer)
        except e:
            # Preserve the read/consumer error. If a fence failed too,
            # keep busy set and retry the fence before any subsequent read.
            try:
                self._drain()
            except:
                pass
            raise e^
        self._drain()

    def _stream[
        File: AnyType, //
    ](
        mut self,
        file: File,
        ranges: Span[FileRange, _],
        mut consumer: Some[DeviceConsumer],
    ) raises:
        var requests = List[FileRange](capacity=_MAX_REQUESTS)
        var at = 0
        var used = 0
        var offset = 0
        var batch = 0
        var stream = self._ctx.stream()
        while at < len(ranges):
            var count = 0
            requests.clear()
            while (
                at < len(ranges)
                and count < self._width
                and len(requests) < _MAX_REQUESTS
            ):
                var r = ranges[at]
                var n = min(r.length - used, self._width - count, self._chunk)
                if n:
                    requests.append(FileRange(r.offset + used, n))
                    count += n
                    used += n
                if used == r.length:
                    at += 1
                    used = 0
            if not count:
                break
            ref slot = self._slots[batch % len(self._slots)]
            if batch >= len(self._slots):
                # Only this slot's upload must have finished to refill it.
                slot.uploaded.synchronize()
            var dst = slot.host.span()[:count]
            comptime if File == DirectFile:
                self._reader.read_many_into_at(
                    rebind[DirectFile](file), Span(requests), dst
                )
            else:
                self._reader.read_many_into_at(
                    rebind[FileHandle](file), Span(requests), dst
                )
            # The next upload to this device allocation is on the same
            # stream as the previous consumer, so it cannot overtake it.
            var data = slot.device.create_sub_buffer[DType.uint8](0, count)
            self._ctx.enqueue_copy(data, dst.unsafe_ptr())
            stream.record_event(slot.uploaded)
            consumer.consume(self._ctx, DeviceWindow(offset, data))
            offset += count
            batch += 1

    def __deinit__(deinit self):
        if self._busy:
            try:
                self._ctx.synchronize()
            except:
                pass
        _ = self._slots^
        _ = self._ctx^
