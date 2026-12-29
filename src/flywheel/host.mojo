"""Caller-sized host staging on a single MAX context."""

from max.gpu.host import DeviceBuffer, DeviceContext, HostBuffer
from std.os import abort
from std.sys import size_of

from ._binding import Binding, owns
from ._posix import Region
from .source import _WindowOrigin


struct _Registered(Movable):
    """A private mapping and the device registration that borrows it."""

    var binding: Binding
    var memory: Region

    def __init__(out self, var binding: Binding, var memory: Region):
        self.binding = binding^
        self.memory = memory^

    def __deinit__(deinit self):
        # Binding joins the queued unregistration before Region unmaps.
        _ = self.binding^
        _ = self.memory^


union _Backing[dtype: DType](Movable):
    """The one allocation behind a HostWindow."""

    case mapping(_Registered)
    case buffer(HostBuffer[Self.dtype])


struct HostWindow[dtype: DType](Movable, Sized):
    """Fixed-capacity staging with borrowed access to host memory.

    Use `upload` and `download` on the device buffer's own context.
    Each operation takes ownership of the window until `wait` completes.

    Parameters:
        dtype: The element type on both sides of the transfer.

    Safety:
        Initialize elements before reading or uploading them. If passing
        a span directly to `ctx.enqueue_copy`, keep the window alive and
        wait for every participating stream before reusing or dropping it.
    """

    var _backing: _Backing[Self.dtype]
    var _count: Int

    @staticmethod
    def _byte_size(count: Int) raises -> Int:
        comptime item = size_of[Scalar[Self.dtype]]()
        comptime assert item > 0
        if count <= 0 or count > Int.max // item:
            raise Error("Invalid host staging length")
        return count * item

    def __init__(out self, ctx: DeviceContext[], count: Int) raises:
        """Allocates a staging window and tries to register it with MAX.

        If registration fails, the window uses a MAX host buffer.

        Args:
            ctx: The context for registration or allocation.
            count: The positive number of elements to reserve.

        Raises:
            Error: If the byte size is invalid or allocation fails.
        """
        var memory = Region(-1, Self._byte_size(count))
        memory.prefer_large_pages()
        var binding = Binding(ctx, memory.bytes(), share=False)
        if binding.registered():
            self._backing = .mapping(_Registered(binding^, memory^))
            self._count = count
        else:
            self = Self(_unregistered=ctx, count=count)

    @doc_hidden
    def __init__(
        out self, *, _unregistered: DeviceContext[], count: Int
    ) raises:
        """Uses the MAX host buffer path without trying registration.

        Args:
            _unregistered: The allocation context for testing fallback.
            count: The positive number of elements to reserve.

        Raises:
            Error: If the byte size is invalid or allocation fails.
        """
        # MAX converts the element count to bytes during allocation.
        _ = Self._byte_size(count)
        self._backing = .buffer(
            _unregistered.enqueue_create_host_buffer[Self.dtype](count)
        )
        self._count = count

    def __len__(self) -> Int:
        """Reports the staging capacity.

        Returns:
            The element count, excluding any allocation padding.
        """
        return self._count

    def registered(self) -> Bool:
        """Identifies the backing allocation.

        Returns:
            `True` for a directly registered private mapping and `False`
            for a MAX host buffer. Both can provide pinned storage.
        """
        match self._backing:
            case .mapping(_):
                return True
            case .buffer(_):
                return False

    def span(
        ref self,
    ) -> Span[Scalar[Self.dtype], _WindowOrigin[origin_of(self)]]:
        """Borrows the host allocation with the mutability of this handle.

        Returns:
            A span of exactly `len(self)` elements. Moving or replacing
            the window invalidates this span and its slices.
        """
        comptime origin = _WindowOrigin[origin_of(self)]
        # SAFETY: the backing store lives as long as this handle, holds
        # _count elements and is page or runtime aligned. The device mapping
        # may use a different virtual address. The interior origin invalidates
        # this span even when the caller assigns a new window to the handle.
        match self._backing:
            case .mapping(ref mapping):
                var bytes = mapping.memory.bytes().unsafe_ptr()
                return Span(
                    unsafe_ptr=bytes.unsafe_bitcast[
                        Scalar[Self.dtype]
                    ]().unsafe_origin_cast[origin](),
                    length=self._count,
                )
            case .buffer(ref buffer):
                # The MAX buffer is the active backing of this window.
                # Keep its span's length, element type and mutability.
                return buffer.as_span().unsafe_origin_cast[origin]()

    def upload(
        deinit self,
        ctx: DeviceContext[],
        dst: DeviceBuffer[Self.dtype],
        *,
        count: Optional[Int] = None,
    ) raises -> HostCopy[Self.dtype]:
        """Starts a host-to-device copy and transfers window ownership.

        Args:
            ctx: The context that owns `dst`.
            dst: The destination device buffer.
            count: Prefix length in elements, including zero. The default
                `None` copies the full window and requires equal lengths.

        Returns:
            A pending copy. Call `wait` to recover the window.

        Raises:
            Error: If the stream or lengths are invalid or submission
                fails. The window is consumed even on error.
        """
        return HostCopy(ctx, self^, dst, count, upload=True)

    def download(
        deinit self,
        ctx: DeviceContext[],
        src: DeviceBuffer[Self.dtype],
        *,
        count: Optional[Int] = None,
    ) raises -> HostCopy[Self.dtype]:
        """Starts a device-to-host copy and transfers window ownership.

        Args:
            ctx: The context that owns `src`.
            src: The source device buffer.
            count: Prefix length in elements, including zero. The default
                `None` fills the full window and requires equal lengths.

        Returns:
            A pending copy. Call `wait` before reading the result.

        Raises:
            Error: If the stream or lengths are invalid or submission
                fails. The window is consumed even on error.
        """
        return HostCopy(ctx, self^, src, count, upload=False)


def _copy_length(host: Int, device: Int, count: Optional[Int]) raises -> Int:
    if case .some(n) = count:
        if n < 0 or n > min(host, device):
            raise Error("Copy count exceeds the host window or device buffer")
        return n
    if host != device:
        raise Error("Copy lengths differ. Pass count to copy a prefix")
    return host


def _synchronize(ctx: DeviceContext[]) raises:
    ctx.synchronize()


struct HostCopy[dtype: DType](
    not Deinitable else "call wait() to get the host window back", Movable
):
    """A queued copy that owns its host window until `wait` returns it.

    A copy cannot be discarded. Finish it before leaving a scope, including
    on an error path.

    Parameters:
        dtype: The common element type of the two buffers.
    """

    var _ctx: DeviceContext[]
    var _host: HostWindow[Self.dtype]

    def __init__(
        out self,
        ctx: DeviceContext[],
        var host: HostWindow[Self.dtype],
        device: DeviceBuffer[Self.dtype],
        count: Optional[Int],
        *,
        upload: Bool,
    ) raises:
        """Queues a copy on the device buffer's stream.

        Prefer `HostWindow.upload` and `HostWindow.download` when the
        direction is known at the call site.

        Args:
            ctx: The context that owns `device`.
            host: The window to move into this operation.
            device: The device buffer to read or write.
            count: Prefix length in elements, or `None` for equal lengths.
            upload: Whether to copy from host to device.

        Raises:
            Error: If the stream or lengths are invalid or submission
                fails.
        """
        var n = _copy_length(len(host), len(device), count)
        if not owns(ctx, device):
            raise Error("Device buffer belongs to a different stream")
        try:
            if n:
                # The device allocation can be released on its own stream
                # as soon as the caller's last use ends. Queue on that same
                # stream and retain the host allocation through completion.
                var part = device.create_sub_buffer[Self.dtype](0, n)
                if upload:
                    ctx.enqueue_copy(part, host.span())
                else:
                    ctx.enqueue_copy(host.span(), part)
        except e:
            _drain(ctx, host^)
            raise e^
        self._ctx = ctx.copy()
        self._host = host^

    def wait(deinit self) raises -> HostWindow[Self.dtype]:
        """Waits for the owning stream, even for a zero-length prefix.

        Returns:
            The original window, ready for host access.

        Raises:
            Error: If the first wait fails. A successful retry releases
                the window before raising. Two failures abort the process
                to avoid freeing memory still in use.
        """
        return self^._wait[_synchronize]()

    def _wait[
        sync: def(DeviceContext[]) thin raises -> None
    ](deinit self) raises -> HostWindow[Self.dtype]:
        try:
            sync(self._ctx)
        except e:
            _drain(self._ctx, self._host^)
            raise e^
        return self._host^


def _drain[dt: DType](ctx: DeviceContext[], var host: HostWindow[dt]):
    try:
        ctx.synchronize()
    except:
        abort("Host copy still pending after a failed final drain")
    # Mojo destroys values after their last use. This one keeps the memory
    # alive until the stream has drained.
    _ = host^
