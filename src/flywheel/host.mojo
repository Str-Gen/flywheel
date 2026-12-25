"""Caller-sized host staging on a single MAX context."""

from std.sys import size_of
from max.gpu.host import DeviceContext, HostBuffer
from ._binding import Binding
from ._posix import Region


struct HostWindow[dtype: DType](Movable, Sized):
    """Fixed-capacity staging with borrowed access to uninitialized host data.

    Use a private page-aligned mapping and register it with MAX. When the
    backend declines registration, allocate a normal MAX HostBuffer. The
    logical length excludes any page rounding or runtime pool overhead.

    A caller enqueuing a copy with the span's pointer must retain the
    window and fence every participating stream before reusing or dropping
    it. The device registration never owns the mapping.
    """

    var _memory: Region
    var _binding: Binding
    var _fallback: Optional[HostBuffer[Self.dtype]]
    var _count: Int

    def __init__(out self, ctx: DeviceContext[], count: Int) raises:
        comptime item = size_of[Scalar[Self.dtype]]()
        comptime assert item > 0
        if count <= 0 or count > Int.max // item:
            raise Error("Invalid host staging length")
        self._count = count
        self._memory = Region(-1, count * item)
        self._binding = Binding(
            ctx, self._memory.address, self._memory.length, share=False
        )
        self._fallback = None
        if not self._binding.registered():
            self._memory = Region(-1, 0)
            self._fallback = ctx.enqueue_create_host_buffer[Self.dtype](count)

    def __len__(self) -> Int:
        return self._count

    def registered(self) -> Bool:
        """Whether the private mapping was registered directly."""
        return self._binding.registered()

    def span(ref self) -> Span[Scalar[Self.dtype], origin_of(self)]:
        """Borrow the host range with the same mutability as this handle."""
        var address = self._memory.address
        if case .some(ref host) = self._fallback:
            address = Int(host.unsafe_ptr())
        # SAFETY: exactly one backing store is alive for the owner's entire
        # lifetime. The device mapping may use a different virtual address.
        return Span(
            unsafe_ptr=Pointer[Scalar[Self.dtype], origin_of(self)](
                unsafe_from_address=address
            ),
            length=self._count,
        )

    def __deinit__(deinit self):
        # Binding joins the queued unregistration before Region unmaps.
        _ = self._binding^
        _ = self._fallback^
        _ = self._memory^
