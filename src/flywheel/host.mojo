"""Caller-sized host staging on a single MAX context."""

from std.sys import size_of
from max.gpu.host import DeviceContext, HostBuffer
from ._binding import Binding
from ._posix import Region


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
    """Fixed-capacity staging with borrowed access to uninitialized host data.

    Use a private page-aligned mapping and register it with MAX. When the
    backend declines registration, allocate a normal MAX HostBuffer. The
    logical length excludes any page rounding or runtime pool overhead.

    A caller enqueuing a copy with the span's pointer must retain the
    window and fence every participating stream before reusing or dropping
    it. The device registration never owns the mapping.
    """

    var _backing: _Backing[Self.dtype]
    var _count: Int

    def __init__(out self, ctx: DeviceContext[], count: Int) raises:
        comptime item = size_of[Scalar[Self.dtype]]()
        comptime assert item > 0
        if count <= 0 or count > Int.max // item:
            raise Error("Invalid host staging length")
        var memory = Region(-1, count * item)
        var binding = Binding(ctx, memory.address, memory.length, share=False)
        if binding.registered():
            self._backing = .mapping(_Registered(binding^, memory^))
            self._count = count
        else:
            self = Self(_unregistered=ctx, count=count)

    def __init__(
        out self, *, _unregistered: DeviceContext[], count: Int
    ) raises:
        self._backing = .buffer(
            _unregistered.enqueue_create_host_buffer[Self.dtype](count)
        )
        self._count = count

    def __len__(self) -> Int:
        return self._count

    def registered(self) -> Bool:
        """Whether the private mapping was registered directly."""
        match self._backing:
            case .mapping(_):
                return True
            case .buffer(_):
                return False

    def span(ref self) -> Span[Scalar[Self.dtype], origin_of(self)]:
        """Borrow the host range with the same mutability as this handle."""
        var address: Int
        match self._backing:
            case .mapping(ref mapping):
                address = mapping.memory.address
            case .buffer(ref buffer):
                address = Int(buffer.unsafe_ptr())
        # SAFETY: the backing store lives as long as this handle. The device
        # mapping may use a different virtual address.
        return Span(
            unsafe_ptr=Pointer[Scalar[Self.dtype], origin_of(self)](
                unsafe_from_address=address
            ),
            length=self._count,
        )
