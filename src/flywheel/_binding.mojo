"""A registration is borrowed by the accelerator until the stream drains."""

from max.gpu.host.info import try_default_accelerator_succeeds
from std.os import abort
from max.gpu.host import DeviceContext, DeviceBuffer

comptime CAN_BIND = try_default_accelerator_succeeds()
comptime Bytes = DeviceBuffer[DType.uint8]


def owns[dt: DType](ctx: DeviceContext[], buf: DeviceBuffer[dt]) raises -> Bool:
    """Compare the owning stream, including when two share a device."""
    # DeviceBuffer erases the static target.
    return buf.context_unknown() == ctx.copy().into_unknown_target()


union Pages(Movable):
    """How the device reaches the registered host pages, if it can."""

    case unregistered()
    case pinned(Bytes)
    case shared(Bytes)


struct Binding(Movable):
    # Optional[Binding] still instantiates its element destructor in a
    # CPU-only build. Only an accelerator target ever holds a stream.
    var ctx: DeviceContext[] if CAN_BIND else NoneType
    var pages: Pages
    var cache: Optional[Bytes]
    var pending: Bool

    def __init__(
        out self,
        ctx: DeviceContext[],
        host: MutSpan[Byte, _],
        *,
        share: Bool,
    ) raises:
        """Register host, unless it is empty. The owner drops this first."""
        comptime if CAN_BIND:
            self.ctx = ctx.copy()
        else:
            self.ctx = None
        self.pending = False
        self.cache = None
        self.pages = .unregistered()
        if len(host):
            # SAFETY: the owner's region is aligned and writable. It drops
            # the registration and waits before unmapping the pages.
            var p = host.unsafe_ptr().unsafe_origin_cast[MutUntrackedOrigin]()
            var pages: Bytes
            try:
                pages = ctx.wrap_host_memory[.uint8](p, len(host))
            except:
                if share:
                    raise Error("Device cannot share the file staging area")
                return
            var shared = share
            if ctx.device().is_host_unified():
                shared = False
                # Sharing a physical memory pool does not imply a common
                # virtual address. Only hand out a view when the driver
                # can resolve this particular allocation back to our pages.
                try:
                    shared = Int(pages.unsafe_host_ptr()) == Int(p)
                except:
                    pass
                if share and not shared:
                    self.pages = .pinned(pages^)
                    raise Error("Registered pages need an explicit copy")
            if shared:
                self.pages = .shared(pages^)
            else:
                self.pages = .pinned(pages^)

    def enqueue(mut self, src: ImmSpan[Byte, _], index: Int) raises -> Bytes:
        self.pending = True
        match self.pages:
            case .shared(ref pages) if index >= 0:
                return pages.create_sub_buffer[.uint8](index, len(src))
            case _:
                pass
        comptime if CAN_BIND:
            var dst = self.ctx.enqueue_create_buffer[.uint8](len(src))
            self.ctx.enqueue_copy(dst, src.unsafe_ptr())
            return dst^
        else:
            raise Error("No accelerator target")

    def registered(self) -> Bool:
        match self.pages:
            case .unregistered():
                return False
            case .pinned(_) | .shared(_):
                return True

    def fence(mut self) raises:
        comptime if CAN_BIND:
            if self.pending:
                self.ctx.synchronize()
                self.pending = False

    def __deinit__(deinit self):
        comptime if CAN_BIND:
            if self.registered() or self.pending:
                # Release the registration before waiting for its queued removal.
                self.pages = .unregistered()
                try:
                    self.ctx.synchronize()
                except:
                    abort("Cannot safely release registered device pages")
