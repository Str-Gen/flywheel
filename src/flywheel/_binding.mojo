"""A registration is borrowed by the accelerator until the stream drains."""

from max.gpu.host.info import try_default_accelerator_succeeds
from max.gpu.host import DeviceContext, DeviceBuffer

comptime CAN_BIND = try_default_accelerator_succeeds()
comptime Bytes = DeviceBuffer[DType.uint8]


struct Binding(Movable):
    # Optional[Binding] still instantiates its element destructor in a
    # CPU-only build. Only an accelerator target ever holds a stream.
    var ctx: DeviceContext[] if CAN_BIND else NoneType
    var pages: Optional[Bytes]
    var cache: Optional[Bytes]
    var shared: Bool
    var pending: Bool

    def __init__(
        out self,
        ctx: DeviceContext[],
        address: Int,
        length: Int,
        *,
        share: Bool,
    ) raises:
        comptime if CAN_BIND:
            self.ctx = ctx.copy()
        else:
            self.ctx = None
        self.pending = False
        self.cache = None
        self.pages = None
        self.shared = False
        if length:
            # SAFETY: FileWindows owns this aligned, writable region. It
            # drops the registration and waits before unmapping the pages.
            var p = MutPointer[UInt8, MutUntrackedOrigin](
                unsafe_from_address=address
            )
            try:
                self.pages = ctx.wrap_host_memory[.uint8](p, length)
            except:
                if share:
                    raise Error("Device cannot share the file staging area")
                return
            if ctx.device().is_host_unified():
                # Sharing a physical memory pool does not imply a common
                # virtual address. Only hand out a view when the driver
                # can resolve this particular allocation back to our pages.
                try:
                    var host = self.pages.value().unsafe_host_ptr()
                    self.shared = Int(host) == address
                except:
                    pass
                if share and not self.shared:
                    raise Error("Registered pages need an explicit copy")
            else:
                self.shared = share

    def enqueue(mut self, src: ImmSpan[UInt8, _], index: Int) raises -> Bytes:
        self.pending = True
        if self.shared and index >= 0:
            return self.pages.value().create_sub_buffer[.uint8](index, len(src))
        comptime if CAN_BIND:
            var dst = self.ctx.enqueue_create_buffer[.uint8](len(src))
            self.ctx.enqueue_copy(dst, src.unsafe_ptr())
            return dst^
        else:
            raise Error("No accelerator target")

    def fence(mut self) raises:
        comptime if CAN_BIND:
            if self.pending:
                self.ctx.synchronize()
                self.pending = False

    def __deinit__(deinit self):
        comptime if CAN_BIND:
            if self.pages or self.pending:
                _ = self.pages^
                try:
                    self.ctx.synchronize()
                except:
                    pass
