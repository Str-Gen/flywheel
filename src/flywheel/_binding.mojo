"""Registration and completion for streams borrowing storage."""

from max.gpu.host import DeviceBuffer, DeviceContext, DeviceEvent
from max.gpu.host.info import try_default_accelerator_succeeds
from std.os import abort

comptime CAN_BIND = try_default_accelerator_succeeds()
comptime Bytes = DeviceBuffer[DType.uint8]


def owns[dt: DType](ctx: DeviceContext[], buf: DeviceBuffer[dt]) raises -> Bool:
    """Compare the owning stream, including when two share a device."""
    # DeviceBuffer erases the static target.
    return buf.context_unknown() == ctx.copy().into_unknown_target()


def join_streams(
    fence: Some[def(Int) raises -> None],
    count: Int,
    var failure: Optional[Error] = None,
    *,
    borrowed: Bool = True,
) raises:
    """Complete every stream, preserving the first submission or wait error."""
    var stuck = False
    for i in range(count):
        try:
            fence(i)
        except e:
            if not failure:
                failure = e^
            if borrowed:
                # Returning would let the caller reuse borrowed storage.
                # Retry once and still try to drain the other streams.
                try:
                    fence(i)
                except:
                    stuck = True
    if stuck:
        abort("Cannot release storage still borrowed by a device stream")
    if failure:
        raise failure.take()


def join_pair(
    a: DeviceContext[],
    b: DeviceContext[],
    var failure: Optional[Error] = None,
    *,
    borrowed: Bool = True,
) raises:
    def complete(i: Int) raises {imm}:
        if i:
            b.synchronize()
        else:
            a.synchronize()

    # A single-stream feed uses its consumer context for uploads too.
    join_streams(complete, 1 if a == b else 2, failure^, borrowed=borrowed)


struct Upload(Movable):
    """One reusable device allocation and the last use of its contents."""

    var buffer: Bytes
    var consumed: Optional[DeviceEvent]

    def __init__(
        out self, ctx: DeviceContext[], width: Int, *, overlap: Bool
    ) raises:
        # Allocate on the callback's stream so the buffer has the expected
        # owner. An independent uploader must wait for allocation once.
        self.buffer = ctx.enqueue_create_buffer[.uint8](width)
        self.consumed = None
        if overlap:
            self.consumed = ctx.create_event()

    def send(
        self,
        ctx: DeviceContext[],
        up: DeviceContext[],
        src: ImmSpan[Byte, _],
        ready: DeviceEvent,
        body: Some[def(Bytes) raises -> None],
        *,
        wait_on_host: Bool = False,
    ) raises:
        """The caller holds src until ready and the buffer until consumed."""

        def copy_to(dst: Bytes) raises {imm}:
            if len(dst):
                up.enqueue_copy(dst, src)
            up.stream().record_event(ready)
            if wait_on_host:
                ready.synchronize()
            elif self.consumed:
                ctx.stream().enqueue_wait_for(ready)
            body(dst)
            if case .some(ref done) = self.consumed:
                ctx.stream().record_event(done)

        if len(src) == len(self.buffer):
            copy_to(self.buffer)
        else:
            copy_to(self.buffer.create_sub_buffer[.uint8](0, len(src)))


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
            var p = host.unsafe_ptr()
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
            self.ctx.enqueue_copy(dst, src)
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
