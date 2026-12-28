# expect: use of invalidated interior reference 'host["window"]'
from flywheel import HostWindow
from max.gpu.host import DeviceContext


def main() raises:
    var ctx = DeviceContext()
    var gpu = ctx.enqueue_create_buffer[.uint32](64)
    var host = HostWindow[.uint32](ctx, 64)
    var old = host.span()
    host = host^.download(ctx, gpu).wait()
    print(old[0])
