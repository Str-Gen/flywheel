# expect: use of invalidated interior reference 'host["window"]'
from flywheel import HostWindow
from max.gpu.host import DeviceContext


def main() raises:
    var ctx = DeviceContext()
    var host = HostWindow[.uint32](ctx, 64)
    var old = host.span()[32:]
    host = HostWindow[.uint32](ctx, 32)
    print(old[31])
