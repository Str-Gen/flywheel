# expect: use of invalidated interior reference 'src["window"]'
from flywheel import FileWindows


def main() raises:
    var src = FileWindows("input.bin")
    src.select(0)
    var old = src.view(0)
    src.select(src.limit())
    print(old[0])
