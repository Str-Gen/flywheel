# expect: use of invalidated interior reference 'src["window"]'
from flywheel import FileWindows


def main() raises:
    var src = FileWindows("input.bin")
    var old = src.view_at(0, 1)
    src.seek(0)
    print(old[0])
