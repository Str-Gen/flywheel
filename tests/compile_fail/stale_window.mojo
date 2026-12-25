# expect: use of invalidated interior reference 'src["window"]'
from flywheel import FileWindows


def main() raises:
    var src = FileWindows("input.bin")
    var first = src.next_window()
    var second = src.next_window()
    print(first.value().bytes[0], second.value().bytes[0])
