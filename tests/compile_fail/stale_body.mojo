# expect: use of invalidated interior reference 'src["window"]'
from flywheel import FileWindows


def main() raises:
    var src = FileWindows("input.bin")
    while case .some(window) = src.next_window():
        var body = window.body()
        src.seek(window.offset + len(window))
        print(body[0])
