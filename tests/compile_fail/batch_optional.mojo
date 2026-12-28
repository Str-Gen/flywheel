# expect: use of invalidated interior reference 'reader["window"]'
from flywheel import BatchReader, Sample


def main() raises:
    var reader = BatchReader(["input.bin"])
    var batch = reader.read([Sample(0)])
    var saved = Optional(batch^)
    reader.cancel()
    if case .some(view) = saved:
        print(view.bytes[0])
