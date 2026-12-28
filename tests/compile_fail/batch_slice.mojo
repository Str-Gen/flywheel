# expect: use of invalidated interior reference 'reader["window"]'
from flywheel import BatchReader, Sample


def main() raises:
    var reader = BatchReader(["input.bin"])
    var old = reader.read([Sample(0)])[0][1:]
    _ = reader.read([Sample(0)])
    print(old[0])
