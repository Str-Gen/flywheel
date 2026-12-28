# expect: use of invalidated interior reference 'reader["window"]'
from flywheel import BatchReader, Sample


def main() raises:
    var reader = BatchReader(["a", "b"], method=.mmap, max_open=1)
    _ = reader.read([Sample(0)])
    reader.submit([Sample(1)])
    var old = reader.current().bytes
    _ = reader.finish()
    print(old[0])
