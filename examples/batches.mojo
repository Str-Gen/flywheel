"""Read several files, then select ranges by file index."""

from std.sys import argv
from flywheel import BatchReader, Sample


def main() raises:
    var args = argv()
    if len(args) != 3:
        raise Error(
            "Pass two files of at least three bytes each, up to 8 MiB combined"
        )
    var files = BatchReader([String(args[1]), String(args[2])])
    var batch = files.read([Sample(1), Sample(0)])
    print(len(batch), len(batch.bytes))
    var kept = List(batch[0])
    files.submit([Sample(1, 0, 3), Sample(0, 1, 2)])
    print(len(files.current()[1]))
    var next_batch = files.finish()
    print(kept[0], next_batch[0][0])
