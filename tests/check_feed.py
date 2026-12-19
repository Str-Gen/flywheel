"""Check the feed example with a partial window, overlapping reads and no timing."""

import argparse
import subprocess
import tempfile
from pathlib import Path


def check(args, path):
    contents = bytes(range(256)) * 14336 + bytes([249]) * 17
    path.write_bytes(contents)
    expected = sum(contents) & 0xFFFFFFFF
    checks = 0
    cases = [(1, 0)]
    if args.devices == 2:
        cases += [(1, 1), (2, 0)]
    for count, first in cases:
        base = [args.exe, path, "pread", "1", "3", str(count), "0"]
        choices = [
            ["0", "auto", str(first)],
            ["262168", "auto", str(first)],
            ["1048611", "auto", str(first)],
        ]
        if first == 0:
            choices.append([])
        for mode in args.require:
            choices.append(["262168", mode, str(first)])
        for options in choices:
            result = subprocess.run(
                base + options, check=True, capture_output=True, text=True
            )
            fields = result.stdout.split()
            assert len(fields) == 8, result.stdout
            assert fields[:7] == [
                "verified", str(len(contents)), "checksum", str(expected),
                "method", "pread", "transfer",
            ], result.stdout
            if options and options[1] != "auto":
                assert fields[7] == options[1], result.stdout
            checks += 1
    for invalid in (
        ["1"], ["-1", "pinned", "0"], ["0", "auto", "-1"], ["4", "unknown", "0"],
    ):
        result = subprocess.run(base + invalid, capture_output=True, text=True)
        assert result.returncode and not result.stdout, (invalid, result)
        checks += 1
    print(f"{checks} feed checks passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--devices", type=int, choices=(1, 2), default=1)
    cli.add_argument("--require", choices=("shared", "pinned"), nargs="+", default=[])
    cli.add_argument("--exe", type=Path, default=Path("build/feed"))
    with tempfile.TemporaryDirectory() as folder:
        check(cli.parse_args(), Path(folder) / "fixture")
