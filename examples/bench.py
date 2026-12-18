"""Measure full reads of a generated, non-aligned file. Python 3.9+."""

import argparse
import os
import random
import subprocess
import tempfile
from pathlib import Path
from statistics import median


def make_input(path, mib):
    rng = random.Random(243)
    checksum = 0
    with path.open("xb") as f:
        for i in range(0, mib, 8):
            chunk = rng.randbytes(min(8, mib - i) << 20)
            f.write(chunk)
            checksum += sum(chunk)
        tail = rng.randbytes(983)
        f.write(tail)
        checksum += sum(tail)
        f.flush()
        os.fsync(f.fileno())
    return checksum % (1 << 32)


def bench(path, args):
    checksum = make_input(path, args.mib)
    print(f"{path.stat().st_size} bytes, checksum {checksum}, median of {args.runs}", flush=True)

    def measure(backend, mode, count, evict=False):
        if evict:
            # A hint concerning only our generated file. Eviction is not guaranteed.
            with path.open("rb") as f:
                os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        command = [args.exe.resolve(), path, backend, mode, str(args.window_mib), str(count)]
        rows = []
        for line in subprocess.check_output(command, text=True).splitlines():
            if line.startswith("backend "):
                items = line.split()
                row = dict(zip(items[::2], items[1::2]))
                if int(row["checksum"]) != checksum or int(row["bytes"]) != path.stat().st_size:
                    raise RuntimeError(f"Incorrect read with {backend} {mode}")
                rows.append(row)
        if len(rows) != count:
            raise RuntimeError(f"Expected {count} measurements, received {len(rows)}")
        return rows

    for backend in args.backends:
        for mode in args.io:
            warmup, *runs = measure(backend, mode, args.runs + 1)
            rate = median(float(row["GBps"]) for row in runs)
            print(
                f"{backend} {mode} ({warmup['io']}/{warmup['transfer']}) warm {rate:.2f} GB/s",
                flush=True,
            )
        if args.evict:
            rates = {mode: [] for mode in args.io}
            for i in range(args.runs):
                modes = list(rates)
                random.Random(37 + i).shuffle(modes)
                for mode in modes:
                    row = measure(backend, mode, 1, evict=True)[0]
                    rates[mode].append(float(row["GBps"]))
            for mode, samples in rates.items():
                print(
                    f"{backend} {mode} after eviction hint {median(samples):.2f} GB/s", flush=True
                )


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument(
        "--exe", type=Path, default=Path(__file__).resolve().parents[1] / "build/throughput"
    )
    cli.add_argument("--directory", type=Path, default=Path.cwd(), help="Filesystem to exercise")
    cli.add_argument("--mib", type=int, default=2048, help="File size in MiB, plus an odd tail")
    cli.add_argument("--window-mib", type=int, default=8)
    cli.add_argument("--runs", type=int, default=5)
    cli.add_argument("--backends", choices=["cpu", "gpu"], nargs="+", default=["cpu", "gpu"])
    cli.add_argument(
        "--io",
        choices=["auto", "mmap", "pread", "uring", "direct"],
        nargs="+",
        default=["auto", "mmap", "pread"],
    )
    cli.add_argument(
        "--evict", action="store_true", help="Also request file-specific POSIX_FADV_DONTNEED"
    )
    options = cli.parse_args()
    if options.evict and not hasattr(os, "posix_fadvise"):
        cli.error("--evict requires posix_fadvise")
    if min(options.mib, options.window_mib, options.runs) < 1:
        cli.error("Use positive sizes and a positive run count")
    with tempfile.TemporaryDirectory(dir=options.directory) as tmp:
        bench(Path(tmp) / "input.bin", options)
