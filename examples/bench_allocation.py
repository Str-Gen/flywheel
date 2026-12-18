"""Rotate fresh allocation probes and retain separate cold and warm timings."""
import argparse
import json
from pathlib import Path
import statistics
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/allocation"))
    parser.add_argument("--runs", type=int, default=7)
    parser.add_argument("--time", default="/usr/bin/time", help="GNU time executable")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.runs < 2:
        parser.error("Use two or more runs")
    modes = ["registered", "runtime", "pageable"]
    with tempfile.TemporaryDirectory() as tmp, args.output.open("x") as out:
        rss = Path(tmp) / "rss"
        for words, copies in ((1024, 1024), (4194304, 32)):
            samples = {mode: [] for mode in modes}
            for run in range(args.runs + 1):
                for i in range(len(modes)):
                    mode = modes[(i + run) % len(modes)]
                    cmd = [args.time, "-f", "%M", "-o", str(rss), str(args.binary.resolve()),
                           mode, str(words), str(copies)]
                    t = time.perf_counter()
                    response = subprocess.run(cmd, check=True, stdout=subprocess.PIPE, text=True)
                    wall = time.perf_counter() - t
                    registered, setup, upload, download = response.stdout.split()
                    row = dict(mode=mode, words=words, copies=copies, trial=run,
                               mapped=bool(int(registered)), wall_ms=1000 * wall,
                               allocation_ms=float(setup) * 1000, peak_mib=int(rss.read_text()) / 1024,
                               upload_gbs=words * copies * 4e-9 / float(upload),
                               download_gbs=words * copies * 4e-9 / float(download))
                    print(json.dumps(row), file=out, flush=True)
                    if run:
                        samples[mode].append(row)
            columns = ["allocation_ms", "wall_ms", "peak_mib", "upload_gbs", "download_gbs"]
            print("words", "mode", "mapped_trials", *columns)
            for mode, rows in samples.items():
                values = [[r[k] for r in rows] for k in columns]
                print(words, mode, sum(r["mapped"] for r in rows),
                      *(f"{statistics.median(v):.3f}±{statistics.stdev(v):.3f}" for v in values),
                      flush=True)


if __name__ == "__main__":
    main()
