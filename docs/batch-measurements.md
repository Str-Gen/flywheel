# Batch measurement notes

Read [the four-host comparison](batch-results.md) for the machines,
layouts, methods and commands. The following tables use the same runs.
They keep a short first request separate from a long-lived reader.

## Startup

These are individual first observations, in **µs**. Each pair shows
reader setup / first completed batch, including checksum in the latter.
Reader setup includes moving a fresh catalogue into the reader after
copying the benchmark paths. Staging, opening files and any deferred
queue construction happen on demand. Tiny figures are sensitive to
allocator, scheduling and clock noise.

| Fixture | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| loose warm | 1.3 / 9.1 | 1.5 / 10.5 | 1.3 / 27.8 | 1.8 / 102.5 |
| packed warm | 0.5 / 11.7 | 1.5 / 13.3 | 1.1 / 22.9 | 3.2 / 167.6 |
| vision warm | 0.9 / 112.5 | 0.7 / 107.5 | 1.3 / 258.3 | 2.8 / 316.5 |
| vision cold | 0.6 / 480.5 | 0.8 / 643.1 | 1.8 / 1224.7 | 1.8 / 780.4 |

The first two cases use four 4 KiB samples in one call. The other two
use 32 variable records up to 64 KiB in groups of eight. Each trial
checks the entire fixture. Only the first invocation pays fresh setup.
To reproduce the first and last rows, run

```sh
pixi run --locked build-batches
build/batches build loose 4 4096 4 15 seq warm
build/batches build vision 32 65536 8 9 shuffle cold
```

## Wait and step time

These are medians across trials of per-pass measurements. The first
five workloads are the cold shuffled rows of the comparison. Overlap
uses warm indexed images with `--overlap`. Million uses shuffled
128-byte records. The number in parentheses is the interquartile range
of useful GB/s, computed with inclusive quartiles. Setup / first is
the first trial only. Times are µs.

Wait runs from the previous checksum through delivery. Step includes
the current checksum as well. With fewer than 100 batches, the benchmark's
p99 is the slowest observation, so we omit it here. A p95 of 32 batches
can still depend on just a few waits.

| Run | GB/s (IQR) | Samples/s | Setup / first | Wait p50 / p95 / p99 | Step p50 / p95 / p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Images A | 4.66 (0.09) | 94,723 | 28.9 / 1553.8 | 606 / 719 | 665 / 781 |
| Images B | 4.54 (0.15) | 92,161 | 18.3 / 1528.7 | 609 / 747 | 671 / 812 |
| Images Ryzen | 1.59 (0.01) | 32,303 | 34.4 / 3198.4 | 1897 / 2086 | 1984 / 2175 |
| Images Ultra | 4.55 (1.31) | 92,461 | 26.4 / 1677.4 | 569 / 605 | 674 / 744 |
| Vision A | 5.10 (0.02) | 103,809 | 3.0 / 1276.4 | 551 / 616 | 609 / 682 |
| Vision B | 4.96 (0.02) | 100,836 | 2.3 / 1457.5 | 567 / 643 | 627 / 705 |
| Vision Ryzen | 2.08 (0.03) | 42,385 | 4.0 / 2618.4 | 1747 / 2423 | 1830 / 2540 |
| Vision Ultra | 4.51 (0.90) | 91,674 | 3.5 / 1930.7 | 583 / 689 | 701 / 812 |
| Tokens A | 1.72 (0.14) | 558,439 | 3.0 / 564.5 | 220 / 345 / 425 | 228 / 352 / 432 |
| Tokens B | 1.67 (0.13) | 544,876 | 3.0 / 559.4 | 218 / 384 / 414 | 225 / 391 / 422 |
| Tokens Ryzen | 0.90 (0.06) | 292,877 | 2.5 / 1274.1 | 54 / 1299 / 2000 | 62 / 1308 / 2009 |
| Tokens Ultra | 1.53 (0.02) | 496,773 | 1.9 / 587.7 | 245 / 354 / 402 | 259 / 367 / 415 |
| Robot A | 3.36 (0.02) | 136,552 | 2.3 / 1045.3 | 415 / 479 / 539 | 466 / 533 / 595 |
| Robot B | 4.03 (0.02) | 163,722 | 3.1 / 1114.7 | 340 / 375 / 413 | 390 / 429 / 467 |
| Robot Ryzen | 1.82 (0.03) | 74,147 | 2.5 / 1811.5 | 911 / 1510 / 1801 | 956 / 1557 / 1847 |
| Robot Ultra | 2.93 (0.68) | 119,295 | 3.7 / 1269.4 | 390 / 461 / 545 | 532 / 607 / 684 |
| Sparse A | 0.65 (0.01) | 159,637 | 3.4 / 837.6 | 172 / 345 / 350 | 175 / 347 / 352 |
| Sparse B | 0.62 (0.03) | 151,149 | 3.4 / 783.5 | 176 / 347 / 354 | 178 / 350 / 357 |
| Sparse Ryzen | 0.30 (0.00) | 72,791 | 2.1 / 1509.4 | 427 / 531 / 597 | 430 / 534 / 601 |
| Sparse Ultra | 0.81 (0.09) | 197,216 | 4.2 / 1655.1 | 154 / 178 / 233 | 158 / 182 / 238 |
| Overlap A | 24.67 (7.70) | 501,943 | 2.8 / 727.6 | 19 / 207 | 107 / 286 |
| Overlap B | 25.06 (5.84) | 509,838 | 2.0 / 583.7 | 31 / 177 | 104 / 255 |
| Overlap Ryzen | 23.31 (0.97) | 474,193 | 1.8 / 1461.3 | 21 / 39 | 130 / 161 |
| Overlap Ultra | 12.06 (0.19) | 245,361 | 3.0 / 1117.8 | 173 / 189 | 257 / 278 |
| Million A | 1.66 (0.00) | 12,956,345 | 4.0 / 280.4 | 19 / 20 / 28 | 20 / 20 / 29 |
| Million B | 1.66 (0.00) | 12,944,436 | 2.7 / 276.0 | 19 / 20 / 28 | 20 / 20 / 29 |
| Million Ryzen | 1.98 (0.01) | 15,432,718 | 1.9 / 612.8 | 15 / 17 / 25 | 16 / 18 / 25 |
| Million Ultra | 1.41 (0.05) | 10,995,901 | 2.4 / 855.3 | 21 / 24 / 28 | 23 / 26 / 30 |

## Resources

CPU is process CPU time divided by wall time, in core equivalents.
It excludes work charged to other processes or kernel workers. RSS is
the process high-water mark in MiB. The descriptor count is a snapshot
of `/proc/self/fd` after the pass. Both include the fixture, benchmark
plan, driver code and other readers the harness keeps for interleaving.
An individual reader's [bounds](batches.md#limits) are smaller.

Opens and reads are per-pass counter deltas. A zero open count can
mean all files were already open. Peak is the cumulative maximum
number of outstanding requests seen by that reader, including requests
submitted in a group. It doesn't count individual kernel operations.
The last column compares useful bytes with the Linux process storage
counter in decimal MB. Kernel readahead, cache hits, page rounding and
worker accounting can all affect this counter.

| Run | CPU | MiB / FDs | Opens / reads / peak | Useful / storage MB |
| --- | ---: | ---: | ---: | ---: |
| Images A | 0.66 | 72 / 263 | 2048 / 2048 / 64 | 100.81 / 101.33 |
| Images B | 0.66 | 72 / 263 | 2048 / 2048 / 64 | 100.81 / 101.33 |
| Images Ryzen | 0.62 | 72 / 263 | 2048 / 2048 / 64 | 100.81 / 104.87 |
| Images Ultra | 0.76 | 84 / 263 | 2048 / 2048 / 64 | 100.81 / 101.33 |
| Vision A | 0.54 | 264 / 11 | 0 / 4094 / 64 | 201.32 / 203.42 |
| Vision B | 0.57 | 264 / 11 | 0 / 4094 / 64 | 201.32 / 203.42 |
| Vision Ryzen | 1.25 | 245 / 11 | 0 / 4094 / 64 | 201.32 / 201.33 |
| Vision Ultra | 0.61 | 276 / 11 | 0 / 4094 / 64 | 201.32 / 203.42 |
| Tokens A | 0.93 | 92 / 11 | 0 / 16382 / 128 | 50.34 / 50.34 |
| Tokens B | 0.92 | 91 / 11 | 0 / 16382 / 128 | 50.34 / 50.34 |
| Tokens Ryzen | 0.81 | 92 / 10 | 4 / 16382 / 128 | 50.34 / 50.34 |
| Tokens Ultra | 0.87 | 106 / 11 | 0 / 16382 / 128 | 50.34 / 50.34 |
| Robot A | 0.39 | 63 / 23 | 0 / 8192 / 64 | 201.46 / 202.38 |
| Robot B | 0.46 | 63 / 23 | 0 / 8192 / 64 | 201.46 / 202.38 |
| Robot Ryzen | 1.28 | 48 / 23 | 0 / 8192 / 64 | 201.46 / 201.46 |
| Robot Ultra | 0.47 | 74 / 23 | 0 / 8192 / 64 | 201.46 / 202.38 |
| Sparse A | 0.31 | 313 / 11 | 0 / 4096 / 32 | 16.78 / 18.87 |
| Sparse B | 0.31 | 313 / 11 | 0 / 4096 / 32 | 16.78 / 18.87 |
| Sparse Ryzen | 0.55 | 312 / 11 | 0 / 4096 / 32 | 16.78 / 33.55 |
| Sparse Ultra | 0.25 | 328 / 11 | 0 / 4096 / 32 | 16.78 / 18.87 |
| Overlap A | 3.07 | 427 / 10 | 0 / 4094 / 64 | 201.32 / 0.00 |
| Overlap B | 3.39 | 426 / 10 | 0 / 4094 / 64 | 201.32 / 0.00 |
| Overlap Ryzen | 4.09 | 427 / 10 | 0 / 4094 / 64 | 201.32 / 0.00 |
| Overlap Ultra | 1.00 | 624 / 9 | 0 / 4094 / 0 | 201.32 / 0.00 |
| Million A | 1.00 | 492 / 9 | 0 / 1048575 / 0 | 134.22 / 0.00 |
| Million B | 1.00 | 491 / 9 | 0 / 1048575 / 0 | 134.22 / 0.00 |
| Million Ryzen | 1.00 | 492 / 9 | 0 / 1048575 / 0 | 134.22 / 0.00 |
| Million Ultra | 1.00 | 500 / 9 | 0 / 1048575 / 0 | 134.22 / 0.00 |

A separate streaming check generated only the next 256 requests at
a time. It walked 1,048,576 records with an odd stride, first checking
every byte, boundary and identity. The next seven passes included request
generation and checksumming. The reader retained one slot with space
for 256 boundaries. Its region reference count returned to one.
The following rates include request generation in millions of records/s.

| A | B | Ryzen | Ultra |
| ---: | ---: | ---: | ---: |
| 13.77 | 13.77 | 15.13 | 10.23 |

The regular benchmark retains the permutation
to replay it across methods, so its process RSS also includes that plan.

## Processor placement

On the Core Ultra system two cold runs could differ by more than 2×
while using the same read path. To isolate this, we restricted only the
test child with `taskset` and checked the CPU at each end of the timed
region. An 11-pass control used 2,048 cold shuffled variable files,
64 KiB maximum, batches of 64. Each reader produced the same bytes.
The first number is auto and the second is explicit direct, in GB/s.

| Affinity in this experiment | Depth 16 | 32 | 64 | 128 |
| --- | ---: | ---: | ---: | ---: |
| Six performance cores | 1.77 / 1.77 | 1.95 / 1.94 | 2.08 / 2.06 | 2.04 / 2.05 |
| Eight efficiency cores | 3.26 / 3.29 | 3.98 / 3.97 | 4.69 / 4.66 | 4.68 / 4.61 |

In another 49 unrestricted passes at depth 128, the medians were
3.75 / 2.11. Across the unrestricted depth sweep and repeat, grouping
by the same start and end core class gave 2.05 / 2.07 for performance
cores and 4.60 / 4.59 for efficiency cores. We did not measure placement
between those two samples. This is a scheduling sensitivity on this
system, with no universal ranking implied by the core labels. Do not
copy CPU masks to a different machine.

## Source and precompiled consumers

We precompiled both packages on A, transferred the same files to the
other machines, checked their hashes and compiled each consumer there.
A separate local test built and installed both conda packages in an
empty consumer project without source imports.

```sh
mkdir -p build/portable
pixi run --locked mojo precompile deps/io_uring/io_uring -o build/portable/io_uring.mojoc
pixi run --locked mojo precompile -I build/portable src/flywheel -o build/portable/flywheel.mojoc
pixi run --locked mojo build --target-accelerator=none -O3 -I src -I deps/io_uring examples/bench_batches.mojo -o build/source-batches
pixi run --locked mojo build --target-accelerator=none -O3 -I build/portable examples/bench_batches.mojo -o build/package-batches
```

Run each with the following arguments in source, package, package,
source order. Each cell gives median source / package throughput and
the two interquartile ranges in parentheses, in GB/s. Each median pools
both blocks.

| Arguments after directory | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| `tokens 8192 4096 128 9 shuffle warm` | 14.40/14.96 (1.77/1.06) | 13.72/14.91 (0.98/1.13) | 11.69/11.57 (1.64/0.80) | 10.63/10.93 (3.89/0.25) |
| `images 2048 65536 64 7 shuffle warm` | 10.55/11.36 (3.23/3.31) | 11.14/9.87 (2.51/2.00) | 8.53/6.85 (0.90/2.51) | 7.70/7.32 (1.87/2.00) |
| `vision 4096 65536 64 5 shuffle cold` | 4.87/5.04 (0.24/0.05) | 4.91/4.96 (0.04/0.04) | 1.68/1.81 (0.02/0.04) | 4.61/4.23 (0.45/1.27) |

The checksum consumer widened 16 bytes into 16 lanes of UInt32 on
the Threadrippers and eight on Ryzen and Ultra. Both builds showed
the same widths in LLVM IR and `vpmovzxbd` with ZMM or YMM registers
respectively. This checks consumer specialization. The engine's topology
query remained a runtime call to `KGEN_CompilerRT_NumPerformanceCores`
in both forms. Limiting the child to one core changed the observed core
counts to one.

| Machine | Source s | Package s | Executable bytes |
| --- | ---: | ---: | ---: |
| A | 3.932 | 3.567 | 400,328 |
| B | 3.916 | 3.582 | 400,328 |
| Ryzen | 5.553 | 4.931 | 400,696 |
| Ultra | 7.758 | 6.886 | 404,792 |

Those are single compile timings in existing environments. They
exclude dependency installation and precompiling the packages. Equal
executable sizes and matching hot instructions don't establish byte
identity. The binaries differed. Variance across runs, especially on
Ultra, can also exceed the difference between builds.

## When the kernel refuses a queue

A separate Linux worker with eight CPU threads, 32 GiB of RAM and
overlay storage denied io_uring setup with EPERM. The required queue
reported the error. Auto fell back to positioned reads. On a cold
shuffled workload it could still use bounded `POSIX_FADV_WILLNEED`
hints. Sending one hint per request also slowed down sequential scans.

We measured seven cold passes of each workload on that worker. The
first column of rates predates the scan check in `2447975`. The other
two use `0e4da1f`. They measure useful GB/s on this overlay filesystem.
The physical backing device was unknown.

| Layout and order | Auto before | Auto after | Explicit pread |
| --- | ---: | ---: | ---: |
| Packed 4 KiB, sequential | 1.74 | 4.58 | 4.60 |
| Robot 32 KiB, sequential | 1.43 | 3.70 | 3.66 |
| Robot 32 KiB, shuffled | 2.85 | 2.84 | 0.53 |

Looking for a single nearby return to the first shard also suppressed
some useful hints after a shuffle. The reader now examines up to two
returns to that shard. In these runs the sequential robot pass issued
zero hints and the shuffled pass issued 2,048.

```sh
build/batches build packed 8192 4096 128 7 seq cold
build/batches build robot 2048 32768 32 7 seq cold
build/batches build robot 2048 32768 32 7 shuffle cold
```

Running the same commands with a working ring measures a different
policy. The benchmark reports unavailable methods and keeps the
remaining controls.
