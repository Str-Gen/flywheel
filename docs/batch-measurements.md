# Batch measurement notes

Read [the four-host comparison](batch-results.md) for the machines,
layouts, methods and commands. The startup, latency and resource tables
use those runs. Additional tests below separate first use, method
selection and CPU placement.

## Startup

These are individual first observations, in **µs**, after the benchmark
checked its fixtures with other readers. Each pair shows reader setup /
first completed batch, including checksum in the latter.
Reader setup includes moving a fresh catalogue into the reader after
copying the benchmark paths. Staging, opening files and any deferred
queue construction happen on demand. Tiny figures are sensitive to
allocator, scheduling and clock noise.

| Fixture | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| loose warm | 1.3 / 11.9 | 1.5 / 10.1 | 1.3 / 27.6 | 5.4 / 378.5 |
| packed warm | 0.5 / 12.8 | 0.5 / 8.6 | 1.0 / 21.3 | 3.0 / 44.4 |
| vision warm | 1.2 / 99.8 | 1.7 / 108.5 | 1.4 / 269.3 | 3.4 / 318.7 |
| vision cold | 1.1 / 230.7 | 1.0 / 345.3 | 1.4 / 2988.3 | 1.5 / 291.1 |

The first two cases use four 4 KiB samples in one call. The other two
use 32 variable records up to 64 KiB in groups of eight. The first group
pays for any deferred setup. The benchmark checks the whole fixture
even in the rows that report only the first group.
To reproduce the first and last rows, run

```sh
pixi run --locked build-batches
build/batches build loose 4 4096 4 15 seq warm
build/batches build vision 32 65536 8 9 shuffle cold
```

### A reader in a new process

The [first-use benchmark](batches.md#first-use-in-a-fresh-process)
from `6302b70` times the reader before verification. With 64 warm
files on A, the first pass took
16.4 ms of wall time but just 0.15 ms of process CPU time. In all 16
launches the Linux descriptor table grew from 64 to 128 entries. On
Ryzen it started and stayed at 256. All four hosts recorded zero
storage reads during these passes.

Each cell gives the median **first / third pass in ms**, including the
checksum and excluding reader construction. We ran 16 fresh processes
per case, eight compiled from source and eight from the same precompiled
packages, in repeating source, package, package, source order. The
first-pass interquartile ranges for 64 files with the default limit
were 3.15, 6.59, 0.01 and 13.77 ms respectively.

| Files × KiB / group | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| 4 × 4 / 4 | 0.020 / 0.001 | 0.019 / 0.001 | 0.036 / 0.003 | 0.475 / 0.009 |
| 64 × 4 / 64 | 16.408 / 0.048 | 15.400 / 0.044 | 0.284 / 0.046 | 27.630 / 0.053 |
| 64 × 4 / 64, cap 32 | 0.137 / 0.066 | 0.128 / 0.065 | 0.296 / 0.176 | 0.784 / 0.232 |
| 65 × 4 / 8 | 13.629 / 0.121 | 15.362 / 0.123 | 0.206 / 0.185 | 26.580 / 0.141 |
| 1,024 × 4 / 32 | 14.130 / 0.993 | 16.666 / 0.969 | 3.352 / 2.810 | 31.208 / 2.625 |
| 1,024 × 4 / 32, cap 32 | 1.502 / 1.082 | 1.637 / 1.169 | 3.297 / 2.792 | 2.981 / 1.398 |
| 1,024 × 64 / 64, callback | 20.068 / 5.863 | 19.848 / 6.584 | 10.804 / 6.515 | 37.221 / 9.909 |
| 1,024 × 64 / 64, callback, cap 32 | 11.081 / 7.707 | 11.790 / 10.393 | 11.550 / 7.515 | 8.149 / 6.850 |

Separate traces placed long opens at descriptors 64, 128 and 256
on A, B and Ultra. Opening then closing 300 temporary descriptors first
moved these stalls out of the reader. A process can pay for growing
its descriptor table regardless of read method.

If the process reads a small file set just once, try `max_open=32`.
This kept the table at 64 entries on A, B and Ultra. In the 64-file
test the default opened no files on pass three. A limit of 32 required
64 more opens. In a separate 15-pass comparison on A with the table
already expanded, even reducing the limit from 64 to 60 cut throughput
from 11.87 to 4.52 GB/s. A smaller cache can also force a queued batch
to drain early.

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
| Images A | 4.53 (0.11) | 92,074 | 15.4 / 1589.8 | 605 / 724 | 664 / 793 |
| Images B | 4.71 (0.17) | 95,599 | 60.0 / 1416.4 | 599 / 697 | 658 / 758 |
| Images Ryzen | 1.58 (0.01) | 32,150 | 32.7 / 3001.3 | 1900 / 2131 | 1992 / 2219 |
| Images Ultra | 4.55 (2.29) | 92,479 | 48.5 / 2237.7 | 561 / 921 | 665 / 1059 |
| Vision A | 5.03 (0.04) | 102,249 | 3.4 / 1444.3 | 555 / 644 | 614 / 710 |
| Vision B | 5.00 (0.02) | 101,757 | 3.0 / 1526.1 | 570 / 625 | 629 / 686 |
| Vision Ryzen | 2.06 (0.03) | 41,821 | 2.0 / 2293.0 | 1760 / 2456 | 1847 / 2572 |
| Vision Ultra | 4.67 (0.07) | 95,075 | 4.0 / 1343.9 | 563 / 679 | 670 / 807 |
| Tokens A | 1.73 (0.17) | 563,158 | 2.6 / 551.6 | 222 / 341 / 428 | 230 / 348 / 435 |
| Tokens B | 1.75 (0.20) | 568,186 | 2.9 / 570.1 | 212 / 354 / 421 | 219 / 361 / 430 |
| Tokens Ryzen | 1.51 (0.05) | 490,302 | 2.0 / 1247.5 | 32 / 1249 / 1425 | 41 / 1260 / 1437 |
| Tokens Ultra | 1.51 (0.24) | 491,499 | 3.5 / 599.4 | 247 / 355 / 410 | 260 / 369 / 424 |
| Robot A | 3.98 (0.04) | 161,767 | 2.6 / 1162.0 | 343 / 381 / 410 | 393 / 435 / 468 |
| Robot B | 4.00 (0.02) | 162,706 | 2.7 / 1136.3 | 342 / 382 / 413 | 391 / 433 / 465 |
| Robot Ryzen | 1.76 (0.02) | 71,421 | 2.8 / 1324.4 | 942 / 1532 / 1866 | 992 / 1575 / 1912 |
| Robot Ultra | 3.65 (0.24) | 148,478 | 4.2 / 1263.5 | 358 / 462 / 494 | 425 / 530 / 558 |
| Sparse A | 0.66 (0.01) | 160,455 | 3.5 / 839.5 | 173 / 345 / 348 | 175 / 348 / 350 |
| Sparse B | 0.62 (0.02) | 151,714 | 3.8 / 947.7 | 176 / 349 / 364 | 179 / 351 / 369 |
| Sparse Ryzen | 0.31 (0.00) | 76,664 | 2.0 / 1334.3 | 411 / 499 / 555 | 415 / 503 / 558 |
| Sparse Ultra | 0.76 (0.13) | 185,720 | 2.9 / 1555.4 | 156 / 161 / 230 | 161 / 165 / 234 |
| Overlap A | 25.71 (5.05) | 523,015 | 2.7 / 1034.8 | 27 / 123 | 103 / 214 |
| Overlap B | 25.15 (8.88) | 511,627 | 3.3 / 821.6 | 20 / 123 | 97 / 206 |
| Overlap Ryzen | 22.64 (1.00) | 460,717 | 2.5 / 754.9 | 21 / 47 | 128 / 162 |
| Overlap Ultra | 12.04 (0.64) | 244,990 | 4.4 / 1437.4 | 174 / 186 | 258 / 281 |
| Million A | 2.26 (0.01) | 17,618,172 | 3.1 / 293.9 | 14 / 15 / 17 | 14 / 15 / 17 |
| Million B | 2.26 (0.00) | 17,650,729 | 3.1 / 282.5 | 14 / 14 / 16 | 14 / 15 / 17 |
| Million Ryzen | 2.05 (0.02) | 16,027,926 | 2.0 / 626.2 | 15 / 16 / 20 | 16 / 17 / 21 |
| Million Ultra | 1.75 (0.04) | 13,697,538 | 2.5 / 808.3 | 17 / 18 / 22 | 19 / 20 / 24 |

## Resources

CPU is process CPU time divided by wall time, in core equivalents.
It excludes work charged to other processes or kernel workers. RSS is
the process high-water mark in MiB. The descriptor count is a snapshot
of `/proc/self/fd` after the pass. Both include the fixture, benchmark
plan, driver code and other readers the harness keeps for interleaving.
See the [bounds for an individual reader](batches.md#limits).

Opens and reads are per-pass counter deltas. A zero open count can
mean all files were already open. Peak is the cumulative maximum
number of outstanding requests seen by that reader, including requests
submitted in a group. It doesn't count individual kernel operations.
The last column compares useful bytes with the Linux process storage
counter in decimal MB. Kernel readahead, cache hits, page rounding and
worker accounting can all affect this counter.

| Run | CPU | MiB / FDs | Opens / reads / peak | Useful / storage MB |
| --- | ---: | ---: | ---: | ---: |
| Images A | 0.67 | 72 / 263 | 2048 / 2048 / 64 | 100.81 / 101.33 |
| Images B | 0.66 | 72 / 263 | 2048 / 2048 / 64 | 100.81 / 101.33 |
| Images Ryzen | 0.61 | 71 / 263 | 2048 / 2048 / 64 | 100.81 / 104.87 |
| Images Ultra | 0.76 | 84 / 263 | 2048 / 2048 / 64 | 100.81 / 101.33 |
| Vision A | 0.56 | 264 / 11 | 0 / 4094 / 64 | 201.32 / 203.42 |
| Vision B | 0.58 | 264 / 11 | 0 / 4094 / 64 | 201.32 / 203.42 |
| Vision Ryzen | 1.25 | 245 / 11 | 0 / 4094 / 64 | 201.32 / 201.33 |
| Vision Ultra | 0.58 | 276 / 11 | 0 / 4094 / 64 | 201.32 / 203.42 |
| Tokens A | 0.91 | 91 / 11 | 0 / 16382 / 128 | 50.34 / 50.34 |
| Tokens B | 0.92 | 92 / 11 | 0 / 16382 / 128 | 50.34 / 50.34 |
| Tokens Ryzen | 1.73 | 93 / 10 | 4 / 16382 / 128 | 50.34 / 50.34 |
| Tokens Ultra | 0.87 | 106 / 11 | 0 / 16382 / 128 | 50.34 / 50.34 |
| Robot A | 0.46 | 63 / 23 | 0 / 8192 / 64 | 201.46 / 202.38 |
| Robot B | 0.45 | 63 / 23 | 0 / 8192 / 64 | 201.46 / 202.38 |
| Robot Ryzen | 1.26 | 48 / 23 | 0 / 8192 / 64 | 201.46 / 201.46 |
| Robot Ultra | 0.28 | 74 / 23 | 0 / 8192 / 64 | 201.46 / 202.38 |
| Sparse A | 0.31 | 313 / 11 | 0 / 4096 / 32 | 16.78 / 18.87 |
| Sparse B | 0.31 | 313 / 11 | 0 / 4096 / 32 | 16.78 / 18.87 |
| Sparse Ryzen | 0.67 | 312 / 11 | 0 / 4096 / 32 | 16.78 / 33.55 |
| Sparse Ultra | 0.30 | 328 / 11 | 0 / 4096 / 32 | 16.78 / 18.87 |
| Overlap A | 3.35 | 426 / 10 | 0 / 4094 / 64 | 201.32 / 0.00 |
| Overlap B | 3.47 | 427 / 10 | 0 / 4094 / 64 | 201.32 / 0.00 |
| Overlap Ryzen | 4.26 | 427 / 10 | 0 / 4094 / 64 | 201.32 / 0.00 |
| Overlap Ultra | 1.00 | 624 / 9 | 0 / 4094 / 0 | 201.32 / 0.00 |
| Million A | 1.00 | 492 / 9 | 0 / 1048575 / 0 | 134.22 / 0.00 |
| Million B | 1.00 | 492 / 9 | 0 / 1048575 / 0 | 134.22 / 0.00 |
| Million Ryzen | 1.00 | 490 / 9 | 0 / 1048575 / 0 | 134.22 / 0.00 |
| Million Ultra | 1.00 | 500 / 9 | 0 / 1048575 / 0 | 134.22 / 0.00 |

A separate streaming check generated only the next 256 requests at
a time. It walked 1,048,576 records with an odd stride, first checking
every byte, boundary and identity. The next seven passes included request
generation and checksumming. The reader retained one slot with space
for 256 boundaries. Its region reference count returned to one.
The following rates include request generation in millions of records/s.

| A | B | Ryzen | Ultra |
| ---: | ---: | ---: | ---: |
| 19.26 | 19.37 | 14.32 | 11.27 |

The regular benchmark retains the permutation
to replay it across methods, so its process RSS also includes that plan.

## Warm method selection

A short comparison can choose the wrong method for the rest of the
reader's life. On A, one nine-pass robot callback run switched to
pread and delivered 11.44 GB/s against 24.22 with the buffered queue.
To measure how often this happens, we launched 12 new processes per
case and host, rotating the order of cases. Each process interleaved
methods on one fixture and reused its readers across passes.

The shuffled image and robot cases use `--overlap` in groups of 64.
There are 4,096 image files up to 64 KiB, or 8,192 records up to
32 KiB across four robot streams. Sparse reads take 4 KiB from each
of 4,096 records of 128 KiB, in groups of 32 without overlap. Values
are medians of the 12 process medians, in GB/s, for **auto / buffered
queue / pread**. Parentheses count how many processes ended on pread.
The others ended on the buffered queue.

| Layout, passes | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| images, 9 | 14.93 / 14.74 / 9.23 (1) | 14.63 / 14.68 / 8.78 (0) | 9.82 / 9.87 / 7.25 (0) | 7.75 / 5.60 / 7.79 (12) |
| images, 19 | 15.51 / 15.77 / 9.40 (0) | 15.67 / 15.70 / 9.02 (0) | 9.96 / 10.12 / 7.24 (0) | 7.78 / 5.48 / 7.79 (12) |
| robot, 9 | 26.05 / 26.20 / 11.43 (0) | 25.28 / 25.26 / 10.85 (0) | 18.22 / 19.05 / 10.63 (0) | 9.83 / 6.72 / 9.74 (12) |
| robot, 19 | 25.24 / 25.78 / 11.55 (0) | 25.90 / 26.18 / 11.09 (0) | 19.63 / 19.69 / 10.49 (0) | 9.93 / 6.87 / 9.84 (12) |
| sparse, 9 | 8.63 / 7.76 / 9.44 (11) | 8.51 / 7.78 / 9.20 (11) | 4.95 / 5.00 / 4.29 (1) | 3.36 / 2.99 / 3.41 (12) |
| sparse, 29 | 8.73 / 7.95 / 9.15 (11) | 8.76 / 8.07 / 9.22 (10) | 4.88 / 4.94 / 4.41 (1) | 3.37 / 3.00 / 3.42 (12) |

For nine image passes, auto ended on pread once in 24 launches on the
two Threadrippers. For nine robot passes, all 24 chose the queue. Even
with the same final method, auto can spend more time on startup.
Summing elapsed times within each process, then comparing auto with
the fastest explicit total, gave median ratios of 1.008 on A and
1.058 on B for the robot case. On Ultra the available worker budget
kept these trials on pread. Its explicit queue was slower in every row.

```sh
build/batches build images 4096 65536 64 9 shuffle warm --overlap
build/batches build robot 8192 32768 64 9 shuffle warm --overlap
build/batches build sparse 4096 131072 32 29 shuffle warm
```

## Processor placement

The Core Ultra system can give very different results for the same
method. We compared unrestricted execution with child processes limited
by `taskset` to the six performance cores or the eight efficiency cores.
We read the CPU masks from `/sys/bus/event_source/devices/cpu_core/cpus`
and `cpu_atom/cpus`. On this host the masks were 0–5 and 6–13. Each
timed pass started and ended inside its assigned mask. Those two samples
do not establish where the caller ran between them or where kernel
workers ran. Flywheel leaves the caller's affinity alone.

Each cell compares **auto / explicit direct** in useful GB/s. The two
short vision cases and the last three rows use `--reopen`. The last
three also use `--overlap`, with `--histogram` on the rows marked
“bins”. All are shuffled unless marked sequential.

| Cold records × KiB / group | Trials | Auto ended on | Unrestricted | Six P cores | Eight E cores |
| --- | ---: | ---: | ---: | ---: | ---: |
| Images 2,048 × 64 / 64 | 19 | direct | 2.25 / 2.16 | 2.13 / 2.16 | 4.65 / 4.69 |
| Robot 8,192 × 32 / 64 | 19 | direct | 3.46 / 3.60 | 3.01 / 3.23 | 3.70 / 3.71 |
| Packed 4,096 × 4 / 64 | 21 | direct | 2.00 / 2.18 | 1.68 / 2.09 | 2.16 / 2.19 |
| Vision 4,096 × 64 / 64, seq | 19 | direct | 5.67 / 5.67 | 6.16 / 5.65 | 7.35 / 7.38 |
| Tokens 16,384 × 4 / 128 | 19 | uring | 1.57 / 1.60 | 1.60 / 1.66 | 1.56 / 1.62 |
| Vision 32 × 64 / 8 | 29 | pread | 3.25 / 1.86 | 3.30 / 1.94 | 2.79 / 1.50 |
| Vision 128 × 32 / 8 | 19 | pread | 1.20 / 1.14 | 1.22 / 1.13 | 1.46 / 1.22 |
| Loose 4,096 × 4 / 64 | 19 | pread | 1.05 / 1.06 | 0.58 / 0.73 | 1.07 / 1.10 |
| Images 1,537 × 4 / 63, bins | 17 | pread | 0.62 / 0.69 | 0.32 / 0.37 | 0.66 / 0.70 |
| Loose 2,048 × 4 / 64, bins | 17 | pread | 0.76 / 0.92 | 0.40 / 0.47 | 0.80 / 0.97 |
| Loose 2,048 × 4 / 32 | 17 | pread | 0.67 / 0.60 | 0.62 / 0.57 | 1.03 / 0.87 |

For images, the placement effect was larger than the difference
between methods. The shuffled packed row still showed a gap on the
performance cores. Two additional launches per mask, alternating
which mask ran first, gave 1.53 / 1.57 GB/s there and 2.15 / 2.17
on the efficiency cores. For 4 KiB loose files in groups of 64 with
a histogram, direct continued to win at 0.40 / 0.46 and 0.81 / 0.96.
It took longer to return the first group. In the 17-pass comparison
the unrestricted first groups took 564 / 1,160 µs. A forced direct
reader also gives up cache reuse on a second pass.

## Warm GPU scans

The first Ryzen scan of a cached 256 MiB file reached 17.07 GB/s
with auto and 19.72 GB/s with four requested pread workers. In two
more 21-trial comparisons the rates were 17.36 / 18.91 and
17.53 / 19.36. The default requested six workers. The other methods
in the scan benchmark also ran cold, and each left the same file in
a different state.

To test how much the previous scan mattered, we ran the
[matched comparison](batches.md#matching-the-preceding-scan) with
`bench_scan_order.mojo` from `9948388`. The library and fixtures
were unchanged. Each trial paired every preceding cold method with
each of three warm methods, including the same method twice. Each
warm reader started after a CPU checksum through a mapping. All
timed warm passes recorded zero storage reads.

Cells give median GB/s for **auto / pread with four workers / pread
with six workers**. The first three rate columns cover 18 fresh warm
readers per combination. The last covers 54 additional scans through
those readers on Ryzen. A p followed by a number denotes pread with
that many requested workers.

| Cold method | A | B | Ryzen | Ryzen rescans |
| --- | ---: | ---: | ---: | ---: |
| direct | 23.97 / 23.31 / 24.00 | 23.80 / 23.23 / 23.63 | 18.08 / 18.35 / 17.99 | 21.30 / 21.67 / 21.40 |
| uring | 23.68 / 23.02 / 23.69 | 23.60 / 22.58 / 23.40 | 19.71 / 19.66 / 19.71 | 21.28 / 21.56 / 21.40 |
| p1 | 24.09 / 23.25 / 23.81 | 23.44 / 22.83 / 23.48 | 19.68 / 19.99 / 19.79 | 21.28 / 21.43 / 21.35 |
| p4 | 23.85 / 23.12 / 23.86 | 23.64 / 22.84 / 23.95 | 15.91 / 15.71 / 16.31 | 18.13 / 17.61 / 18.27 |
| p6 | 23.85 / 23.17 / 23.80 | 23.69 / 22.75 / 23.62 | 15.79 / 15.78 / 16.11 | 18.29 / 17.42 / 18.11 |
| p8 | 23.76 / 23.03 / 23.78 | 23.80 / 22.89 / 23.55 | 16.02 / 15.91 / 16.02 | 18.43 / 17.75 / 18.39 |

On Ryzen, matching the preceding method brought the four-worker
advantage on the first scan below 2% in every row. The largest
differences were between rows. After a cold parallel pread, even the
rescans were slower. In the original rotation, each method had to
follow a *different* method, so the four-worker case never followed
itself. The test identifies an order effect without isolating its
kernel or hardware cause. On A and B the six-worker default was
consistently faster than four under these conditions.

## Source and precompiled consumers

We precompiled both packages on A, transferred the same files to the
other machines, checked their hashes and compiled each consumer there.
We also tested the other direction. We built both conda packages on
Ryzen and installed them in fresh consumer projects on all four hosts.
The installed `.mojoc` files matched the extracted payloads byte for byte,
including after a second clean build. We traced the compiler while
building the large-offset test and, on each GPU host, the JEPA
replica program. It opened both installed packages. Attempts to open
the libraries' source files returned `ENOENT`.

All four installations passed the CPU checks, including 18 expected
compile failures and a sparse file crossing 4 GiB. Each GPU host ran
all ten README examples and 98 timed JEPA comparisons across 27
configurations with the installed libraries. Every printed final loss
matched the corresponding run using the readers precompiled on A.
The replica comparisons here used two contexts on one GPU.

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
| `tokens 8192 4096 128 9 shuffle warm` | 14.99/15.28 (1.67/1.06) | 15.07/14.65 (2.54/1.14) | 13.03/13.03 (1.52/0.64) | 11.10/11.06 (0.38/0.21) |
| `images 2048 65536 64 7 shuffle warm` | 10.49/10.19 (2.53/2.18) | 11.90/10.55 (1.39/1.97) | 8.24/8.22 (1.99/1.38) | 7.83/7.90 (1.69/0.77) |
| `vision 4096 65536 64 5 shuffle cold` | 5.03/4.98 (0.03/0.08) | 5.03/4.99 (0.02/0.03) | 1.77/1.94 (0.18/0.19) | 3.89/3.89 (1.21/1.22) |

A further six launches per build and host repeated the image and
vision rows, interleaving the two builds. On B, images reached
10.78 / 10.37 GB/s with interquartile ranges of 3.22 / 2.58.
On Ryzen, vision reached 2.05 / 1.75 with ranges of 0.37 / 0.35.
The same processes measured 2.06 / 1.75 using explicit buffered
queues. The difference between processes also affected the control.

The checksum consumer widened 16 bytes into 16 lanes of UInt32 on
the Threadrippers and eight on Ryzen and Ultra. Both builds showed
the same widths in LLVM IR and `vpmovzxbd` with ZMM or YMM registers
respectively. This checks consumer specialization. Both builds retained calls to
`KGEN_CompilerRT_NumPhysicalCores` and
`KGEN_CompilerRT_AsyncRT_ParallelismLevel`. A separate test of
the warm batch policy found the same core counts and worker limits
in both builds. With a single CPU available, the policy saw a budget
of one on each host. With unrestricted affinity the runtime reported
16 physical cores and parallelism of 32 on A, B and Ryzen. Ultra
reported 16 and six respectively. There the warm comparison stayed
off because the worker limit was below half the physical core count.

| Machine | Source s | Package s | Source bytes | Package bytes |
| --- | ---: | ---: | ---: | ---: |
| A | 4.292 | 3.859 | 463,440 | 463,440 |
| B | 4.332 | 3.844 | 463,440 | 463,440 |
| Ryzen | 6.128 | 5.270 | 463,808 | 463,808 |
| Ultra | 8.520 | 7.383 | 467,904 | 467,904 |

Those are single compile timings in existing environments. They
exclude dependency installation and precompiling the packages. Equal
executable sizes and matching hot instructions don't establish byte
identity. The binaries differed. Variance across runs, especially on
Ultra, can also exceed the difference between builds.

### Check a local Conda installation

On a Linux host that permits io_uring and direct reads, run
`pixi run --locked -e packaging conda-build` in the Flywheel checkout.
The recipe tests require both modes. We built both packages locally
and took the two `.conda` files from `build/conda/linux-64`.

On the destination Linux x86-64 host, use a system C compiler and a
shell without source import overrides. Start in a fresh directory
containing `examples/batches.mojo` copied as `batches.mojo` and a
`packages` subdirectory containing only the two package files.

```sh
pixi init -c https://conda.modular.com/max -c conda-forge
pixi add "$PWD"/packages/*.conda
pixi run --locked mojo run --target-accelerator=none batches.mojo pixi.toml pixi.lock
```

The first line of program output gives two samples and the combined
size of the manifest and lock. Pixi 0.85 records local file URLs, so
add the packages on the destination host.

We also installed the packages built on Ryzen on a worker with two
RTX PRO 4500s. The worker had neither library's source tree. The
installed modules matched the four-host checks byte for byte. Both
devices passed the positioned feed tests with one, two and three
registered slots under the `pread` fallback. The
[split-file example](benchmarks.md#feeding-multiple-accelerators)
matched the independent checksum for 192 MiB plus 983 bytes, including
two-device reads with 262,168 bytes of lookahead and both pinned and
shared transfers.

## When the kernel refuses a queue

A separate Linux worker with eight CPU threads, 32 GiB of RAM and
overlay storage denied io_uring setup with EPERM. Both required queue
modes reported the error. The automatic reader could still hint cold
ranges with `POSIX_FADV_WILLNEED` and map hot shards. This was the
same Flywheel build as the four-host comparison. The backing storage
of the overlay was unknown.

Rates are medians in useful GB/s. The last three columns count
accepted hints, the lengths passed to those hints and the process
storage bytes for auto. Use those last two counters separately.
Overlapping ranges can be hinted more than once, and the kernel can
ignore advice.

| Layout · count · KiB · group · order | Cache | Passes | Ended on | Auto | pread | mmap | Hints | Hint MB | Read MB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| robot 2048 32 32 seq | cold | 7 | pread | 1.67 | 1.67 | 1.03 | 0 | 0.00 | 50.36 |
| robot 2048 32 32 shuffle | cold | 7 | pread | 1.31 | 0.33 | 0.51 | 2,048 | 50.36 | 50.35 |
| packed 8192 4 128 seq | cold | 7 | pread | 1.39 | 1.39 | 1.49 | 0 | 0.00 | 33.55 |
| tokens 8192 4 128 shuffle | cold | 7 | pread | 0.70 | 0.13 | 0.55 | 8,192 | 25.17 | 25.17 |
| vision 2048 64 64 shuffle | cold | 7 | pread | 1.52 | 0.43 | 0.73 | 2,048 | 100.81 | 100.81 |
| images 2048 64 64 shuffle | cold | 7 | pread | 1.29 | 0.35 | 0.32 | 2,048 | 100.81 | 104.87 |
| loose 2048 4 32 shuffle | cold | 7 | pread | 0.40 | 0.06 | 0.05 | 2,048 | 8.39 | 8.39 |
| tokens 8192 4 128 shuffle | warm | 7 | mmap | 6.88 | 2.36 | 6.80 | 0 | 0.00 | 0.00 |
| vision 4096 64 64 shuffle callback | warm | 9 | mmap | 6.33 | 4.31 | 6.33 | 0 | 0.00 | 0.00 |
| tokens 16384 8 64 stride first 64 | cold | 5 | pread | 0.52 | 0.07 | 0.03 | 64 | 0.40 | 0.66 |

The sequential robot pass issued no hints and matched pread. On
shuffled data the hints let the kernel work on several independent
ranges before the corresponding reads. To repeat three of the cases
on a Linux worker with these restrictions, use the commands below.
On a host with a working ring they test a different policy.

```sh
build/batches build robot 2048 32768 32 7 seq cold
build/batches build robot 2048 32768 32 7 shuffle cold
build/batches build vision 4096 65536 64 9 shuffle warm --overlap
```
