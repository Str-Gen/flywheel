# Batch throughput and latency

For a single sequential scan, start with `FileWindows`. For a known
group of records, use `BatchReader.read`. When you know several groups
ahead, `for_each` lets the reader overlap the next one with your callback.
On machine A, the warm indexed image workload reached 16.96 GB/s
with `read` and 24.67 GB/s with `for_each`, including the same checksum.

The four-host batch and scan tables use Flywheel `afb5f12`, io_uring
`64aeba9` (v0.3.0) and Mojo 1.3.0 (`421b1046`) on Linux. The transfer
controls and before-and-after experiments were run separately. See
[how to run the benchmarks](batches.md#reproduce-the-synthetic-cpu-benchmark)
and [where the bytes go](batch-storage.md).

## Machines and controls

| Machine | CPU | Storage under the fixture | GPU |
| --- | --- | --- | --- |
| A | Threadripper PRO 9955WX | P510 NVMe, ext3 | RTX 5080 |
| B | Threadripper PRO 9955WX | Separate P510 NVMe, ext3 | RTX 5080 |
| Ryzen | Ryzen 9 5950X | 970 EVO NVMe, encrypted btrfs with compression | RTX 5090 |
| Ultra | Core Ultra 7 255H | 9100 PRO NVMe, ext4 | CPU only |

A was the development machine. The other three tested portability.
The machines were shared. No global cache drops or scheduler changes.
Cold trials requested eviction only for the private fixture after fsync.
The [detailed measurements](batch-measurements.md) include Linux
`read_bytes`, CPU time, memory, descriptor counts and latency. They
also explain a large placement effect on the hybrid CPU.

All rates below count useful bytes in decimal GB/s. The following
independent controls put them in context. Scan cells show the default
and fastest explicit method. The method codes are p for pread, u for
buffered io_uring, d for direct I/O and m for mapping. A numeral after
p gives the requested worker count.

| Control | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| Memory checksum | 41.49 | 42.11 | 26.28 | 15.45 |
| Memory copy | 16.74 | 16.98 | 11.36 | 9.79 |
| Registered host to GPU | 56.91 | 56.89 | 27.80 | — |
| Pageable host to GPU | 23.24 | 23.35 | 15.33 | — |
| CPU scan warm | 25.69 / 26.52 u | 24.49 / 24.93 u | 15.91 / 17.71 p4 | 13.06 / 15.08 u |
| CPU scan repeat | 40.00 / 42.92 m | 38.75 / 42.78 m | 26.17 / 30.02 u | 21.66 / 22.21 m |
| CPU scan cold | 10.80 / 10.94 d | 10.28 / 10.39 d | 3.58 / 3.58 d | 12.81 / 12.96 d |
| GPU scan warm | 24.16 / 24.24 p8 | 23.59 / 23.93 p8 | 17.10 / 18.26 p4 | — |
| GPU scan repeat | 25.08 / 25.14 p8 | 24.95 / 25.15 p8 | 18.61 / 19.57 p4 | — |
| GPU scan cold | 10.76 / 10.89 d | 10.78 / 10.90 d | 3.57 / 3.57 d | — |

Memory figures are medians of 11 passes over 256 MiB in a separate
one-thread probe. Each pass changed the source and checked the copy.
The machine can move more bytes when several cores work together.
The device control uses five fresh processes per method, 32 copies of
64 MiB apiece with a final drain. Initial host allocation, registration and
synchronization took 8.01, 8.10 and 17.27 ms respectively. Reusing the
registration matters.

`FileWindows` scan rows use a 256 MiB file and 8 MiB windows. We rotated
methods for seven rounds. Each warm first pass used a fresh reader, then
three more scans reused it. Cold scans had their own readers. Setup,
including registration, is separate from the checksum through final drain.
These are application controls. A cold scan still has to compute its sum.
On hosts without an accelerator, omit the GPU and allocation commands.

For shorter files, queue startup can dominate the first cached pass.
The table shows **auto / mapped / buffered queue** on the CPU, also
with 8 MiB windows. We used nine trials through 64 MiB and seven above.
On A before the change, a separate warm scan at 32 and 64 MiB reached
8.65 and 12.98 GB/s. The first CPU scan can now use a mapping when the
first and middle probes see cached pages, up to 32 windows or 64 MiB,
whichever is smaller.

| MiB | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| 16 | 25.34 / 26.07 / 4.63 | 24.46 / 26.27 / 4.04 | 18.27 / 18.81 / 2.55 | 15.55 / 13.66 / 5.68 |
| 32 | 21.06 / 21.46 / 7.30 | 21.09 / 21.28 / 8.76 | 16.52 / 17.60 / 4.66 | 15.71 / 13.98 / 8.19 |
| 64 | 19.61 / 19.99 / 13.25 | 18.68 / 18.36 / 11.77 | 15.93 / 15.86 / 8.13 | 13.89 / 14.07 / 10.24 |
| 128 | 20.46 / 18.81 / 21.49 | 18.52 / 19.34 / 19.08 | 10.97 / 13.28 / 11.92 | 12.02 / 15.01 / 11.80 |
| 256 | 25.69 / 19.32 / 26.52 | 24.49 / 18.96 / 24.93 | 15.91 / 13.06 / 14.69 | 13.06 / 13.90 / 15.08 |

```sh
pixi run --locked build-allocation
build/allocation registered 16777216 32
build/allocation pageable 16777216 32
pixi run --locked build-scan
build/scan build cpu 256 8 7
build/scan build gpu 256 8 7
```

## Four-host comparison

Each cell shows **default / fastest explicit BatchReader**. The letter
identifies the explicit method. **p** is pread, **u** is buffered io_uring,
**d** is direct I/O and **m** is a source mapping. Warm tests omit direct
I/O because it bypasses the cache. The default sometimes beats every
individual control through read-ahead or by changing methods. Differences
of a few percent can also come from noise.

The first column gives the layout, record count, maximum size in
**KiB**, records per batch and access order. The million
record row uses **128 bytes**. To repeat the first cold image row and
the warm callback run on the same host, use these commands.

```sh
pixi run --locked build-batches
build/batches build images 2048 65536 64 7 shuffle cold
build/batches build vision 4096 65536 64 17 shuffle warm --overlap
```

Each BatchReader method first had to return every byte and sample
boundary in the requested order. Timed runs checksum the full result.
The generator makes synthetic bytes. These figures exclude codec, parsing and training
costs. Pass order varies to balance cache and worker effects. Readers
persist between passes unless releasing a mapping is necessary for
eviction.

### Warm cache, one read per batch

Medians of nine passes for the five shuffled rows from images 64 KiB
through sparse, seven for the others.

| Workload | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| loose 1024 4 32 seq | 4.69 / 4.50 p | 4.72 / 4.69 p | 1.30 / 1.29 p | 4.20 / 4.26 p |
| packed 1024 4 32 seq | 28.29 / 28.87 m | 29.82 / 29.70 m | 23.33 / 23.57 m | 20.62 / 19.89 m |
| loose 1024 128 32 seq | 11.79 / 11.68 u | 11.30 / 9.87 u | 12.72 / 13.10 u | 8.19 / 9.85 p |
| packed 1024 128 32 seq | 19.31 / 18.90 m | 19.45 / 18.86 m | 16.97 / 16.99 m | 10.90 / 10.97 m |
| images 4096 64 64 shuffle | 9.54 / 10.14 u | 10.44 / 11.79 u | 8.31 / 7.88 u | 7.58 / 7.61 p |
| vision 4096 64 64 shuffle | 16.96 / 17.03 m | 17.58 / 17.46 m | 15.88 / 15.91 m | 12.00 / 10.97 m |
| tokens 16384 4 128 shuffle | 12.03 / 12.04 m | 10.23 / 10.22 m | 9.77 / 9.91 m | 6.35 / 6.34 m |
| robot 8192 32 64 shuffle | 14.48 / 14.08 u | 15.96 / 15.93 u | 17.95 / 18.29 u | 9.74 / 9.75 p |
| sparse 4096 128 32 shuffle | 8.34 / 8.92 p | 7.98 / 8.89 p | 4.83 / 5.01 u | 3.44 / 3.49 p |
| tokens 16384 1 128 shuffle | 16.83 / 17.05 m | 17.10 / 17.13 m | 10.15 / 10.86 m | 9.45 / 9.50 m |
| images 4096 16 64 shuffle | 6.56 / 5.85 p | 6.70 / 6.00 p | 2.92 / 2.88 p | 4.63 / 4.59 p |
| packed 1048576 128B 256 shuffle | 1.66 / 1.67 m | 1.66 / 1.67 m | 1.98 / 2.00 m | 1.41 / 1.37 m |

### After eviction, one read per batch

Medians of seven passes. Sparse requests take 4 KiB out of every
128 KiB record. The robot layout interleaves three streams with overlapping
ranges and a small state table. Adjacent runs can merge only when both
their input and output are contiguous.

| Workload | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| images 2048 64 64 shuffle | 4.66 / 4.50 d | 4.54 / 4.56 d | 1.59 / 1.59 d | 4.55 / 4.19 d |
| vision 4096 64 64 shuffle | 5.10 / 5.05 d | 4.96 / 4.94 d | 2.08 / 2.06 u | 4.51 / 4.50 d |
| tokens 16384 4 128 shuffle | 1.72 / 1.53 u | 1.67 / 1.44 u | 0.90 / 1.13 m | 1.53 / 1.58 d |
| robot 8192 32 64 shuffle | 3.36 / 3.34 d | 4.03 / 4.04 d | 1.82 / 1.81 u | 2.93 / 3.58 d |
| sparse 4096 128 32 shuffle | 0.65 / 0.64 d | 0.62 / 0.62 d | 0.30 / 0.30 d | 0.81 / 0.77 d |
| images 2048 64 64 seq | 4.64 / 4.63 d | 4.61 / 4.55 d | 1.69 / 1.69 d | 4.66 / 4.56 d |
| vision 4096 64 64 seq | 5.32 / 5.28 d | 5.25 / 5.26 d | 3.33 / 3.42 u | 5.15 / 5.30 d |
| packed 4096 128 64 seq | 7.88 / 7.92 d | 7.71 / 7.80 d | 3.36 / 3.33 p | 6.45 / 6.01 d |
| tokens 16384 8 64 stride | 1.81 / 1.31 u | 1.84 / 1.31 u | 0.77 / 1.40 m | 1.54 / 1.46 d |
| loose 4096 4 64 shuffle | 1.04 / 0.92 d | 1.08 / 0.94 d | 0.35 / 0.34 d | 1.02 / 1.06 d |
| packed 4096 4 64 shuffle | 1.20 / 1.20 d | 1.22 / 1.22 d | 0.62 / 1.12 m | 1.58 / 1.68 d |
| tokens 16384 1 128 shuffle | 1.18 / 0.99 u | 1.09 / 0.99 u | 0.64 / 1.10 m | 0.94 / 0.87 u |
| packed 8192 4 256 seq | 5.84 / 5.89 d | 5.71 / 5.71 d | 2.90 / 2.98 p | 5.59 / 5.60 d |

### Reading ahead through a callback

The two sequential rows are cold, seven passes. The shuffled rows are
warm, nine passes for loose images and tokens and 17 for indexed images
and robot data. Each callback uses the same checksum as the read loop.

| Workload | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| packed 4096 128 64 seq | 9.15 / 9.18 d | 9.18 / 9.25 d | 3.47 / 3.49 u | 9.59 / 9.62 d |
| vision 4096 64 64 seq | 6.14 / 6.15 d | 6.28 / 6.22 d | 3.28 / 3.43 u | 10.49 / 10.82 d |
| images 4096 64 64 shuffle | 15.74 / 15.34 u | 9.17 / 12.16 u | 9.29 / 9.30 u | 7.65 / 7.69 p |
| tokens 65536 2 128 shuffle | 8.71 / 8.67 m | 8.71 / 8.77 m | 7.01 / 7.11 m | 4.66 / 4.64 m |
| vision 4096 64 64 shuffle | 24.67 / 24.29 u | 25.06 / 24.84 u | 23.31 / 23.38 u | 12.06 / 12.37 u |
| robot 8192 32 64 shuffle | 24.84 / 22.76 u | 24.75 / 25.74 u | 20.08 / 20.09 u | 9.78 / 9.84 p |

### Longer repeats

We repeated selected cases in fresh processes with more passes. The
warm image callback on B was sensitive to the initial comparison.
It finished the nine-pass test on pread. In the 19-pass test it chose
the queue. The longer run also narrows several apparent gaps where
the reader selected the same method as the fastest control. These are
independent measurements, so the shorter runs remain above.

| Workload | Passes | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: | ---: |
| sparse 4096 128 32 shuffle warm | 41 | 8.42 / 8.65 p | 8.68 / 8.87 p | 4.89 / 4.92 u | 3.41 / 3.45 p |
| loose 1024 128 32 seq warm | 29 | 11.33 / 11.35 p | 11.21 / 11.22 p | 12.83 / 12.75 u | 9.84 / 9.87 p |
| tokens 16384 1 128 shuffle warm | 29 | 17.04 / 17.09 m | 17.07 / 17.51 m | 10.60 / 10.57 m | 9.63 / 9.66 m |
| images 4096 64 64 shuffle overlap warm | 19 | 15.24 / 14.51 u | 14.62 / 13.28 u | 9.41 / 9.24 u | 7.64 / 7.65 p |
| robot 8192 32 64 shuffle overlap warm | 19 | 25.71 / 25.94 u | 26.66 / 26.86 u | 19.75 / 20.11 u | 9.86 / 9.86 p |
| robot 8192 32 64 shuffle cold | 15 | 4.04 / 4.02 d | 4.04 / 4.02 d | 1.42 / 1.43 u | 3.27 / 3.47 d |

## Separating the reader from the layout

On A we repeated the original FileWindows probe. It opened 1,024
separate files or one packed file and summed the same bytes. After
discarding trial zero, the median times were 11.18 vs 1.83 ms at 4 KiB and 51.42 vs 8.59 ms at
128 KiB. Packing helped by 6.12× and 5.98× in that reproduction. The
older 16.5× and 8.1× observations were machine-specific. The probe did
not produce a packed result for each group.

Below, **all** methods produce a contiguous result and checksum it on A.
The standard file control opens and reads synchronously. The window
columns use `FileWindows.view_at` with the current default or forced
mapping and copy the requested bytes into scratch. Raw uses io_uring's
`PositionedReader.read_many_into_at` on one shard. A dash means a
control wasn't run, for example when it would repeatedly reload whole
windows for sparse accesses. Sizes are KiB. Where order is ambiguous,
4 KiB fixed rows use sequential access warm and shuffled access cold.

| Workload | auto | sync | windows | mapped | raw | pread | uring | direct | mmap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| loose 4 warm | 4.69 | 5.10 | 1.47 | 1.76 | – | 4.50 | 3.98 | – | 2.08 |
| packed 4 warm | 28.29 | 12.60 | 5.67 | 19.38 | 15.06 | 22.32 | 3.52 | – | 28.87 |
| loose 128 warm | 11.79 | 12.05 | 4.64 | 7.92 | – | 9.59 | 11.68 | – | 8.10 |
| packed 128 warm | 19.31 | 11.38 | 13.72 | 11.30 | 11.74 | 11.43 | 10.45 | – | 18.90 |
| images 64 warm | 9.54 | 8.84 | – | – | – | 8.63 | 10.14 | – | 5.95 |
| vision 64 warm | 16.96 | 10.90 | – | 9.96 | 9.27 | 10.19 | 15.00 | – | 17.03 |
| tokens 4 warm | 12.03 | 5.96 | – | 8.96 | 6.76 | 6.66 | 5.97 | – | 12.04 |
| images 64 cold | 4.66 | 0.67 | – | – | – | 0.67 | 1.62 | 4.50 | 0.64 |
| vision 64 cold | 5.10 | 0.81 | – | 1.44 | 3.84 | 0.81 | 1.87 | 5.05 | 1.47 |
| tokens 4 cold | 1.72 | 0.28 | – | 0.87 | 1.57 | 0.28 | 1.53 | 0.96 | 0.85 |
| robot 32 cold | 3.36 | 0.57 | – | – | – | 0.58 | 1.95 | 3.34 | 0.96 |
| sparse 128 cold | 0.65 | 0.13 | – | 0.04 | 0.57 | 0.13 | 0.57 | 0.64 | 0.04 |
| packed 128 cold | 7.88 | 3.20 | 10.75 | 2.95 | 5.32 | 3.21 | 3.15 | 7.92 | 3.05 |
| tokens 8 cold | 1.81 | 0.22 | – | 0.80 | 1.31 | 0.22 | 1.31 | 1.07 | 0.82 |
| loose 4 cold | 1.04 | 0.16 | – | – | – | 0.16 | 0.91 | 0.92 | 0.15 |
| packed 4 cold | 1.20 | 0.24 | – | 0.89 | 1.21 | 0.24 | 1.13 | 1.20 | 0.88 |

The warm 4 KiB loose result illustrates the limit of reuse when all
1,024 files pass through 64 descriptors once per pass. On A, a separate
metadata loop averaged 413 / 64 / 115 ns per open / size check / close.
On Ryzen the corresponding times were 1,296 / 295 / 509 ns.
Even with no storage reads, every miss still needs a descriptor.
Use an indexed layout when you can choose how to store many small records.

## Where the default trails an explicit method

- **Slow first faults.** On Ryzen a complete cold pass over a small
  shard can favor explicit mapping. In a separate five-pass 8 KiB token
  experiment, the first 64 records requested about 0.39 MB. The default
  took 0.81 ms and the OS counted 0.66 MB of storage reads. Mapping took
  53.3 ms and pulled in 100.67 MB. Over the whole pass, the rates were
  0.80 and 1.44 GB/s respectively. For a sparse control, mapping read
  134.22 MB for 4.19 MB of useful data. Direct I/O read 8.39 MB. Auto
  avoids assuming that an unseen next batch will need the whole shard.
- **Warm scans.** On Ryzen, the first 256 MiB CPU pass reached
  15.91 GB/s against 17.71 with four pread workers. Rescans reached
  26.17 against 30.02 with buffered io_uring. On Ultra, the first
  pass reached 13.06 against 15.08 with buffered io_uring. Cached
  throughput can depend on worker startup, page faults and which
  cores run the checksum. These results leave room for improvement.
- **Long contiguous runs.** `FileWindows` can submit another window
  before the previous read has completed. Batch lookahead overlaps one
  next group with the consumer. The CPU reader never guesses requests
  beyond the supplied list. Prefer the scan interface for a plain byte stream.
- **Hybrid CPU and shared hosts.** Comparing unpaired medians can give a
  large apparent lead to either of two readers using the same method.
  [The affinity checks](batch-measurements.md#processor-placement) separate
  core placement from method choice. Flywheel does not pin the caller.
- **Changes of workload.** Cache sampling and a single bounded comparison
  cannot predict every change in record size, order, consumer cost or
  cache pressure. Inspect `method()`, `stats()` and `fallback_reason()`.
  Use an explicit method for a known access pattern after checking the
  actual filesystem and first-batch cost.
