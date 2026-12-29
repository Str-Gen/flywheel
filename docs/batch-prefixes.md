# How much to read ahead

A fast complete scan can be an expensive way to read a few records.
For example, the Ryzen machine took 55 ms to return a 396 kB group
through an explicit mapping. Linux charged 101 MB of storage reads.
The default returned it in 0.74 ms with 0.66 MB of storage reads. It
also finished the complete pass faster than the mapping.

These synthetic CPU tests ran on the
[four Linux hosts](batch-results.md#machines-and-controls) with
Flywheel `0e3bea1`, io_uring `64aeba9` and Mojo 1.3.0. We checked
the bytes and order before timing. Each column gives a median across
seven trials unless indicated. We requested eviction of the private
files between cold trials. MB counts come from Linux `read_bytes`,
including readahead and page rounding. A hint can be ignored, so
`stats().hint_bytes` would answer a different question.

## One batch at a time

We shuffled 4,096 fixed records in one shard. The token tests use
16,384 variable records in one shard, with strided access at 8 KiB
and shuffled access at 4 KiB and 1 KiB. Changing `--take` leaves the
file and the beginning of the request order intact. Each partial pass
started with a fresh reader. The full passes come from the
[main comparison](batch-results.md#after-eviction-one-read-per-batch).

The first table shows the Ryzen results. Record size is in KiB,
followed by records per group. Auto and mapped columns give storage MB
and elapsed ms through the last checksum. First gives ms through the
first checksum for auto / mapped, excluding reader setup. The last
column compares useful GB/s with the fastest explicit method.
**p** means pread, **u** buffered io_uring, **d** direct I/O and **m**
a mapping.

| Record · group | Records read | Useful MB | Auto MB / ms | Mapped MB / ms | First ms auto / mapped | GB/s auto / best |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Fixed 4 · 64 | 64 | 0.262 | 0.26 / 0.64 | 16.78 / 9.31 | 0.64 / 9.31 | 0.41 / 0.42 u |
| Fixed 4 · 64 | 256 | 1.049 | 1.05 / 1.69 | 16.78 / 10.14 | 0.59 / 9.87 | 0.62 / 0.47 u |
| Fixed 4 · 64 | 1024 | 4.194 | 4.19 / 5.61 | 16.78 / 11.68 | 0.61 / 10.99 | 0.75 / 0.51 d |
| Fixed 4 · 64 | 4096 | 16.777 | 16.78 / 12.22 | 16.78 / 14.09 | 0.66 / 12.66 | 1.37 / 1.19 m |
| Token 8 · 64 | 64 | 0.396 | 0.66 / 0.74 | 100.67 / 55.17 | 0.74 / 55.17 | 0.53 / 0.46 u |
| Token 8 · 64 | 1024 | 6.297 | 10.51 / 8.28 | 100.67 / 59.72 | 0.79 / 56.27 | 0.76 / 0.66 d |
| Token 8 · 64 | 16384 | 100.671 | 100.67 / 58.39 | 100.67 / 70.49 | 0.85 / 58.00 | 1.72 / 1.43 m |
| Token 4 · 128 | 128 | 0.380 | 0.90 / 1.30 | 50.34 / 28.55 | 1.30 / 28.55 | 0.29 / 0.32 u |
| Token 4 · 128 | 2048 | 6.334 | 13.53 / 10.34 | 50.34 / 34.46 | 1.26 / 32.11 | 0.61 / 0.58 d |
| Token 4 · 128 | 16384 | 50.340 | 50.34 / 33.42 | 50.34 / 42.89 | 1.32 / 36.45 | 1.51 / 1.17 m |
| Token 1 · 128 | 128 | 0.099 | 0.61 / 0.99 | 12.59 / 7.74 | 0.99 / 7.74 | 0.10 / 0.10 u |
| Token 1 · 128 | 2048 | 1.576 | 12.59 / 9.54 | 12.59 / 9.85 | 0.99 / 9.48 | 0.17 / 0.16 m |
| Token 1 · 128 | 16384 | 12.591 | 12.59 / 12.37 | 12.59 / 11.52 | 1.03 / 9.83 | 1.02 / 1.09 m |

On this filesystem, the [dense shuffle policy](batch-policy.md#dense-shuffles)
can issue targeted hints in parallel, then request larger areas after
observing enough distinct pages. It can switch to a mapping once the
cache probes succeed. On the earlier `afb5f12` run, full fixed 4 KiB
and strided token 8 KiB passes reached 0.62 and 0.77 GB/s. They now
reach 1.37 and 1.72 GB/s. This comparison spans separate runs.

Small records can still touch most pages early. Reading 2,048 shuffled
requests of up to 1 KiB delivered 1.58 MB but charged the whole
12.59 MB shard. With a full pass, explicit mapping was 7% faster at
the cost of a longer first wait.

```sh
pixi run --locked build-batches
build/batches build packed 4096 4096 64 7 shuffle cold --reopen --take=64
build/batches build tokens 16384 8192 64 7 stride cold --reopen --take=1024
build/batches build tokens 16384 8192 64 7 stride cold
```

## A known request list

`for_each` knows how many requests remain. It can limit speculative
reads late in a short job. It still cannot tell which pages will be
useful from the count alone. With a 64 MiB shard, reading the first
quarter of the permutation cost 17.49 MB. Reading a third cost 57.04 MB.

The measurements below are from Ryzen. The 4 KiB fixed shard and
both token shards contain 16,384 records. The 8 KiB fixed shard has
4,096. All use shuffle, a fresh reader and
`--overlap`. A cycle repeats the first N requests until the stated
count. The caller still receives every byte for each repetition.

| Record · group | Records read | Useful MB | Auto MB / ms | Mapped MB / ms | First ms auto / mapped | GB/s auto / best |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Fixed 4 · 64 | 4096 | 16.777 | 17.49 / 26.60 | 67.11 / 40.59 | 1.06 / 33.95 | 0.63 / 0.57 d |
| Fixed 4 · 64 | 4097 | 16.781 | 17.51 / 26.92 | 67.11 / 39.21 | 1.15 / 32.66 | 0.62 / 0.58 d |
| Fixed 4 · 64 | 5462 | 22.372 | 57.04 / 38.46 | 67.11 / 41.25 | 1.10 / 33.91 | 0.58 / 0.58 d |
| Fixed 4 · 64 | 16384 | 67.109 | 67.11 / 40.87 | 67.11 / 43.33 | 1.14 / 32.95 | 1.64 / 1.55 m |
| Fixed 8 · 64 | 4096 | 33.554 | 33.55 / 22.14 | 33.55 / 27.45 | 1.41 / 23.76 | 1.52 / 1.41 d |
| Fixed 8 · 64, cycle 256 | 4096 | 33.554 | 2.10 / 4.18 | 33.55 / 21.32 | 1.43 / 19.07 | 8.03 / 5.67 u |
| Token 8 · 64 | 4096 | 25.128 | 37.88 / 29.73 | 100.67 / 62.03 | 1.45 / 48.75 | 0.85 / 0.79 d |
| Token 1 · 128, cycle 128 | 4096 | 3.168 | 0.61 / 1.52 | 12.59 / 7.86 | 1.15 / 7.60 | 2.09 / 1.17 u |

In a separate ten-trial comparison on the same host, adding the limit
in `addb482` reduced storage reads for the first quarter of the fixed
4 KiB case from 66.31 to 17.49 MB and elapsed time from 33.12 to
26.44 ms. For 5,462 requests it saved 10 MB but increased elapsed
time from 36.19 to 38.75 ms. The full pass took 41.04 and 41.12 ms.

```sh
build/batches build packed 16384 4096 64 7 shuffle cold --reopen --overlap --take=4096
build/batches build packed 4096 8192 64 7 shuffle cold --reopen --overlap --cycle=256
build/batches build tokens 16384 1024 128 7 shuffle cold --reopen --overlap --take=4096 --cycle=128
```

## Other hosts and more work per batch

Cells give useful GB/s for auto / fastest explicit. The first six
rows repeat selected callback cases above. The remaining labels give
record count × maximum KiB / group size. The vision test reads
individual batches. The others use callbacks. All are cold with fresh
readers except the two warm rows, which reuse the reader. All shuffle
except the sequential warm packed scan. We used 11 trials for the
vision and warm rows.

| Request | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| Fixed 4, first quarter | 1.25 / 1.26 d | 1.25 / 1.25 d | 0.63 / 0.57 d | 1.44 / 1.57 d |
| Fixed 4, full | 1.31 / 1.30 d | 1.29 / 1.29 d | 1.64 / 1.55 m | 2.30 / 2.33 d |
| Fixed 8, full | 1.67 / 1.71 d | 1.71 / 1.72 d | 1.52 / 1.41 d | 1.91 / 1.92 d |
| Fixed 8, cycle 256 | 15.73 / 10.25 u | 15.29 / 9.61 u | 8.03 / 5.67 u | 9.53 / 7.68 u |
| Token 8, first quarter | 1.66 / 1.20 d | 1.61 / 1.23 d | 0.85 / 0.79 d | 1.50 / 1.60 d |
| Token 1, cycle 128 | 5.87 / 2.48 u | 5.45 / 2.51 u | 2.09 / 1.17 u | 3.64 / 1.95 u |
| Vision 128 × 32 / 8 | 1.30 / 1.27 d | 1.36 / 1.25 d | 0.83 / 1.13 m | 1.25 / 1.15 d |
| Loose 1,024 × 4 / 32, bins | 0.90 / 0.67 u | 0.89 / 0.66 d | 0.32 / 0.28 u | 0.81 / 0.82 d |
| Loose 2,048 × 4 / 32 | 1.17 / 0.68 d | 1.25 / 0.68 d | 0.36 / 0.29 d | 0.99 / 0.59 d |
| Loose 2,048 × 4 / 64, bins | 0.90 / 0.91 d | 0.93 / 0.92 d | 0.31 / 0.32 d | 0.80 / 0.92 d |
| Images 1,537 × 4 / 63, bins | 0.72 / 0.68 u | 0.72 / 0.69 u | 0.24 / 0.24 u | 0.34 / 0.36 d |
| Packed 4,096 × 64 / 64, warm | 38.32 / 38.88 m | 37.64 / 38.25 m | 24.83 / 25.78 m | 14.90 / 14.89 m |
| Images 2,048 × 64 / 57, warm | 14.96 / 14.01 u | 14.76 / 14.46 u | 9.86 / 9.50 u | 8.01 / 7.84 p |

Rows marked **bins** add a histogram after the checksum. For whole
files, auto can open and hint upcoming files before calling the
consumer. The extra work gives those reads time to finish.
Group size matters. At 32 files per group the default beat the explicit
methods on both Threadrippers. At 64 it was close to direct I/O on
those two hosts and slower on Ultra. The odd-sized image run also
includes a short last group.

On Ryzen the 128-record vision job finished in 3.79 ms versus
2.80 ms mapped, but returned the first batch in 0.30 versus 1.95 ms.
A caller that knows it will consume an entire small shard can compare
`method=.mmap` against auto on its own storage.

```sh
build/batches build vision 128 32768 8 11 shuffle cold --reopen
build/batches build loose 1024 4096 32 7 shuffle cold --reopen --overlap --histogram
build/batches build images 1537 4096 63 7 shuffle cold --reopen --overlap --histogram
build/batches build images 2048 65536 57 11 shuffle warm --overlap
```
