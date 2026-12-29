# Ordered batches

See [the measurements](batch-results.md) for the cost of each method
and [where the bytes go](batch-storage.md) for the ownership and copy
counts behind these limits.

Use one `BatchReader(paths^)` per independent reading thread. Keep the
regular files stable for its lifetime. A catalogue costs one owned path
per file. Shuffle, shard or join your own index and pass one batch of
`Sample` descriptors at a time. No epoch plan is retained. The position in
this list identifies even identical requests. Empty files and empty
ranges through EOF each produce one entry.

`read(requests)` returns a borrowed batch. It reuses one host slot.
Use `for_each(requests, batch_size, body)` for a sequence of groups,
including any short tail. Define `body(batch: Batch[_]) raises`. Only
the current callback can borrow its payload and metadata. A queued
reader starts the following group while the current one is live.
Synchronous reads use one slot. After the first group, automatic
positioned reads can ask Linux to start fetching whole files for the
next callback. A failing read still delivers the previous complete
groups. If the callback raises, the reader drains any queued reads and
propagates the callback error. Hinted pages can remain in cache.

For an incremental sampler, call `submit(next_requests)` **before**
borrowing `current()`. Process that batch while the ring works, then
call `finish()` to advance.
This adds at most one more host slot. A synchronous method finishes the
reads in submit. A ring may need progress during submit when a batch
exceeds the queue or file limit. `cancel()` waits for outstanding work
and discards the next batch. It preserves the previous completed one.
Dropping the reader also discards pending work. There is no background
worker owned by Flywheel.

All mutating calls invalidate previous borrows, including metadata and
slices. Retain bytes with `List(batch[i])`. A failed read publishes
nothing. After a normal error you can request another batch. An error
while draining can surface on submit, finish or cancel. Reopen after
a terminal wait failure. See [terminal failures](file-windows.md#terminal-failures).

## Limits

- `batch_bytes` defaults to 8 MiB per slot, up to 1 GiB. Even one oversized
  sample raises. Split it explicitly or use `FileWindows`. No padding
  appears between samples. Reads go to disjoint final positions. Adjacent
  ranges with adjacent output merge without reading gaps.
- `max_samples` defaults to 4,096 per slot, up to 1,048,576. The boundary
  list grows on demand and retains its capacity. Each entry holds four
  integers. There is no payload reorder buffer.
- `max_open` defaults to 64 cached files. On Linux the reader caps it
  at half the process soft descriptor limit, with a minimum of one.
  A larger catalogue adds one four-byte slot index per file. On eviction
  that same index can remember a stable length of 1 through 2,147,483,647
  bytes, saving a size check on reopen. Mapped reads still check the
  length before touching the file. Eviction skips handles still in use.
  The reader waits when every slot is busy. Larger catalogues and
  batches using read-ahead hints can sort a separate list of indices by
  file and offset for groups of at least four explicit ranges. Only issue
  order changes.
  Allow room for the ring, one transient alignment probe on the first cold
  shard in auto and other users of descriptors. An open failure raises
  with file identity.
  Synchronous opens keep the path terminator in the catalogue. A ring
  miss still allocates a shared file handle and converts its path.
- `depth` defaults to 128, up to 1,024. It bounds pending requests and
  kernel pieces. The queue retains a reference to both file and host
  storage per outstanding request. Unaligned direct reads can add one
  128 KiB bounce block per queue slot plus alignment in io_uring 0.3.0.
  They can read extra blocks and copy bytes into the destination.
- `method=.mmap` reuses a read-only source mapping across requests.
  When one merged read supplies the entire CPU batch, the result borrows
  that interval directly. Otherwise it copies the selected ranges to
  their packed positions. Device feeds always fill their own host slots.
  The mapping covers up to 32 times `batch_bytes`, capped at 256 MiB unless
  one slot is larger, in which case it can cover one slot. Allow up to
  one page each for the unaligned start and end. Touched file pages
  can count toward resident memory until reclaimed. Changing files or
  leaving this range replaces the active mapping. A completed CPU
  batch can keep one previous mapping live across `submit` or device
  delivery, even if its descriptor has been evicted. The reader checks
  the file size before using a mapping in each batch. **Keep files stable
  for the lifetime of the reader.** Truncating a live mapping can cause
  SIGBUS. Choose `.pread` or a queued method to avoid file mappings
  for payload access.

## Which method ran?

Start with `BatchReader(paths^)`. On Linux the default can change
methods between batches. A cold shuffle can benefit from a queue.
A cached shard can let the CPU borrow a whole batch in place. Small
jobs often need just synchronous reads. See [automatic
selection](batch-policy.md) for the cache checks, read-ahead limits
and timed comparisons.

Use `reader.method()` after a read to see the active method. An
unavailable ring, failed direct open or failed mapping can leave a
diagnostic in `reader.fallback_reason()`. A ring failure still permits
a cached mapping. To require a method, set `method=.pread`, `.uring`,
`.direct` or `.mmap`. The two queued methods require Linux.

`reader.stats()` takes a snapshot shared across CPU and device calls.
The counters include failed, retried and cancelled work. They count
logical requests and transfers. Use operating system counters for
physical I/O.

| Counter | What it counts |
| --- | --- |
| `opens` | Successful file opens, including the direct alignment probe |
| `reads` and `bytes` | Nonempty intervals after merging and the sum of their requested lengths |
| `peak_pending` | Maximum queued requests awaiting collection |
| `hints` and `hint_bytes` | Accepted page hints and the sum of their requested lengths, including repeats |
| `mapped_bytes` | Bytes copied from a mapping into a host slot |
| `borrowed_bytes` | CPU result bytes borrowed directly from a mapping |

The reader never keeps an epoch plan. When you already have several
groups of requests, pass them to `for_each`. The reader can use the
number of requests left in that call to limit speculative read-ahead
on a partially consumed shard.

## Device delivery

For one device, `reader.for_each(ctx, requests, batch_size, body)` creates
a feed on the first call and drains it before returning. The reader keeps
its slots until you pass another context, a call raises or you drop the
reader. To serve several devices or set the options below, create a
`BatchFeed(ctx, reader)` once per device. Its two alternating
slots each reserve `reader.batch_bytes()` bytes of host memory and up to
that many device bytes, plus sample boundaries. Set `slots` from 1 to 16.
Each feed borrows the same reader for individual calls. It does not own
another ring or file cache. A reader used only for GPU delivery allocates
no CPU result slots.

`feed.for_each(reader, requests, batch_size, body)` calls the body on
consecutive groups including a final short group, then waits for queued
work. Define `body(ctx: DeviceContext[], batch: DeviceBatch[_]) raises`.
Use `batch.bytes` for the whole packed buffer or `batch[i]` for one
sample. Empty samples still appear. For an unbounded sampler, use
`feed.send(reader, requests, body)` once per batch. Call
`feed.synchronize()` before inspecting results or releasing resources
used by queued work. Dropping the feed drains outstanding work. Do not
interleave this with an unfinished CPU submit.

For a training step that waits for several devices, split `send` into
`feed.prepare(reader, requests)` and `feed.consume(body)`. The first
call completes the disk reads and returns the reader. The second enqueues
the upload and invokes the callback. A feed holds at most one prepared
batch. Use `cancel()` to discard it. Earlier device work stays queued
until you call `synchronize()`. A second
`prepare` raises until the first is consumed or cancelled. Synchronizing
alone preserves prepared input.

When you know the next whole-file group, you can pass
`feed.prepare(reader, requests, following=next_group)`. On Linux after a
ring failure the reader can ask the page cache for these files as soon
as it finishes the current reads. Each feed can name its own next group
even when another feed uses the reader in between. The advice covers at
most one batch per call, within `batch_bytes`, `max_samples`, `max_open` and
`depth`. A group with indexed ranges, fewer than two requests or too many
requests for those limits gets no advice. Explicit methods ignore it.

The reader keeps no reference to `next_group`. It may open files and
warm pages even if you cancel or change your mind. Pass the requests
again to actually read them. Input errors surface on that read. The
reader can repeat a hint, including for a file already in cache.

For example, prepare one feed on each of two devices, then call the
second feed's `consume` inside the first callback. Both buffers are live
in the inner callback. While the GPUs run, prepare the next inputs in
another pair of one-slot feeds using the same reader. Swap the feed
handles after the outer callback returns. This uses two host slots and
at most two device slots per device. Drain each feed before inspecting
output. All four feeds share one descriptor budget and one queue.

Keep the stream exclusive. Queue all uses on the supplied context before
returning. Do not retain, modify or send the device buffer to other streams.
MAX does not check this lifetime. The callback's metadata is a borrow.
When copying to a host span, keep its storage alive and untouched through
the drain, including exceptional exits. `for_each` drains before returning
and retries a failed wait. See [terminal failures](file-windows.md#terminal-failures).
With `send` or `consume`, wait for a successful `synchronize` or drop the
feed before reusing that storage.

`transfer_kind(slot)` reports the actual registration. A pinned or pageable
slot copies the packed bytes once to the device. Its upload event releases
the host pages for refill. With multiple slots on a discrete GPU the feed
tries a separate upload stream. An event after each callback orders the
next write to that device slot. The consumer waits on the upload event
without blocking the host. Inspect `overlaps()` or set `overlap=False` for
one stream. With a single stream, stream order alone protects the device
storage. Shared slots skip the copy and move the reuse event after the
callback. Require sharing with `share=True`.

This is host staging, including with O_DIRECT. A failed read publishes
no partial batch. Earlier callbacks may already have run. After a
terminal disk wait failure reopen both the reader and feed. An
outstanding kernel loan prevents reuse even by another reader.

## Reproduce the synthetic CPU benchmark

Run on Linux. The benchmark reports unavailable ring and direct controls
and still tests the automatic path. Allow space for the fixture in the first
argument (a directory on the filesystem of interest).

```sh
pixi run --locked build-batches
build/batches build loose 1024 4096 32 7 seq warm
build/batches build packed 1024 4096 32 7 seq warm
build/batches build images 1024 65536 32 7 shuffle cold
build/batches build vision 1024 65536 32 7 shuffle cold
build/batches build tokens 8192 4096 64 7 shuffle warm
build/batches build packed 1048576 128 256 7 shuffle warm
build/batches build robot 1024 65536 32 7 shuffle warm
build/batches build sparse 1024 131072 32 7 shuffle cold 16
build/batches build images 1536 36864 24 1 stride warm --overlap
build/batches build packed 4096 131072 64 7 seq cold --overlap
build/batches build loose 4096 4096 32 6 shuffle cold --reopen --overlap --histogram
build/batches build packed 4096 4096 64 7 shuffle cold --take=64 --reopen
build/batches build tokens 16384 8192 64 7 stride cold --take=2048 --cycle=256
```

Arguments give layout, record count, maximum record bytes,
records per batch, passes, order, cache state and optional queue depth.
Use `seq` for file order, `shuffle` for a seeded permutation and `stride`
for an odd stride coprime to the number of records. The benchmark starts
at 40,503 and subtracts two until the stride visits every record.
For `robot`, specify a multiple of four records. The stride and shuffle
apply to groups of four so the streams move together.
To measure a short job on the same files, use `--take` to stop after
a given number of records. Add `--cycle` to repeat the first part of the
order within a pass. The last example reads the first 256 records of
the strided order eight times per pass. Both options count records.
Keep `1 <= cycle <= take <= N`. The output gives the plan length and
period separately from the on-disk record count in `verified`.
The fixture is at most 2 GiB and uses a private temporary directory.
Loose files are limited to 65,536. Indexed layouts accept up to
1,048,576 records. The benchmark keeps a plan to replay the same
permutation for every method. See `million_records` in
[the batch tests](../tests/test_batches.mojo) for an incremental
sampler retaining only 256 requests.
Loose/packed use identical fixed lengths. Images/vision use the same
variable lengths loose and packed. Tokens are indexed byte sequences.
Robot interleaves three streams with overlapping records and a smaller
state stream. Sparse takes up to 4 KiB per record. These simulate access
patterns without decoding any format. The byte generator mixes the
record number and offset to limit compression by the filesystem.

The untimed passes check every byte and boundary against a generator
for each BatchReader method being timed.
Timed passes checksum the whole payload and vary method order to balance
which method precedes each test. By default each method keeps its reader
between passes, except when a cold pass ends with a live mapping.
Use `--reopen` to start each pass with a fresh reader, including its
choice of method and read-ahead history. Use `cold` separately to request
page eviction. Setup includes copying the paths into a new reader.
The first batch pays for any deferred queue construction and allocation.
Add `setup_ns` to `first_ns` for time to first use, or to `elapsed_ns`
for the cost of a complete job. Neither sum includes final teardown.

Use `--histogram` to add CPU work to every method. After checksumming
each batch, the benchmark counts the occurrences of all 256 byte values.
It checks every bin against counts from the fixture generator outside
the timer.

First and elapsed include the checksum and any histogram work. The
first three percentiles cover batch waits. The next three include CPU
work. Use enough batches for the requested tail. Reading borrowed
bytes can trigger page faults. The final columns count accepted
read-ahead hints, bytes copied from a mapping, bytes borrowed in place
and bytes covered by accepted hints.

CPU time, high-water memory and open descriptors cover the whole
process, including other readers held for reuse. The peak queue count
is cumulative over one reader's lifetime. Cold runs call `fsync`
and request eviction of only these fixtures. Check Linux process
`read_bytes` before drawing conclusions about physical I/O. Kernel
worker accounting and readahead can make it differ from requested bytes.

Append `--overlap` to use `for_each`. Wait time runs from the end of one
callback's work through entry to the next. It includes submission of
any lookahead, which can do substantial work even on an asynchronous
path. Controls keep the same schedule with either setting.

`sync` uses standard file reads. `raw` uses PositionedReader for a single
shard. `windows` and `mapped` pack FileWindows views into scratch for the
same contiguous result. The separate `mmap` row measures the
bounded BatchReader mapping, including its replacement cost across
files. Cold runs release any mapping at the end of each pass so
eviction can work. Large shuffled trials omit the default window
control when it would repeatedly reread whole windows. The separate
open/size/close probe uses groups of up to 32 files.

### First use in a fresh process

The full comparison warms the process when it checks the input. To
measure a new reader's first use on cached files, run each case in a
fresh Linux process.

```sh
mkdir -p build
pixi run --locked mojo build -O3 --target-accelerator=none -I src -I deps/io_uring examples/bench_open.mojo -o build/first
build/first build 64 4096 64
build/first build 64 4096 64 32
build/first build 1024 65536 64 --overlap
```

Give a directory, file count, bytes per file and group size. The
optional last number sets `max_open`. Append `--overlap` to use
`for_each`. Each launch writes fresh, fixed-size files in sequence.
Three timed passes use the same reader. A fourth, untimed pass checks
every byte and boundary and supplies a reference for all three sums.
The benchmark reports construction separately. The first and slowest
group times include checksumming. Group indices start at zero.
`fd_slots` is the size of the process descriptor table from Linux
`/proc/self/status`, including unused entries. `opens` counts this
reader's successful opens during that pass.

### Single-file control

```sh
pixi run --locked build-scan
build/scan build cpu 256 8 7
build/scan build gpu 256 8 7
build/scan build cpu 1 8 5 137
```

Give a directory, processor, file MiB, window MiB, pass count and
optional tail in bytes. Use a GPU build for the second command.
The benchmark checks the CPU or GPU checksum against a sum accumulated
while writing. Each trial includes a new reader on warm data, three
rescans and a new reader after requesting eviction. It interleaves
methods including pread with one, four, six and eight requested workers.
Setup includes opening and device attachment. Elapsed time covers
consumption through the final result. Include setup once for a short job.
The last columns give useful GB/s, Linux storage bytes, process CPU
microseconds and the active pread worker limit. One-window repeats can
reuse the staged bytes. For a file up to 8 MiB, this includes the
device upload.

### Matching the preceding scan

The order of methods can affect the first warm pass. To test that
effect, run the following comparison on a Linux host with working
direct and buffered queues. Replace `gpu` with `cpu` for CPU scans.

```sh
mkdir -p build
pixi run --locked mojo build -O3 -I src -I deps/io_uring examples/bench_scan_order.mojo -o build/scan-order
build/scan-order build gpu 18
```

The last argument gives the number of trials. Each trial covers all
18 combinations of six preceding cold methods and three warm methods
on the same 256 MiB file with 8 MiB windows. Each cold row precedes a
fresh warm reader and its three rescans. The benchmark checks the whole
file through a CPU mapping before the warm reader starts, just as in
`build/scan`. Compare warm rows with the same preceding cold method.
Each trial requests eviction 18 times. A single trial is enough to
check the setup.
