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

For an incremental sampler, call `submit(next_requests)` **before** borrowing `current()`.
Process that batch while the ring works, then call `finish()` to advance.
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

- `max_bytes` defaults to 8 MiB per slot, up to 1 GiB. Even one oversized
  sample raises. Split it explicitly or use FileWindows. No padding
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
  batches using read-ahead hints sort an
  extra index per sample by file and offset for groups of at least four
  explicit ranges. Only the issue order changes.
  Allow room for the ring, one transient alignment probe on the first cold
  shard in auto and other users of descriptors. An open
  failure raises with file identity.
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
  The mapping covers up to 32 times `max_bytes`, capped at 256 MiB unless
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
- `method=.auto` starts with synchronous positioned reads. Require a path
  with `.pread`, `.uring`, `.direct` or `.mmap`.
  On Linux, auto normally checks the first requested page with `mincore`
  every 32 batches, skipping small jobs. It checks up to 256 pages from
  that position for compact shards and when leaving a queue or hinted reads.
  Before mapping a compact shard it also checks both extremes and the
  middle request among the first 64 samples. A group of eight or more
  scattered ranges can keep revisiting a cached subset with cold gaps.
  When the wider region has holes, auto can check eight requests spread
  across that prefix, sampling up to 256 pages apiece. It skips promotion
  if Linux hides residency. These probes read no file contents.
  The next group gets a fresh check in case a header precedes scattered
  reads. Later probes can use the live mapping and the interval can grow
  to 128 batches. For a mapping opened on several disjoint reads,
  auto asks Linux to suppress read-ahead on
  page faults. Explicit `.mmap` keeps the kernel's usual read-ahead.
  Cold large requests favor direct I/O. The first cold indexed file can
  supply an alignment estimate through `DirectFile`. Page-sized alignment
  favors buffered I/O for unaligned ranges, adjacent runs and scattered
  aligned 4 KiB pages. This also applies to aligned 8 KiB records in
  a compact shard when groups and queue depth are both at least 32
  and the reader can track scattered requests as described below.
  Each direct read still respects
  the target file's own constraints. Small scattered ranges favor buffered
  io_uring, sometimes with read-ahead hints above 1 KiB. Merged small sequential ranges
  favor pread below 512 KiB. For larger merged reads, the first
  sample alone can be misleading. Auto estimates the contiguous prefix
  up to one direct piece and considers the file's alignment. A sampler
  sending one range per call gets buffered readahead for consecutive
  ranges shorter than 256 KiB. Cold whole files up to 4 KiB and scattered
  cold batches after ring fallback use pread with `POSIX_FADV_WILLNEED`.
  After fallback, the reader checks up to two returns to the first shard.
  Nearby forward steps (each within twice the initial range length) leave
  readahead to the kernel for sequential or interleaved scans. An explicit
  hint asks Linux to
  start fetching the requested bytes into its page cache in groups of at
  most `depth` samples, also observing the open-file budget. A refused hint
  is harmless. After the first callback a CPU reader can gradually
  extend hints into one more group of whole files. It uses spare
  descriptors and depth first. More become available as soon as the
  current reads finish. A pending cache probe stops this lookahead.
  With pread, a GPU feed can hint a whole-file group before
  waiting for a slot. Its `for_each` can also hint the following group
  if both fit the depth and file limits and no cache probe is due.
  This can warm pages for one more batch even if the callback stops.
  It adds no staging slot. No payload or metadata in the busy slot
  changes until the previous upload or shared consumer has finished.
  `stats().hints` counts accepted hints. `hint_bytes` sums their requested
  lengths, including repeated ranges. Neither counter says how many pages
  the kernel actually fetched. Explicit pread skips hints.

  A cold shuffle in one shard can finish before a queue pays off. If
  the file fits in one slot and at most 8 MiB, auto can use pread with
  exact range hints for groups of 8–32 within the depth limit when the
  first record is at least 16 KiB and starts or ends off a 4 KiB
  boundary. It also checks for two adjacent records at the start of
  a shuffle in any mappable shard. In both cases at least
  half the first 64 requests (or the group if shorter) must start
  independent runs, with at least three runs. The requests must span
  more than twice their estimated length at the first record's size
  (at least 4 KiB), or make four jumps of at least a quarter of the
  file in the first 16 gaps. This leaves local swaps to kernel
  read-ahead. For groups of eight or more, the reuse history below
  can trigger an early cache check.

  Direct reads bypass the cache, so the same shuffle could otherwise
  read from disk on every pass. For groups of at least four samples
  starting at 4–128 KiB and depth four or more, auto can read the first
  group through the cache. This applies to whole files with room for at
  least four open files in catalogues of at most 65,536 paths, and to
  scattered groups of at least eight ranges in one mappable shard up to
  256 MiB.

  On one such shard, a short loop can revisit several groups before
  bypassing the cache pays off. If the first range starts and ends on
  4 KiB boundaries, auto can keep up to eight groups on the buffered
  path. It estimates the number of groups from the first range and
  group size, allowing for up to 256 samples and half a slot. With
  direct alignment of at least 4 KiB the estimate allows two slots'
  worth of bytes. The estimate uses at most 8 MiB per slot and always
  permits the first group. It doesn't allocate more slots or issue
  requests for later groups.

  A bitset of at most 8 KiB records file indices or starting
  4 KiB blocks for up to 256 samples per group. If at least three
  quarters of the first 32 requests (or the whole group if shorter)
  revisit those locations, auto checks whether
  the first cached page survived. If so it tries buffered reads again.
  Observed eviction can end the trial. Sharing a start block only informs
  the method choice. Each request still gets its own exact bytes.

  On Linux with 4 KiB pages, a cold buffered queue
  can also warm nearby ranges in one compact shard of 4–256 MiB. This
  needs at least 32 samples, depth 16 and 512 KiB per slot. The reader
  tracks distinct start pages for ranges from 256 bytes to 12 KiB in
  the first 256 samples of each group. For records up to 4 KiB and
  the aligned 8 KiB case above, it can start with hints for just the
  requested ranges, stopping when few new pages appear. If this
  happens after one to eight groups with fresh starts, auto checks
  the next group for a cached working set. With 4 KiB
  direct alignment and an open shard, two
  runtime workers can split a sorted group of at least 32 such hints.
  They request the same bytes as a single worker. The reader submits
  the group to the queue after both finish.

  After eight groups with fresh starts, a dense shuffle can qualify
  for larger hints. Each 512 KiB area must be requested in the
  current group and have at least two observed start pages.

  - With 4 KiB direct alignment, the reader looks for requests covering
    over an eighth of the file by byte count, or starts on at least a
    third of its pages (a quarter for records averaging at most 1 KiB
    per new start page). Below both thresholds, a dense region within
    a larger shard needs at least 48 of its own 128 start pages.
    The same local threshold applies for the first 16 groups if
    requests average at most 4 KiB per new start page and cover at
    most a quarter of the pages.
    In both CPU and device `for_each`, each remaining request can add
    at most one new start page. When even that many starts plus the
    observed ones cover at most a quarter of the pages, the reader
    keeps the local threshold. Between a quarter and three eighths of the
    pages, the total allowance for broader hints increases linearly
    from zero to the file size. The per-group limits still apply.
    This uses only the count of remaining requests. Individual `read`,
    `submit` and `prepare` calls leave the length of the pass unknown.
    For aligned 8 KiB records, neighbouring starts are two pages apart.
    The local threshold applies until starts cover more than a quarter
    of the pages, which takes half the records in a packed file.
  - With finer direct alignment, the first range must be 256 bytes to
    1 KiB. Initial per-record hints need at least four jumps of a quarter
    of the shard or more in the first 16 gaps. Larger hints wait for
    starts on three quarters of the pages, averaging at most 1 KiB per
    new start page. The reader splits those hints into pieces of up to
    128 KiB because some drives fetched only that much on larger requests.

  Short loops and isolated strides rarely qualify. Within one history
  each area gets at most one round of accepted hints. These extra hints
  cover at most the smaller of 4 MiB and one slot per group. They can
  increase physical reads if the job stops partway through the file.
  Large hints can block, so up to two runtime workers can issue them
  together. They share the open file and finish before returning to the
  caller. Only the reader thread submits to the queue. While more than
  one area remains after a hint, cache probes include neighbouring pages
  inside the requested range unless the eight sample ranges are warm.
  Once every full area has an accepted hint, auto gives the reads two
  more groups to finish before checking for a cached shard. Even one
  missing full area keeps the usual 31-group interval. A shorter tail
  may never get enough requests to qualify.
  The history uses at most 512 entries (12 KiB on x86-64). It borrows
  no payload and disappears when the reader changes methods.

  On one cached shard that fits the mapping limit, batches of at least
  four ranges starting at 128 KiB or smaller favor a mapping, even
  when the ranges merge. Otherwise a cold buffered queue waits for two
  observations of cached pages before switching to synchronous reads.
  A cached region near the end of a pass can precede many cold reads.
  Other cached requests favor pread.

  CPU lookahead (`submit` or `for_each`) can use buffered io_uring
  from the first group on a cached shard larger than a slot. The first
  range must exceed 16 KiB and be at most 64 KiB. More than 32 independent
  reads must fit in the queue among the first 64 ranges after merging.
  This path needs eight available workers. For other groups starting
  above 16 KiB with room for eight independent reads, the reader can
  compare a mapping with the queue once. It waits for a shard's worth
  of mapped copies first to reduce the effect of initial page faults.

  The pread comparison covers loose files starting at 16 KiB when the
  catalogue exceeds the file budget, and separate indexed reads starting
  at 1 KiB. It needs at least eight requests and depth four.

  The comparison skips the first two synchronous batches and times the
  next six. It lets the ring settle for twenty batches before timing
  twenty more. The reader checks the Mojo runtime's worker count once,
  capped at the number of physical cores. It skips cached queue selection
  if that budget is less than half the physical cores or below two
  workers (three for a mapped shard).
  The timing includes the preceding callback in `for_each`, where workers
  can slow down the consumer. It excludes arbitrary delays between manual
  `submit` and `finish` calls. A losing first group gets a second check
  to account for worker startup. When the median cost per byte stays
  within 25% of the baseline, the reader allows up to four groups for
  the workers to settle. A ring that improves
  median time per byte by about 5% gets up to seven further groups of
  twenty real batches to confirm that it keeps up. Two consecutive
  groups averaging more than 15% above the synchronous baseline (ignoring the
  single slowest batch in each) restore that method. This catches sustained
  worker stalls even when most individual reads are quick. No extra
  payload is read. Cache sampling is advisory and mixed workloads can
  defeat it.
  A failed queue setup or direct open falls back to pread. A failed
  completion can retry only after draining all loans. After fallback
  the reader never tries another ring. A cached shard can still use
  a mapping after the usual residency checks. A failed mapping leaves
  the reader on pread.
  Inspect `method()`, `fallback_reason()` and `stats()`. Counts cover attempts,
  including failed and discarded requests. They count logical bytes,
  independent of physical storage and cache hits. `mapped_bytes` counts
  bytes copied from a mapped file into the packed destination.
  `borrowed_bytes` counts bytes provided directly from a file mapping.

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
work. Reading borrowed bytes can trigger page faults. The final columns count
accepted read-ahead hints, bytes copied from a mapping, bytes borrowed
in place and bytes covered by accepted hints. Use enough
batches for the requested tail. CPU time is
process time. High-water memory and open descriptors include the whole
process, including other readers held for reuse. Cold runs call fsync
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

## Device delivery

Create a `BatchFeed(ctx, reader)` once per device. Its two alternating
slots each reserve `reader.max_bytes()` bytes of host memory and up to
that many device bytes, plus sample boundaries. Set `slots` from 1 to 16.
Each feed borrows the same reader for individual calls. It does not own
another ring or file cache. A reader used only for GPU delivery allocates
no CPU result slots.

`feed.for_each(reader, requests, batch_size, body)` calls the body on
consecutive groups including a final short group, then waits for queued
work. Empty samples still appear. For an unbounded sampler, use
`feed.send(reader, requests, body)` once per batch. Call
`feed.synchronize()` before inspecting results or releasing resources
used by queued work. Dropping the feed drains outstanding work. Do not
interleave this with an unfinished CPU submit.

For a training step that waits for several devices, split `send` into
`feed.prepare(reader, requests)` and `feed.consume(body)`. The first
call completes the disk reads and returns the reader. The second enqueues
the upload and invokes the callback. A feed holds at most one prepared
batch. Use `cancel()` to discard it and drain earlier work. A second
`prepare` raises until the first is consumed or cancelled. Synchronizing
alone preserves prepared input.

When you know the next whole-file group, you can pass
`feed.prepare(reader, requests, following=next_group)`. On Linux after a
ring failure the reader can ask the page cache for these files as soon
as it finishes the current reads. Each feed can name its own next group
even when another feed uses the reader in between. The advice covers at
most one batch per call, within `max_bytes`, `max_samples`, `max_open` and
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
without blocking the host. Inspect `overlaps()` or set `overlap=False` for one stream.
With a single stream, stream order alone protects the device storage.
Shared slots skip the copy and move the reuse event after the callback. Require sharing with `share=True`.
This is host staging, including with O_DIRECT. A read failure never delivers
an incomplete batch. Earlier callbacks may already have run. Callback errors
drain both streams before propagating. A failed fence must succeed before
the next refill. After a terminal disk wait failure reopen both the reader
and feed. An outstanding kernel loan prevents reuse even by another reader.
