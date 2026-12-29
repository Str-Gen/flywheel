# How BatchReader chooses a method

Start with [ordered batches](batches.md) for the API, resource limits
and examples. These choices describe the Linux implementation of
`method=.auto`. They can change between releases. A reader uses its own
input and timings. It runs no separate calibration workload.

| Observation | Typical choice | Reason |
| --- | --- | --- |
| Small job or short sequential reads | `pread` | Avoid queue startup and let the kernel read ahead |
| Cold, widely separated ranges or many large files | Direct I/O when alignment permits | Limit page-cache traffic |
| Cold small records in one shard | Buffered io_uring, sometimes with page hints | Overlap independent reads without direct I/O padding |
| Cached compact shard | Mapping | Borrow one contiguous interval or pack just the requested bytes |
| Cached files, or many independent records with CPU work to overlap | Positioned reads or a buffered queue | Compare on the actual batches when the choice is close |
| Ring unavailable | `pread`, with hints for scattered cold reads | Keep going under a restricted kernel. Cached shards can still use a mapping |

The reader decides **between** batches. It starts with positioned
reads. On other platforms it stays there unless you select an explicit
method. The [single-file scan policy](file-windows.md#automatic-selection)
is separate.

## Check the cache without reading the data

On Linux the reader normally samples the first requested page with
`mincore` every 32 batches. It skips groups of fewer than four requests
when the first range is small. A compact shard has one file within the
[mapping limit](batches.md#limits), at least four requests and an
explicit first range of at most 128 KiB.

For a compact shard or when leaving queued or hinted reads, the first
indexed probe can cover up to 256 pages. A header can be hot while
the body is cold. Before mapping, the reader checks the extremes and
middle request among the first 64 entries. When a scattered group
of eight or more ranges has cold gaps, the reader can also sample
eight requests spread across this prefix, up to 256 pages each.

The reader checks that Linux exposes misses before promoting a shard.
It queries a page beyond EOF without dereferencing it. It checks the
next group again after selecting a mapping, in case the access pattern
changes. Later checks can sample the live mapping and the interval
can grow to 128 batches. When it opens a mapping for several disjoint
reads, the reader can ask Linux to suppress read-ahead on page faults.
Explicit `.mmap` keeps the kernel's usual read-ahead.

Residency can change after any probe. Cache hits, file alignment and
historical costs are hints. Every chosen method still checks the
requests and delivers them in their original order.

## Cold files and ranges

Large cold requests favor direct I/O. The first cold indexed file can
supply an alignment estimate through `DirectFile`. Every direct request
still respects its own file's constraints.

- Adjacent ranges merge only when they are also adjacent in the output.
  The reader estimates the first contiguous run up to one direct piece
  (512 KiB). Shorter runs favor `pread`. Sending one range per call
  also allows buffered read-ahead for consecutive ranges below 256 KiB.
- With page-sized direct alignment, the reader favors buffered I/O for
  unaligned ranges, adjacent runs and shuffled aligned 4 KiB pages.
  It can also use the buffered queue for shuffled aligned 8 KiB records
  in a compact shard when group size and depth are both at least 32
  and the [dense shuffle checks](#dense-shuffles) apply.
- Small scattered ranges favor buffered io_uring, sometimes with hints
  above 1 KiB. Cold whole files up to 4 KiB favor `pread` with hints.

### Short shuffles

A small shuffle can finish before a queue pays off. If the file fits
in one slot and at most 8 MiB, the reader can use `pread` with exact
range hints. This applies to groups of 8–32 within the depth limit
when the first record is at least 16 KiB and starts or ends off a
4 KiB boundary. The reader also looks for an adjacent pair at the
start of a larger shuffle in any compact shard.

In either case at least half the first 64 requests (or the group if
shorter) must start independent runs, with at least three runs. For a
first range of at least 4 KiB the span must exceed twice the estimated
bytes at that size. Four jumps of at least a quarter of the file in
the first 16 gaps also qualify. This leaves local swaps and short
strides to kernel read-ahead. For groups of eight or more, the reuse
check below can detect an early return to cached data.

### Repeated requests

Direct reads can leave no trace in the page cache. To recognize short
loops, the reader can buffer the first group when it contains at least
four requests, starts at 4–128 KiB and has depth four or greater. This
applies to whole files with at least four open slots and at most 65,536
paths, or to groups of eight or more scattered ranges in a compact
shard up to 256 MiB.

When the first indexed range starts and ends on 4 KiB boundaries, the
reader can keep up to eight groups on the buffered path. It estimates
the group count from the first range, allowing for up to 256 samples
and half a slot. With direct alignment of at least 4 KiB the byte
allowance grows to two slots. This calculation caps the slot size at
8 MiB and always allows the first group. It allocates no additional
slots and makes no requests for future groups.

A bitset of at most 8 KiB records file indices or 4 KiB start blocks
for up to 256 samples per group. If at least three quarters of the
first 32 requests (or the group if shorter) revisit those locations,
the reader checks whether the first buffered page survived. If so it
tries buffered reads again. Observed eviction can end this trial.

## Page hints

`POSIX_FADV_WILLNEED` asks Linux to start fetching pages into its
cache. Refusal is harmless. `stats().hints` counts accepted calls and
`hint_bytes` sums their requested lengths, including repeats. Measure
physical traffic separately. Explicit `.pread` skips these hints.

Ordinary hints cover requested ranges in groups limited by `depth`
and the file budget. With `pread` and whole files, `for_each` can
start fetching part or all of one more group. The requests still
to read and the extra hints together must fit both limits. A pending
cache check stops the extra hints. Cancellation can leave pages warm.

- A CPU reader starts this lookahead after the first callback. With
  spare capacity it increases the lead by a quarter of a batch at a
  time. When the current reads occupy the available slots, it can use
  the freed capacity as soon as they finish, growing the lead by an
  eighth of a batch instead. Both increments round down with a minimum
  of two files. This spreads the cost of opening files over several
  batches. The reader still uses just one payload slot.
- A GPU feed can hint the current and following groups together before
  it waits for a slot. The hints cannot change a busy slot's bytes or
  metadata. See [device delivery](batches.md#device-delivery) for
  `prepare` and `following`.

### Dense shuffles

On Linux with 4 KiB pages, a cold buffered queue can warm nearby
ranges in one compact shard of 4–256 MiB. This needs at least 32
requests, depth 16 and 512 KiB per slot. The reader tracks distinct
start pages for records of 256 bytes to 12 KiB in the first 256
samples of each group. Its history holds at most 512 entries (12 KiB
on x86-64) and disappears when the reader changes methods.

For records up to 4 KiB and the aligned 8 KiB case above, hints can
start with just the requested ranges. They stop when few new pages
appear. If that happens after one to eight groups with fresh starts,
the reader checks the next group for a cached working set. With 4 KiB
direct alignment and an open shard, two runtime workers can split a
sorted group of at least 32 exact hints. The reader thread submits
to the queue after both finish.

After eight groups with fresh starts, a dense shuffle can qualify
for larger hints. The reader looks for both neighbouring starts
and a wide spread in the current group. Each 512 KiB area must be
requested in this group and have at least two observed start pages.

- With 4 KiB direct alignment, requests should cover over an eighth
  of the file by byte count, or start on at least a third of its
  pages (a quarter for records averaging at most 1 KiB per new start
  page). Below both thresholds, a dense region within a larger shard
  needs at least 48 of its own 128 start pages. That local threshold
  also applies for the first 16 groups if requests average at most
  4 KiB per new start and cover at most a quarter of the pages.
  For aligned 8 KiB records, neighbouring starts are two pages apart.
  The local threshold applies until starts cover more than a quarter
  of the pages, which takes half the records in a packed file.
- With finer direct alignment, the first range must be 256 bytes to
  1 KiB. Initial per-record hints need at least four jumps of a quarter
  of the shard or more in the first 16 gaps. Larger hints wait for
  starts on three quarters of the pages, averaging at most 1 KiB per
  new start page. The reader splits those hints into pieces of up to
  128 KiB because some drives fetched only that much on larger requests.

The CPU and device versions of `for_each` know how many requests
remain. Each can add at most one observed start page. If the total of
observed starts and remaining requests covers at most a quarter of the
pages, only dense local areas qualify. Between a quarter and three eighths
the broad hint allowance grows linearly from zero to one file's worth
of bytes. Prior accepted area hints count against that allowance.
Individual `read`, `submit` and `prepare` calls leave the pass length
unknown. The reader retains no request list to make this decision.

Each area gets at most one round of accepted hints per history.
Together they cover at most the smaller of one slot or 4 MiB per
group. These hints can increase physical reads if the job stops
early. Up to two runtime workers can issue them while the queue reads
the current group. Both finish before returning to the caller.

Even one unhinted full area keeps the usual 31-group countdown before
the next cache check. While more than one area remains, probes can
include neighbouring pages unless eight sampled requests are already
warm. After the final full area receives a hint, the reader allows
two more groups before checking again. A shorter tail may never get
enough requests to qualify.

## Cached reads and CPU overlap

A compact cached shard favors a mapping, including for a single
merged run. For other inputs the reader normally uses `pread`. A
buffered queue can still benefit from cache hits, so it waits for two
observations before leaving a cold run of queued reads. A few cached
pages near the end of one pass can precede many cold reads in the next.

With CPU lookahead (`submit` or `for_each`), the reader can choose
buffered io_uring from the first group on a cached compact shard larger
than one slot. The first range must exceed 16 KiB and be at most
64 KiB. More than 32 independent reads among the first 64 ranges must
fit in the queue after merging. This path needs eight available workers.

In other cases the reader can compare the queue with a synchronous
method on real batches.

- On a compact shard with CPU lookahead, the mapping comparison needs
  a first range above 16 KiB and room for eight independent reads.
  It waits for a shard's worth of mapped copies to reduce the effect
  of initial page faults.
- The `pread` comparison covers loose files starting at 16 KiB when the
  catalogue exceeds the file budget, and separate indexed reads starting
  at 1 KiB. It needs at least eight requests and depth four.

The reader checks the Mojo runtime's worker budget once, capped at
the number of physical cores. It skips the queue trial below half the
physical cores or below two workers (three for a mapped shard).
It times actual batches, including the preceding CPU callback when
workers can compete with it. Manual delays between `submit` and
`finish` are excluded.

The synchronous baseline skips two groups and times six. The queue
gets twenty groups to settle, then twenty timed groups. A loss gets
a second check. If the median cost per byte stays within 25% of the
baseline, up to four groups of twenty allow for worker startup.

A queue improving median time per byte by about 5% gets up to seven
more groups of twenty to confirm that it keeps up. Two consecutive
groups averaging more than 15% above the synchronous baseline, after
excluding each group's slowest batch, restore that method. This catches
sustained stalls even when most individual reads are quick.

## When a method fails

Failed queue setup or a direct open allows a switch to `pread`. A
failed completion can retry only after draining all loans, even when
file eviction causes the wait. The reader never tries another ring
after fallback. Cached compact shards can still use a mapping after
the usual probes. A failed mapping leaves the reader on `pread`.

Scattered cold reads after fallback use hints. The reader checks up to
two returns to the first shard. Nearby forward steps within twice the
first range length leave read-ahead to the kernel for sequential or
interleaved scans. A [terminal wait failure](file-windows.md#terminal-failures)
requires a new reader.
