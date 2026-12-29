# Where the bytes go

The catalogue owns the paths. The caller owns the next requests and can
discard them when `submit` returns. Each slot has a list of boundaries in
logical order. An issue-order index can change which file opens first. It
doesn't move the payload. Reads into different parts of a slot never share
a writable byte. Overlapping inputs still get separate output ranges.

| Stage | What keeps it live | What permits reuse |
| --- | --- | --- |
| Open file | File cache and a shared reference per queued operation | A drained generation can be evicted |
| Kernel write | A loan owns a reference to the region and its disjoint destination | Collect the completion, including any error. Publish only after every read succeeds |
| CPU use | `Batch` borrows both spans from the completed slot. The slot holds a reference to the source mapping for an in-place result | Last use of the borrow before the next mutating call. Copy a slice to retain it |
| Pinned upload | Feed owns the slot and registration | The upload event releases the host bytes. A separate consumer event or stream order protects the device bytes |
| Shared device view | The device aliases the host pages | The event **after** the last consumer operation releases the host slot |
| Error or drop | An outstanding loan or GPU fence still protects the pages | Cancel and drain. A lost kernel completion quarantines the queue. A failed final GPU drain aborts before freeing live pages. See [failure handling](file-windows.md#terminal-failures) |

`pread` and buffered io_uring copy from the page cache into the final
positions. A single merged interval can serve a CPU batch directly
from the file mapping. The slot holds its own reference until the
reader replaces or discards the result. The next submission can
evict the mapping from the cache without invalidating `current()`.
All other mapped batches copy each requested byte once into the host
slot. A CPU FileWindows mapping can also be consumed in place.
Direct I/O can require aligned scratch and a copy. All device paths use
host storage. A pinned slot sends the useful prefix once per upload.
The shared path has no explicit payload upload. It can still generate
bus traffic on a discrete GPU.

On a mapped read, `stats().borrowed_bytes` counts bytes supplied in
place. `mapped_bytes` counts copies into the destination. A hint can
affect the page cache without filling any destination. Its requested
length contributes to `hint_bytes` only if the kernel accepted the hint.
None of these counters measures physical disk or PCIe traffic.

## Queued reads

On the first 9955WX and the 5950X, a separate build of Flywheel `0e3bea1` logged
requested piece size, completion length and bytes sent to the bounce
copy at the completion site in io_uring 0.3.0. The counts describe
the queue boundary.
Use storage counters separately to assess traffic to the drive. Each
row has 4,096 records, depth 128 and groups of 64
(128 for tokens). Fixed 4 KiB records are sequential, the others shuffled.
The buffered queue requested and returned exactly the useful bytes in
each case and took no bounce copies on either machine.

The first table is for the 9955WX. Its local filesystem reported
512-byte offset and 4-byte memory alignment through `DirectFile`.

| Direct control | Useful B | Pieces | Requested B | Returned B | Copied B |
| --- | ---: | ---: | ---: | ---: | ---: |
| Loose 4 KiB | 16,777,216 | 4,096 | 16,777,216 | 16,777,216 | 0 |
| Packed 4 KiB | 16,777,216 | 64 | 16,777,216 | 16,777,216 | 0 |
| Tokens 4 KiB | 12,584,960 | 4,094 | 14,676,992 | 14,676,992 | 12,584,960 |
| Images 64 KiB | 201,324,544 | 4,096 | 202,371,072 | 201,324,544 | 201,324,544 |
| Vision 64 KiB | 201,324,544 | 4,094 | 203,416,576 | 203,416,576 | 201,324,544 |
| Robot 32 KiB | 100,728,832 | 4,096 | 101,187,584 | 101,187,584 | 65,536 |
| Sparse 128 KiB | 16,777,216 | 4,096 | 18,874,368 | 18,874,368 | 16,777,216 |

On the 5950X the filesystem reported 4,096 bytes for **both**
alignments. Useful bytes and piece counts were identical. The direct
queue needed the following buffers. Each count includes any final
short completion in that pass.

| Direct control | Requested B | Returned B | Copied B |
| --- | ---: | ---: | ---: |
| Loose 4 KiB | 16,777,216 | 16,777,216 | 0 |
| Packed 4 KiB | 16,777,216 | 16,777,216 | 0 |
| Tokens 4 KiB | 29,347,840 | 29,345,792 | 12,584,960 |
| Images 64 KiB | 209,711,104 | 201,324,544 | 201,324,544 |
| Vision 64 KiB | 218,087,424 | 218,085,376 | 201,324,544 |
| Robot 32 KiB | 104,857,600 | 104,857,600 | 94,437,376 |
| Sparse 128 KiB | 33,554,432 | 33,554,432 | 16,777,216 |

In the robot layout, the 64-byte state samples shift the destination
of the following camera samples. Many of these destinations work with
4-byte memory alignment but need a bounce copy at 4,096 bytes.

The two fixed layouts illustrate exact coalescing. A batch that is
contiguous in both orders takes one request. Deliberately reading a gap
would also need somewhere to put it. No such packing pass is required.

## Allocations and registration

On Linux, Flywheel requests transparent huge pages for anonymous staging
areas of at least 2 MiB in `FileWindows`, `HostWindow` and `BatchFeed`.
This can reduce the cost of first touching or registering the pages.
The kernel can ignore the hint. Slot capacity, payload length and file
mappings are unchanged. CPU batches leave page size to the system so
that a small read can touch only a small part of a large slot.

In a separate comparison during development, creating and synchronizing
a two-slot pinned feed with 8 MiB per slot took 1,162 µs without the
hint and 446 µs with it on the first RTX 5080. On the RTX 5090 those
times were 3,970 and 1,014 µs. These are medians of 33 setups per
configuration after initializing the device context. A separate
`smaps_rollup` check showed 16 MiB of anonymous huge pages with the hint
and zero without it on both hosts.

Separate debugger runs counted calls to the Mojo runtime's aligned
allocator and free function. They compared 10 and 20 repetitions after
10 warmups. With 32 long paths, 4 KiB per file and room for 64 handles,
320 more reads added zero calls for pread, buffered and direct queues.
With 16 handles, the same extra reads added 0, 960 and 1,280 allocations
respectively. Reusing the catalogue's path storage removed 640 allocations
from that pread case. The queued methods still allocate shared handles
when files turn over. An outstanding queued batch of 32 raised the region's
reference count from 1 to 33, or 17 when the file limit forced an early
drain. Cancellation returned it to 1. In both tests the first read
allocated one slot with room for 32 samples. A separate submission
before cancellation needed a second slot of the same size.

With an explicit mapping and the same 32 separate files, 320 more
reads added 320 allocations and 320 frees at either handle limit.
The reader keeps one current file mapping. Each change of file in
this workload needs a new shared owner even when the descriptor is
still cached.

After eviction, a nonempty file shorter than 2 GiB can leave its size
in the existing four-byte index. A separate `strace -c` run on each of
the 9955WX and 5950X used 256 files of 4 KiB, 16 open slots and 11
sequential passes. All 2,816 opens were still necessary. Auto, pread,
buffered and direct queues made 256 `lseek` calls each, down from 2,816.
Mapped reads made 3,072 instead of 5,632, preserving one size check per
file in each pass before touching a mapping. The experiment counted
these calls separately from the throughput measurements.

On the first 9955WX, a separate run on `0e3bea1` read a warm 4 MiB mapping in
64 ranges per batch. A contiguous batch raised the mapping's reference
count from one to two. Submitting another on the same mapping raised it
to three and cancellation returned it to two. Permuting those ranges
required packing and kept the count at one. With both layouts, adding
100 batches after warmup left the total at 33 aligned allocations and
33 frees for both automatic and forced mapping. The mapping itself
needs one shared owner allocation.

On the second RTX 5080, 20 and 30 total sends from a buffered queue
through two 128 KiB slots each made two driver host registrations
and two unregisters. Both registrations ended before unmapping.
The pinned cases made 20 and 30
async host-to-device copies, respectively, including when only half the
slot was used. The shared cases made none. Whole-process stream
synchronizations stayed at nine in the pinned case while event waits
rose from 16 to 26. The two-slot runs made 19 aligned allocations and
19 frees regardless of length. These counts exclude internal driver
and kernel allocation. They don't imply that a sub-buffer or a driver
operation is free.

We also traced 30 sends of 64 KiB from the second half of a 128 KiB
file. Auto chose `pread`. Both auto and explicit `mmap` uploaded
1,966,080 bytes. The mapped run also copied exactly 1,966,080 bytes
from the file mapping into host slots and reported zero borrowed
bytes. These feed runs used `0e3bea1`.

In a 16-window `FileWindows` scan on the same GPU, the two upload
destinations alternated along with the two host addresses. With
`overlap=False` the same 16 transfers used one device destination.
The shared-window test completed a device read without an upload.
Across the nine feed runs and four window runs, all 26 registrations
ended before the corresponding unmaps. These traces check addresses,
lengths and release order separately from elapsed time.

See the [resource limits](batches.md#limits) for sizing. Two default
pinned slots reserve 16 MiB on the host and 16 MiB on the device per
feed. A GPU-only reader doesn't reserve separate CPU result slots.
The default direct queue can additionally require about 16 MiB of
bounce capacity plus alignment. These are bounds from the configured
sizes. Process high-water marks also include the runtime, fixtures,
mappings, page rounding and any comparison readers.

## What survives a failed wait

We tested these exits separately from timing. The probes used the
library from `0e3bea1`. We injected errors into individual test
processes and checked which calls saw them.

On all four Linux machines, we used `strace` to change the result of
`io_uring_enter` while reading 8 MiB at offset 13. Interrupting a
submission with `EINTR` still delivered every byte. Returning `EIO`
or accepting zero entries made an explicit queue report an error.
The next read succeeded. Auto recorded the range and retried with
pread. We checked both `BatchReader` and `FileWindows.read_into`.

With buffered io_uring, one failed wait recovered. We also failed two
consecutive waits, checking for `IORING_ENTER_GETEVENTS` in the trace.
The batch reader kept its previous result and refused new submissions.
The `read_into` process stopped before returning a buffer that might
still receive a kernel write.

On each of the three GPU hosts we made the CUDA registration call
return an error under a debugger. We tried refusing every call, every
second call and every third call. Feeds with both pinned and pageable
slots delivered the right bytes. Requiring shared pages failed when
registration failed. Across eight traces per GPU we counted 153 refusals
and 58 successful registrations, each followed by an unregister.

For both scoped GPU loops, we checked one stream, a separate upload
stream and shared pages. Each GPU ran six controls and 38 cases with a
single injected error in a copy, event operation or stream wait. We
checked every completed byte and reused the same reader and buffers
twice. In six of those cases the callback had already raised and its
error reached the caller. Eight more processes per GPU failed both
attempts to drain a stream. Each stopped at the
[borrowed-storage check](file-windows.md#terminal-failures).
