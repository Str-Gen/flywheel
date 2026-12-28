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
| CPU use | `Batch` borrows both spans from the completed slot. It holds a reference to the source mapping for an in-place result | Last use of the borrow before the next mutating call. Copy a slice to retain it |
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

## Queued reads

On a 9955WX, a separate diagnostic build logged requested piece size,
completion length and bytes sent to the bounce copy at the completion
site in io_uring 0.3.0. The counts describe the queue boundary.
These diagnostic runs preceded the later GPU read-ahead change.
Use storage counters separately to assess traffic to the drive. Each
row has 4,096 records, depth 128 and groups of 64
(128 for tokens). Fixed 4 KiB records are sequential, the others shuffled.
The buffered queue requested and returned exactly the useful bytes in
each case and took no bounce copies.

| Direct control | Useful B | Pieces | Requested B | Returned B | Copied B |
| --- | ---: | ---: | ---: | ---: | ---: |
| Loose 4 KiB | 16,777,216 | 4,096 | 16,777,216 | 16,777,216 | 0 |
| Packed 4 KiB | 16,777,216 | 64 | 16,777,216 | 16,777,216 | 0 |
| Tokens 4 KiB | 12,584,960 | 4,094 | 14,676,992 | 14,676,992 | 12,584,960 |
| Images 64 KiB | 201,324,544 | 4,096 | 202,371,072 | 201,324,544 | 201,324,544 |
| Vision 64 KiB | 201,324,544 | 4,094 | 203,416,576 | 203,416,576 | 201,324,544 |
| Robot 32 KiB | 100,728,832 | 4,096 | 101,187,584 | 101,187,584 | 65,536 |
| Sparse 128 KiB | 16,777,216 | 4,096 | 18,874,368 | 18,874,368 | 16,777,216 |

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

Separate debugger runs counted calls to the Mojo runtime's aligned
allocator and free function. They compared 10 and 20 repetitions after
10 warmups. With 32 long paths, 4 KiB per file and room for 64 handles,
320 more reads added zero calls for pread, buffered and direct queues.
With 16 handles, the same extra reads added 0, 960 and 1,280 allocations
respectively. Reusing the catalogue's path storage removed 640 allocations
from that pread case. The queued methods still allocate shared handles
when files turn over. An outstanding queued batch of 32 raised the region's
reference count from 1 to 33, or 17 when the file limit forced an early
drain. Cancellation returned it to 1.

After eviction, a nonempty file shorter than 2 GiB can leave its size
in the existing four-byte index. A separate `strace -c` run on each of
the 9955WX and 5950X used 256 files of 4 KiB, 16 open slots and 11
sequential passes. All 2,816 opens were still necessary. Auto, pread,
buffered and direct queues made 256 `lseek` calls each, down from 2,816.
Mapped reads made 3,072 instead of 5,632, preserving one size check per
file in each pass before touching a mapping. The experiment counted
these calls separately from the throughput measurements.

On the first 9955WX, a separate run read a warm 4 MiB mapping in
64 ranges per batch. A contiguous batch raised the mapping's reference
count from one to two. Submitting another on the same mapping raised it
to three and cancellation returned it to two. Permuting those ranges
required packing and kept the count at one. With both layouts, adding
100 batches after warmup added no calls to the Mojo aligned allocator
or free function. The mapping itself needs one shared owner allocation.

On the second RTX 5080, 20 and 30 total sends through two 128 KiB slots
each made two driver host registrations and two unregisters. Both
registrations ended before unmapping. The pinned cases made 20 and 30
async host-to-device copies, respectively, including when only half the
slot was used. The shared cases made none. Whole-process stream
synchronizations stayed at nine in the pinned case while event waits
rose from 16 to 26. The two-slot runs made 19 aligned allocations and
19 frees regardless of length. These counts exclude internal driver
and kernel allocation. They don't imply that a sub-buffer or a driver
operation is free.

See the [resource limits](batches.md#limits) for sizing. Two default
pinned slots reserve 16 MiB on the host and 16 MiB on the device per
feed. A GPU-only reader doesn't reserve separate CPU result slots.
The default direct queue can additionally require about 16 MiB of
bounce capacity plus alignment. These are bounds from the configured
sizes. Process high-water marks also include the runtime, fixtures,
mappings, page rounding and any comparison readers.
