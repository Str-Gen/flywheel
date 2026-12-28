# DeviceLink in detail

The [README](../README.md#move-buffers-between-two-gpus) has a complete
example. This page covers the transfer contract, the staging strategy and
the tests. Results are in [benchmarks](benchmarks.md#two-device-fallback).

A call completes the work already on both streams, copies the data and
waits for both consumers. Use one exclusive caller until it returns. No
kernel here dereferences a remote device pointer.

- `send(src, dst)` accepts either direction. `exchange(send_a, send_b,
  receive_a, receive_b)` sends each source to the opposite device. Lengths
  must match in each direction. Empty and offset views are allowed.
- Use buffers allocated by the exact contexts passed at construction.
  Separate contexts on a single device are supported for explicit staged
  tests. Every receive range must be disjoint from all other ranges,
  including through external aliases. The link rejects detectable overlaps
  and wrong owners before starting either copy. A runtime transfer failure
  can leave partial data in a destination. The link still attempts every
  stream fence. It returns the first enqueue error or, if all submissions
  succeeded, the first completion error. After submission, a failed wait
  gets one more attempt. If completion still cannot be established, the
  process aborts before the caller can reuse buffers still in flight.
  A wait failure before submission raises immediately after both streams
  have been checked. The link has no transfer in flight at that point.
- `auto` chooses MAX device copies when both peers report access and uses
  pinned host memory otherwise. `peer` requires bidirectional capability.
  `uses_peer()` identifies the selected policy. Measure link counters
  separately to verify the route on a machine.
- `staged` uses reusable pinned windows. The default `window_bytes` is
  16 MiB per direction, rounded down to an element boundary. Each active
  direction grows on demand. `staged_bytes()` returns the retained payload
  capacity. A one-way call uses one window. Both directions can progress
  together during a two-way call. `link.fresh()` makes a second link on the
  same two contexts, with empty staging buffers.
- With at least 2 MiB in the window and in the larger message, the link
  tries to create an upload stream per device. Three slots share the same
  window. The link targets three to six chunks, one per MiB rounded
  up within that range. A chunk cannot exceed 2 MiB or one third of
  the window, so a transfer can take more steps. A download must finish
  before the corresponding upload starts.
  The upload must finish before that slot can be overwritten. Per-slot MAX
  events allow other slots to progress. A call still drains all four streams.
  Set `overlap=False` for two streams and a single slot. The link also uses
  this path if the additional streams or events cannot be created. A failed
  transfer is never retried automatically.
- `staging_slots()` reports retained capacity per active direction. Zero
  means no staging memory, one means ordinary staging and three means
  large messages can overlap. A subsequent small message uses a single
  slot and leaves the extra resources available. Reuse the link across
  calls with the same contexts to amortize registration.

Run `pixi run --locked test-link` and `pixi run --locked test-link-package`
on a single GPU. On a two-device system also run both tasks with `1 peer`
and `1 staged` after the task name. The arguments select the second GPU
ordinal and the transfer policy. Source and package tests exercise byte,
integer and FP32 payloads, unequal sizes, short final chunks, allocation
reuse, adjacent views and rejection before mutation. Append
`--require-overlap` after `0 staged` or `1 staged` to require the
multi-slot path. Both tests also exercise `overlap=False`.
