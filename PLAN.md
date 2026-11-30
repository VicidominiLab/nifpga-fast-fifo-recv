# Optional SharedStream acquisition flavour

Status: implemented locally, 2026-11-27; no publication. The optional `streambox`
feature exports the native reader and stream factory. The legacy reader remains.
The bridge validates layout/capacity, reads directly into reserved slots and
handles bounded backpressure, stop, reader loss and errors. SharedBox 0.12.x is
the supported header/capsule API (reader liveness uses its internal owner helper).

Validation: 15 Python lifecycle/interop tests and 6 Rust tests passed. BrightEyes
integration passed focused software checks and physical NI RIO0 normal captures:
1000x1000 at 0.5, 1, 10 and 100 us, and 200x200 at 2 us with 10 bins. Exact word
counts and no active SPAD overflow; dummy enabled, zero scan spans, lasers off.
Inactive DFD overflow is reported separately; DFD acceptance remains pending.
No speedup claim. Small-chunk batching is deferred to preserve the tested build.
Default-feature build and full application regression still require final review.

## Baseline

The repository was checked on 2026-11-27: version `0.102.2`, commit
`ed5b880`, with a clean working tree. The current reader uses Crossbeam and
supports Python 3.10 and newer.

Its acquisition path reads into a reusable Rust buffer, copies each chunk
into the queue, then copies queued chunks into a combined vector when Python
requests data. The NumPy getter transfers ownership of that combined vector
without another sample copy.

## Objective and compatibility

Add a separate, optional flavour that accepts a SharedStream created in
Python and reads NI FIFO samples directly into reserved stream slots from
the native worker thread.

Preserve the existing `NifpgaFastFifoRecv` constructor, lifecycle, queue
behavior, data getters, diagnostics, configuration tuple, and Python 3.10
support. Existing applications must continue working without installing
SharedBox. Keep the default build independent of the new C++ bridge.

This removes intermediate producer-side copies; it does not promise
end-to-end zero-copy or higher throughput. SharedStream consumers currently
copy samples out of the stream. Performance must be measured.

## Public API decision

Use a separate class, `NifpgaFastFifoRecvStreamBox`, with a required keyword
argument `stream=`. The supplied object is a SharedStream from the sharedbox
package. Do not add backend-dependent behavior to the existing class.

Implemented optional API:

```python
# Existing usage remains available.
fifo = NifpgaFastFifoRecv(...)

# Optional flavour; stream is created in Python before construction.
fifo = NifpgaFastFifoRecvStreamBox(
    ...,
    stream=stream,
    stream_timeout_ms=100,
)
fifo.thread_start()
# Each consumer receives through its own SharedStream reader.
fifo.thread_stop()
```

The new class exposes lifecycle, configuration, and diagnostic methods.
Consumers use SharedStream rather than `get_data*()`. It has no duplicate
Crossbeam output queue. Invalid or unsupported streams raise an error;
there is no silent fallback to the legacy backend.

The timeout above is illustrative. Select and document its default during
implementation; it must not imply protection against hardware FIFO overflow.

## Implementation sequence

### 1. Establish compatibility checks

- Run the existing Rust and Python tests before changing the code.
- Preserve existing constructor signatures, defaults, getter results,
  overflow reporting, and the ten-item configuration tuple.
- Verify legacy imports and usage without SharedBox installed.
- Retain builds without NI software and dynamic linking to the separately
  installed NI runtime. Do not bundle proprietary NI binaries.

### 2. Define the sample schema

- Provide a Python helper to create a compatible SharedStream.
- Define each item as a sequence number and a variable-length `uint64`
  sample array with a declared maximum capacity, using `MaxShape`.
- Document the native encoding, actual array length, and sequence semantics.
- Validate schema, layout version, dtype, byte order, alignment, maximum
  capacity, and compatibility with `fifo_reading_buffer` and `min_packet`
  before hardware acquisition begins.
- Keep maximum slot capacity fixed; each published array contains only the
  samples actually read, rounded to complete packets.

### 3. Prove native interoperability without hardware

- Pin a supported SharedBox release and verify that the required APIs are
  present in that release, rather than relying only on its main branch.
- Implement a small C++20 bridge exposing opaque handles and explicit
  operations to Rust. Do not let C++ exceptions cross the FFI boundary.
- Acquire the stream through its supported Python capsule interface while
  holding the GIL, validate its schema, then retain an independently owned
  native handle and claim the sender.
- Keep the stream handle alive for the entire lifetime of its sender and
  outstanding reservation. Define cleanup for every setup failure.
- Expose reservation, payload pointer and capacity, shape/metadata encoding,
  publication, abandonment, interruption, and cleanup through the bridge.
- Test Python creation -> native reservation -> synthetic write -> native
  publication -> Python reception, including variable-length arrays.
- Confirm that acquiring and using the native handle requires no Python
  callbacks or GIL acquisition in the sample acquisition loop.

This is the first implementation milestone. Complete it before modifying
the hardware acquisition path.

### 4. Implement the separate reader

- Reuse configuration validation and NI session setup where practical,
  without changing observable legacy behavior.
- Add the new class and worker in separate modules. Share internal helpers
  where useful; avoid duplicating the entire legacy class.
- Poll FIFO availability and round down to complete packets.
- Reserve a stream slot and expose its validated sample storage as the
  writable buffer passed to the NI read operation.
- Encode the actual sample-array length and sequence number, then publish
  only after the read succeeds.
- Abandon the reservation on read failure, cancellation, or other errors.
- Never retain or write through a slot pointer after publication or
  abandonment. Audit Rust slice validity, initialization, alignment, and
  aliasing at the FFI boundary.
- Avoid an intermediate sample vector, per-chunk sample allocation, and
  concatenation in this flavour.

### 5. Define backpressure, diagnostics, and lifecycle

- Initially stop acquisition and report an explicit error when reservation
  exceeds its configured timeout. Do not automatically release lossless
  readers or silently discard samples.
- Make reservation waits bounded or interruptible so shutdown can finish.
- Keep `thread_stop()` idempotent and release the GIL while joining.
- Expose running state, published chunk/sample counts, last error, and
  stream-full/timeout diagnostics. Distinguish unpublished samples already
  read from hardware from samples that were never read; do not invent an
  exact count of hardware losses.
- Open consumer readers before starting acquisition, using readiness
  synchronization for separate processes.
- Close the native sender on termination so consumers drain buffered items
  and receive end-of-stream.
- A closed sender ends that stream permanently. Reject restart with the
  ended stream clearly; require a fresh stream and reader instance for a
  new acquisition. Leave legacy restart behavior unchanged.
- Handle destruction and interpreter shutdown without leaking a running
  worker or allowing the native stream to be freed while still in use.

### 6. Package the optional flavour

- Gate bridge compilation behind a Cargo feature; the default build does
  not need SharedBox headers or a C++ compiler.
- Prefer a companion extension distributed from this repository, with a
  distinct module/distribution name and installable through a `streambox`
  extra on the base package. Determine its final import path during this
  step; the public class name remains as proposed above.
- Avoid overlapping installed files between base and companion wheels.
- Keep SharedBox out of base runtime/build dependencies. The companion
  declares its supported SharedBox range and Python 3.11+ requirement.
- Resolve shared Rust code through an internal crate/module arrangement
  that also works in source distributions, not only repository builds.
- Include required open-source license notices for any bundled bridge
  dependencies or headers.
- Add companion build and artifact checks while retaining the existing
  base wheel matrix for CPython 3.10-3.14.

### 7. Validate correctness and performance

Use meaningful hardware-free tests with a synthetic FIFO source to cover:

- Exact sample order, sequence numbers, partial chunks, variable array
  lengths, packet alignment, and repeated ring wraparound.
- Invalid schemas, closed streams, competing senders, and setup cleanup.
- A full stream with a stalled lossless reader, timeout reporting, and
  shutdown while waiting for a reservation.
- Read errors and abandoned slots: no partially written item is published.
- Separate spawned consumer processes, multiple readers, and lossy/latest
  readers that do not block acquisition.
- Native handle lifetime, explicit close, repeated stop, worker cleanup,
  and end-of-stream behavior.
- Existing legacy behavior with the optional dependency absent.

Run the existing Rust and Python suites, companion integration tests, and
wheel checks. Runtime imports of the NI-linked extension require NI's DLL;
keep the bridge test harness independently executable without NI hardware
or the runtime where practical.

Finally compare the current Crossbeam reader against the native stream
flavour with identical input rates and batch sizes. Measure sustained
throughput, CPU usage, latency, memory consumption, allocation behavior,
and overflow. Use synthetic data first, then real NI hardware. Report
producer and consumer costs separately and do not claim a speedup before
measurement.

## Completion criteria

- Existing applications and base installations continue working.
- Python can supply a compatible stream and native acquisition fills its
  slots without an intermediate sample copy.
- Stream errors are explicit, shutdown is bounded, and ownership is tested.
- Separate processes can receive complete, correctly ordered batches under
  their selected reader policies.
- Documentation includes installation, stream creation, reader readiness,
  consumption, backpressure, shutdown, and fresh-stream restart examples.
- Benchmarks state observed benefits and limitations.

## Upstream references

- [Native stream handoff](https://github.com/jacopoabramo/sharedbox/blob/main/docs/how-to/accept-a-stream-in-cpp.md)
- [Native stream slot API](https://github.com/jacopoabramo/sharedbox/blob/main/include/sharedbox/stream.hpp)
- [Reader modes, variable shapes, backpressure, and lifecycle](https://github.com/jacopoabramo/sharedbox/blob/main/docs/how-to/send-items-through-a-stream.md)
- [SharedBox package requirements](https://github.com/jacopoabramo/sharedbox/blob/main/pyproject.toml)

These links describe the upstream main branch inspected during planning.
Confirm the selected released version before implementing the bridge.
