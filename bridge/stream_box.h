// stream_box.h - C ABI bridge from the native acquisition worker into a sharedbox SharedStream.
//
// This header is the entire interface the Rust extension (src/lib.rs) uses to write FIFO samples
// directly into a reserved SharedStream slot from a GIL-free worker thread. It deliberately keeps a
// tiny, trivial-to-FFI surface (plain C), so that no Python object is ever touched on the hot path.
//
// Status codes mirror sharedbox::v3::status (core.hpp):
//   ok=0 exists=-1 not_found=-2 layout=-3 schema=-4 corrupt=-5 lock_timeout=-6 timeout=-7
//   no_slot=-8 range=-9 os=-10 kind_mismatch=-11 foreign=-12 busy=-13 ended=-14 interrupted=-15
//   released=-16 metadata_full=-17 unsupported=-18
enum sbox_status {
    SBX_OK = 0,
    SBX_E_EXISTS = -1,
    SBX_E_NOT_FOUND = -2,
    SBX_E_LAYOUT = -3,
    SBX_E_SCHEMA = -4,
    SBX_E_CORRUPT = -5,
    SBX_E_LOCK_TIMEOUT = -6,
    SBX_E_TIMEOUT = -7,
    SBX_E_NO_SLOT = -8,
    SBX_E_RANGE = -9,
    SBX_E_OS = -10,
    SBX_E_KIND = -11,
    SBX_E_FOREIGN = -12,
    SBX_E_BUSY = -13,
    SBX_E_ENDED = -14,
    SBX_E_INTERRUPTED = -15,
    SBX_E_METADATA_FULL = -17,
    SBX_E_UNSUPPORTED = -18,
};

#ifdef __cplusplus
extern "C" {
#endif

// Opaque handle owning a sharedbox stream plus the sender claimed on it.
typedef struct sbox_sender sbox_sender;

// Item layout is *not* fixed: it is derived from the stream's schema (the tuple[seq:uint64,
// samples: array[uint64] of MaxShape((MAX,))] description the stream was created with on the Python
// side). Use the getters below to read the member offsets for a given stream instead of assuming
// constants; alignment padding the type description introduces is reflected in them (e.g. a 64-byte
// max-array shape line can push the samples to offset 128, giving an item_size as large as 192).
//
// The offsets are all relative to the item span returned by sbox_begin, which is the same frame the
// reader's decode uses: seq at SEQ_OFF, the 64-byte max-array shape line at SHAPE_OFF (its first
// word is the element count), and the element bytes at SHAPE_OFF + 64.

// Offset of the uint64 sequence number within the item span.
unsigned long long sbox_seq_offset(const sbox_sender *h);
// Offset of the 64-byte shape line (the max-array field) within the item span.
unsigned long long sbox_shape_offset(const sbox_sender *h);
// Offset of the first sample element byte within the item span (= shape_offset + 64).
unsigned long long sbox_data_offset(const sbox_sender *h);

// Take over the stream capsule from Python (the same contract stream::from_capsule documents):
// capsules == the sbx_handle* the PyCapsule "sharedbox_stream" wraps. The caller must compare the
// schema hash (pass zero to validate the supported acquisition shape alone); on mismatch
// SBX_E_SCHEMA is returned. Acquisition consumes the capsule even on schema rejection.
// A null/foreign capsule returns null (cb_status_out set to the code).
sbox_sender *sbox_acquire(void *capsule, unsigned long long expected_schema_hash, int *cb_status_out);
sbox_sender *sbox_acquire_checked(void *capsule, unsigned long long expected_schema_hash,
                                 unsigned long long required_samples, int *cb_status_out);

// Bytes of one item for this stream (fixed, includes the 64-byte shape line and the max payload).
unsigned long long sbox_item_size(const sbox_sender *h);
unsigned long long sbox_max_samples(const sbox_sender *h);
unsigned int sbox_reader_count(const sbox_sender *h);
int sbox_prepare(sbox_sender *h, unsigned long long seq, unsigned int n);

// Reserve the next slot and return a pointer to its item span. cb_status_out is set on failure.
// On success the span is item_size() bytes writable by the caller. Calls must not overlap (single
// writer); publish or abandon hands the reservation back before begin may be called again.
unsigned char *sbox_begin(sbox_sender *h, double timeout_s, int *cb_status_out);

// Finish the reserved slot and publish it; returns its position. cb_status_out set on failure.
long long sbox_publish(sbox_sender *h, int *cb_status_out);

// Give the reserved slot up without publishing it.
void sbox_abandon(sbox_sender *h);

// Encode one FIFO sample (seq, samples[0..n)) into the next slot and publish it. Returns the position.
// This is the GIL-free hot path the acquisition worker uses for the fixed acquisition schema.
long long sbox_send_samples(sbox_sender *h, unsigned long long seq,
                            const unsigned long long *samples, unsigned int n,
                            double timeout_s, int *cb_status_out);

// Release the sender and destroy the handle. Safe to call at most once per handle.
void sbox_close(sbox_sender *h);

#ifdef __cplusplus
}
#endif
