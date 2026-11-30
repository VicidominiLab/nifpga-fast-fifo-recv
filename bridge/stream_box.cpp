// stream_box.cpp - implementation of the stream_box.h C ABI on top of sharedbox's C++ header API.
//
// Build against the installed SharedBox headers (this is optional: the crate builds without it and the
// default build never links this translation unit).
#include "stream_box.h"

#include <sharedbox/stream.hpp>
#include <sharedbox/sharedbox_c.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>
#include <limits>
#include <cmath>
#include <atomic>

namespace sb = sharedbox::v3;

struct sbox_sender {
    sb::stream stream;
    sb::stream_sender sender;
    // Cached item member offsets (item-base-relative), from the stream's item type.
    std::size_t off_seq = 0, off_shape = 0, off_data = 0;
    std::size_t max_samples = 0;
    std::uint64_t seq_limit = 0;
    std::byte *reserved = nullptr;
    explicit sbox_sender(sb::stream s, sb::stream_sender sd)
        : stream(std::move(s)), sender(std::move(sd)) {
        const sb::type_view item = stream.item_type();
        // Physical offsets need not follow Python tuple order. Locate each member by kind. The max
        // array (kind_max_array) stores a 64-byte shape line at its offset and elements after it;
        // the other member is the uint64 sequence number.
        const std::uint16_t n = item.count();
        for (std::uint16_t i = 0; i < n; ++i) {
            const sb::type_view m = item.member(i);
            const std::size_t off = static_cast<std::size_t>(item.member_offset(i));
            if (m.kind() == sb::kind_max_array) {
                off_shape = off;
                off_data = off + 64;
                max_samples = static_cast<std::size_t>(m.shape()[0]);
            } else {
                off_seq = off;
                seq_limit = m.kind() == sb::kind_int ? INT64_MAX : UINT64_MAX;
            }
        }
    }
};

static int to_cb_status(sb::status code) { return static_cast<int>(code); }

extern "C" unsigned long long sbox_seq_offset(const sbox_sender *h) {
    return h == nullptr ? 0 : static_cast<unsigned long long>(h->off_seq);
}

extern "C" unsigned long long sbox_shape_offset(const sbox_sender *h) {
    return h == nullptr ? 0 : static_cast<unsigned long long>(h->off_shape);
}

extern "C" unsigned long long sbox_data_offset(const sbox_sender *h) {
    return h == nullptr ? 0 : static_cast<unsigned long long>(h->off_data);
}

static bool valid_schema(sb::stream &stream) noexcept {
    auto item = stream.item_type();
    if (item.kind() != sb::kind_tuple || item.count() != 2) return false;
    unsigned arrays = 0, sequences = 0;
    for (unsigned i = 0; i < 2; ++i) {
        auto m = item.member(i);
        auto off = item.member_offset(i);
        if (m.kind() == sb::kind_max_array) {
            auto dtype = m.dtype();
            if (i != 1 || m.shape().size() != 1 || m.shape()[0] == 0 || dtype.code != 1 ||
                dtype.bits != 64 || dtype.lanes != 1 || off % 8 || off > stream.item_size() ||
                stream.item_size()-off < 64 ||
                m.shape()[0] > (stream.item_size()-off-64)/8) return false;
            ++arrays;
        } else if (i == 0 && (m.kind() == sb::kind_uint64 || m.kind() == sb::kind_int) && m.size() == 8 && off % 8 == 0) {
            ++sequences;
        } else return false;
    }
    return arrays == 1 && sequences == 1;
}

extern "C" sbox_sender *sbox_acquire_checked(void *capsule, unsigned long long expected_schema_hash,
                                     unsigned long long required_samples, int *cb_status_out) {
    if (!cb_status_out) return nullptr;
    *cb_status_out = SBX_E_OS;
    try {
        auto opened = sb::stream::from_capsule(static_cast<sbx_handle *>(capsule));
        if (!opened) { *cb_status_out = to_cb_status(opened.error().code); return nullptr; }
        sb::stream str = std::move(*opened);
        if ((expected_schema_hash && str.schema_hash() != expected_schema_hash) || !valid_schema(str)) {
            *cb_status_out = SBX_E_SCHEMA; return nullptr;
        }
        auto item = str.item_type();
        for (unsigned i = 0; i < 2; ++i) {
            auto m = item.member(i);
            if (m.kind() == sb::kind_max_array && required_samples > m.shape()[0]) {
                *cb_status_out = SBX_E_RANGE; return nullptr;
            }
        }
        auto sender = str.sender();
        if (!sender) { *cb_status_out = to_cb_status(sender.error().code); return nullptr; }
        auto *h = new (std::nothrow) sbox_sender(std::move(str), std::move(*sender));
        *cb_status_out = h ? SBX_OK : SBX_E_OS;
        return h;
    } catch (...) { return nullptr; }
}

extern "C" sbox_sender *sbox_acquire(void *capsule, unsigned long long expected_schema_hash, int *code) {
    return sbox_acquire_checked(capsule, expected_schema_hash, 0, code);
}

extern "C" unsigned long long sbox_max_samples(const sbox_sender *h) {
    return h ? h->max_samples : 0;
}

// The public 0.12 stream layout is pinned by this optional build. Reader
// ownership checks use the same namespace/start-time rules as SharedBox.
extern "C" unsigned int sbox_reader_count(const sbox_sender *h) {
    if (!h) return 0;
    auto *header = static_cast<sb::stream_header *>(h->stream.base());
    auto *entries = reinterpret_cast<sb::reader_entry *>(static_cast<std::byte *>(h->stream.base()) + header->readers);
    unsigned live = 0;
    for (unsigned i = 0; i < header->max_readers; ++i) {
        auto &e = entries[i];
        auto mode = std::atomic_ref(e.mode).load(std::memory_order_acquire);
        auto pid = std::atomic_ref(e.owner_pid).load(std::memory_order_acquire);
        auto start = std::atomic_ref(e.owner_start).load(std::memory_order_acquire);
        auto pidns = std::atomic_ref(e.owner_pidns).load(std::memory_order_acquire);
        if (mode && pid && !sb::detail::owner_exited(pid, start, pidns)) ++live;
    }
    return live;
}

extern "C" unsigned long long sbox_item_size(const sbox_sender *h) {
    return h == nullptr ? 0 : h->sender.item_size();
}

extern "C" unsigned char *sbox_begin(sbox_sender *h, double timeout_s, int *cb_status_out) {
    if (h == nullptr || !std::isfinite(timeout_s) || timeout_s < 0) {
        if (cb_status_out != nullptr) *cb_status_out = SBX_E_RANGE;
        return nullptr;
    }
    sb::seconds timeout(timeout_s);
    sb::result<std::span<std::byte>> slot = h->sender.begin(timeout, sb::on_full::wait);
    if (!slot) {
        if (cb_status_out != nullptr) *cb_status_out = to_cb_status(slot.error().code);
        return nullptr;
    }
    if (cb_status_out != nullptr) *cb_status_out = SBX_OK;
    h->reserved = slot->data();
    return reinterpret_cast<unsigned char *>(slot->data());
}

extern "C" long long sbox_publish(sbox_sender *h, int *cb_status_out) {
    if (h == nullptr) {
        if (cb_status_out != nullptr) *cb_status_out = SBX_E_RANGE;
        return -1;
    }
    h->reserved = nullptr;
    sb::result<std::uint64_t> pos = h->sender.publish();
    if (!pos) {
        if (cb_status_out != nullptr) *cb_status_out = to_cb_status(pos.error().code);
        return -1;
    }
    if (cb_status_out != nullptr) *cb_status_out = SBX_OK;
    return static_cast<long long>(*pos);
}

extern "C" void sbox_abandon(sbox_sender *h) {
    if (h != nullptr) {
        h->reserved = nullptr;
        h->sender.abandon();
    }
}

extern "C" int sbox_prepare(sbox_sender *h, unsigned long long seq, unsigned int n) {
    if (!h || !h->reserved || n > h->max_samples || seq > h->seq_limit || n > h->seq_limit-seq)
        return SBX_E_RANGE;
    std::memcpy(h->reserved + h->off_seq, &seq, 8);
    std::memset(h->reserved + h->off_shape, 0, 64);
    std::uint64_t count = n;
    std::memcpy(h->reserved + h->off_shape, &count, 8);
    return SBX_OK;
}

extern "C" long long sbox_send_samples(sbox_sender *h, unsigned long long seq,
                                       const unsigned long long *samples, unsigned int n,
                                       double timeout_s, int *cb_status_out) {
    if (!h || (!samples && n) || n > h->max_samples || seq > h->seq_limit || n > h->seq_limit-seq) {
        if (cb_status_out) *cb_status_out = SBX_E_RANGE;
        return -1;
    }
    auto *base = sbox_begin(h, timeout_s, cb_status_out);
    if (!base) return -1;
    auto code = sbox_prepare(h, seq, n);
    if (code != SBX_OK) { sbox_abandon(h); if (cb_status_out) *cb_status_out=code; return -1; }
    if (n) std::memcpy(base+h->off_data, samples, static_cast<std::size_t>(n)*8);
    return sbox_publish(h, cb_status_out);
}

extern "C" void sbox_close(sbox_sender *h) {
    if (h == nullptr)
        return;
    // stream_sender::close ends the stream; the stream object does not need an explicit close.
    h->sender.close();
    delete h;
}
