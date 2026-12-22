// A flow's bytes over the DPU library (src/transport/dpu/worker_api.h), as the
// two HTTP engines of this router use them. The counterpart of
// linkerd/doca/src/io.rs, on one thread and without wakers.

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "worker_api.h"

namespace dmesh {

// The bytes of the flow in one slot. Both stagings are used in place: receive()
// returns ranges of the forward staging, and write() copies into the reverse
// staging, a ring, from which publish() sends.
class FlowIo {
  public:
    FlowIo(struct dmesh_worker *worker, int slot)
        : worker_(worker), slot_(static_cast<uint32_t>(slot)) {
        size_t bytes;
        rx_ = dmesh_conn_forward_staging(worker_, slot_, &bytes);
        tx_ = dmesh_conn_reverse_staging(worker_, slot_, &tx_bytes_);
    }

    // The next bytes that arrived, false when there are none yet. They stay valid
    // until the next publish().
    bool receive(const uint8_t **data, uint32_t *bytes) {
        uint32_t offset;
        if (detached() || dmesh_conn_receive(worker_, slot_, &offset, bytes) != DOCA_SUCCESS) {
            return false;
        }
        *data = rx_ + offset;
        consumed_ = offset + *bytes;
        return true;
    }

    // Returns how many bytes fit.
    size_t write(const uint8_t *data, size_t bytes) {
        if (detached()) {
            return 0;
        }
        bytes = std::min(bytes, tx_bytes_ - static_cast<size_t>(written_ - arrived_));
        const size_t offset = static_cast<size_t>(written_ % tx_bytes_);
        const size_t first = std::min(bytes, tx_bytes_ - offset);
        std::memcpy(tx_ + offset, data, first);
        std::memcpy(tx_, data + first, bytes - first);
        written_ += bytes;
        return bytes;
    }

    // Sends what was written, and gives back what was received.
    void publish() {
        if (detached()) {
            return;
        }
        if (consumed_ != 0) {
            dmesh_conn_release(worker_, slot_, consumed_);
            consumed_ = 0;
        }
        (void)dmesh_conn_sent_bytes(worker_, slot_, &arrived_);
        while (sent_ < written_) {
            const size_t offset = static_cast<size_t>(sent_ % tx_bytes_);
            const size_t run = std::min(static_cast<size_t>(written_ - sent_), tx_bytes_ - offset);
            const int64_t accepted = dmesh_conn_send(worker_, slot_, static_cast<uint32_t>(offset),
                                                     static_cast<uint32_t>(run));
            if (accepted <= 0) {
                return; // the next pass goes on
            }
            sent_ += static_cast<uint64_t>(accepted);
        }
    }

    // The flow ended: its memory is not touched any more.
    void detach() { tx_ = nullptr; }
    bool detached() const { return tx_ == nullptr; }

  private:
    struct dmesh_worker *worker_;
    uint32_t slot_;
    const uint8_t *rx_ = nullptr;
    uint32_t consumed_ = 0; // of the forward staging, until publish()
    uint8_t *tx_ = nullptr;
    size_t tx_bytes_ = 0;
    // Stream positions, written >= sent >= arrived. The host may still have to
    // get the bytes between arrived and written.
    uint64_t written_ = 0, sent_ = 0, arrived_ = 0;
};

} // namespace dmesh
