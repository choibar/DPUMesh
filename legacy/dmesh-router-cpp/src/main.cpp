// dmesh-router-cpp — HTTP/2 router on the DPUMesh DMA datapath, C++ + nghttp2.
//
// Functional twin of the Rust/hyper `dmesh-router`: it accepts connections that
// arrive over PCIe DMA from the host, terminates HTTP/2 on them, and forwards
// each request to a backend the host provides over a second DMA channel. The
// datapath below is the same C library both routers drive (src/transport/dpu);
// only the HTTP engine differs — libnghttp2 here, hyper/h2 there.
//
// The loop is that of worker_api.h: arm, drain with a budget, advance, then pump
// the sessions.

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <string>

#include <execinfo.h>
#include <poll.h>
#include <unistd.h>

#include "router.hpp"

using namespace dmesh;

// Finished copies per pass, as in the Rust driver.
static constexpr int kDrainBudget = 8192;

static volatile sig_atomic_t g_stop = 0;

static void on_signal(int) { g_stop = 1; }

// Crash diagnostics without a debugger: dump a raw backtrace to stderr.
static void on_crash(int sig) {
    void *frames[64];
    const int n = backtrace(frames, 64);
    std::fprintf(stderr, "\n*** fatal signal %d, backtrace (%d frames):\n", sig, n);
    backtrace_symbols_fd(frames, n, 2);
    _exit(128 + sig);
}

static int64_t now_ns() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<int64_t>(ts.tv_sec) * 1000000000LL + ts.tv_nsec;
}

// Once a second, while there is traffic, what arrived from the host, as the Rust
// router logs it.
static void report_stats(struct dmesh_worker *worker, Router &router, int64_t *last_ns,
                         struct dmesh_worker_counters *last) {
    const int64_t now = now_ns();
    const double seconds = static_cast<double>(now - *last_ns) / 1e9;
    if (seconds < 1) {
        return;
    }
    const struct dmesh_worker_counters counters = dmesh_worker_get_counters(worker);
    if (counters.received_copies != last->received_copies) {
        const auto copies = static_cast<double>(counters.received_copies - last->received_copies);
        const auto bytes = static_cast<double>(counters.received_bytes - last->received_bytes);
        log_info("received from the host copies_per_s=%.0f gbps=%.2f", copies / seconds,
                 bytes * 8 / seconds / 1e9);
        const std::string rs = router.stats_line();
        if (!rs.empty()) {
            log_info("%s", rs.c_str());
        }
    }
    *last = counters;
    *last_ns = now;
}

// Polls up to `limit_ns` for work; true when the next pass has some.
static bool spin(struct dmesh_worker *worker, int64_t limit_ns) {
    if (limit_ns == 0) {
        return false;
    }
    const int64_t start = now_ns();
    do {
        if (dmesh_worker_drain(worker, kDrainBudget) > 0) {
            return true;
        }
    } while (now_ns() - start < limit_ns);
    return false;
}

int main() {
    Config cfg;
    std::string error;
    if (!Config::from_env(&cfg, &error)) {
        std::fprintf(stderr, "Invalid configuration: %s\n", error.c_str());
        return 64; // EX_USAGE
    }

    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    signal(SIGPIPE, SIG_IGN);
    signal(SIGSEGV, on_crash);
    signal(SIGABRT, on_crash);
    signal(SIGBUS, on_crash);

    struct dmesh_worker *worker = nullptr;
    doca_error_t rc = dmesh_workers_create(cfg.dev_pci.c_str(), cfg.rep_pci.c_str(),
                                           cfg.server_name.c_str(), 1, &worker);
    if (rc == DOCA_SUCCESS) {
        rc = dmesh_worker_start(worker);
    }
    if (rc != DOCA_SUCCESS) {
        std::fprintf(stderr, "DOCA initialization failure: %s\n", doca_error_get_descr(rc));
        return 1;
    }
    log_info("host processes can connect server=%s dev=%s rep=%s backend_proto=h2 mode=%s poll=%s",
             cfg.server_name.c_str(), cfg.dev_pci.c_str(), cfg.rep_pci.c_str(),
             cfg.mode == Config::Mode::kTerminate ? "terminate"
             : cfg.mode == Config::Mode::kL4      ? "l4"
             : cfg.mode == Config::Mode::kRelay   ? "relay"
                                                  : "transcode",
             cfg.busy_poll ? "busy" : "sleep");

    // How long to poll before sleeping: under load a sleep and a wake then serve
    // more than one completion.
    const char *spin_us = std::getenv("DMESH_ROUTER_IDLE_SPIN_US");
    const int64_t spin_ns = spin_us != nullptr ? std::atoll(spin_us) * 1000 : 0;

    Router router(worker, cfg);
    int64_t stats_at = now_ns();
    struct dmesh_worker_counters stats = dmesh_worker_get_counters(worker);
    struct pollfd ready = {};
    ready.fd = dmesh_worker_fd(worker);
    ready.events = POLLIN;

    while (g_stop == 0) {
        if (!cfg.busy_poll && dmesh_worker_arm(worker) != DOCA_SUCCESS) {
            std::fprintf(stderr, "failed to arm the worker\n");
            break;
        }
        const int drained = dmesh_worker_drain(worker, kDrainBudget);
        dmesh_worker_advance(worker);
        router.poll_slots();
        router.pump();
        report_stats(worker, router, &stats_at, &stats);

        if (cfg.busy_poll || drained == kDrainBudget || spin(worker, spin_ns)) {
            continue;
        }
        // Copies to the host finish without an event, hence the timeout.
        (void)poll(&ready, 1, 1);
    }

    // The DPA threads run until the process is gone.
    log_info("shutting down");
    std::fflush(nullptr);
    _exit(0);
}
