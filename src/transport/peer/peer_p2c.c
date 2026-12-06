#include "peer_p2c.h"
#include <errno.h>

/* Probability in basis points. Reserve the low 14 bits of a monotonic ns
 * deadline for the weight so one atomic load sees one complete sample.
 * Rounding the deadline down expires it less than 17 microseconds early. */
#define WEIGHT_MASK UINT64_C(0x3fff)

int peer_p2c_read_alpha(unsigned *alpha_bps)
{
    const char *value = getenv("DPUMESH_PEER_P2C_ALPHA");
    double alpha = 0.35;
    if (value && *value) {
        char *end;
        errno = 0;
        alpha = strtod(value, &end);
        if (errno || end == value || *end || !(alpha >= 0.0 && alpha <= 1.0)) return EINVAL;
    }
    *alpha_bps = (unsigned)(alpha * PEER_P2C_FULL_WEIGHT + 0.5);
    return 0;
}

static unsigned sub_weight(const struct peer_lb_remote_worker *primary,
                           const struct peer_lb_remote_worker *sub, unsigned alpha_bps)
{
    uint64_t a, b;
    unsigned valid = primary->remote_valid & sub->remote_valid;
    if (valid & PEER_LB_INSTR) {
        a = peer_lb_add(primary->remote_worker_instr_ps, primary->remote_pending_instr_ps);
        b = peer_lb_add(sub->remote_worker_instr_ps, sub->remote_pending_instr_ps);
    } else if (valid & PEER_LB_BUSY) {
        a = primary->remote_busy_permille;
        b = sub->remote_busy_permille;
    } else {
        return 0; /* No comparable sample: use the primary. */
    }
    if (a == b) return PEER_P2C_FULL_WEIGHT / 2; /* Includes two idle workers. */

    /* P(sub) = (1 - alpha)/2 + alpha * a/(a+b). Round once to basis points. */
    __uint128_t total = (__uint128_t)a + b;
    __uint128_t scaled = (PEER_P2C_FULL_WEIGHT - alpha_bps) * total + (__uint128_t)a * 2 * alpha_bps;
    return (unsigned)((scaled + total) / (2 * total));
}

uint64_t peer_p2c_policy(const struct peer_lb_remote_cache *cache, unsigned worker,
                         uint64_t now, uint64_t local_period, unsigned alpha_bps)
{
    if (!peer_lb_fresh(cache, now, local_period)) return 0;
    const struct peer_lb_remote_snapshot *sample = &cache->remote_sample;
    if (worker >= sample->count) return 0;
    unsigned sub = (worker + 1) % sample->count;
    unsigned weight = sub_weight(&sample->remote_worker[worker], &sample->remote_worker[sub], alpha_bps);
    uint64_t period = sample->remote_period_ns < local_period ? sample->remote_period_ns : local_period;
    uint64_t until = peer_lb_add(cache->remote_received_ns, 3 * period);
    return (until & ~WEIGHT_MASK) | weight;
}

bool peer_p2c_draw_sub(uint64_t policy, uint64_t now, unsigned *rng_state)
{
    unsigned weight = (unsigned)(policy & WEIGHT_MASK);
    if (!weight || now >= (policy & ~WEIGHT_MASK)) return false;
    if (weight == PEER_P2C_FULL_WEIGHT) return true;
    return (uint64_t)rand_r(rng_state) * PEER_P2C_FULL_WEIGHT < ((uint64_t)RAND_MAX + 1) * weight;
}

static uint64_t weighted_mean(uint64_t primary, uint64_t sub, unsigned weight)
{
    return (uint64_t)(((__uint128_t)primary * (PEER_P2C_FULL_WEIGHT - weight) + (__uint128_t)sub * weight)
                      / PEER_P2C_FULL_WEIGHT);
}

/* Migration scores use the expected remote load of an RPC on this pair.
 * A random draw here would make migration depend on one hypothetical RPC. */
struct peer_lb_remote_worker peer_p2c_expected_load(const struct peer_lb_remote_worker *primary,
                                                    const struct peer_lb_remote_worker *sub,
                                                    unsigned alpha_bps)
{
    unsigned weight = sub_weight(primary, sub, alpha_bps);
    if (!weight) return *primary;
    if (weight == PEER_P2C_FULL_WEIGHT) return *sub;
    return (struct peer_lb_remote_worker){
        .remote_flow_instr_ps = weighted_mean(primary->remote_flow_instr_ps, sub->remote_flow_instr_ps, weight),
        .remote_pending_instr_ps = weighted_mean(primary->remote_pending_instr_ps, sub->remote_pending_instr_ps, weight),
        .remote_worker_instr_ps = weighted_mean(primary->remote_worker_instr_ps, sub->remote_worker_instr_ps, weight),
        .remote_busy_permille = (uint32_t)weighted_mean(primary->remote_busy_permille, sub->remote_busy_permille, weight),
        .remote_valid = primary->remote_valid & sub->remote_valid,
    };
}
