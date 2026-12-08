#ifndef DMESH_PEER_P2C_H
#define DMESH_PEER_P2C_H

#include "peer_load_balance.h"
#include <stdlib.h>
#include <string.h>

/* Checked at startup on both endpoints. The authenticated NODE_PARAMS
 * lane count also has to agree before either endpoint activates its QPs. */
static inline int peer_p2c_mode(void)
{
    const char *mode = getenv("DPUMESH_PEER_MAPPING");
    if (!mode || !*mode || !strcmp(mode, "fixed")) return 0;
    return !strcmp(mode, "p2c") ? 1 : -1;
}

/* Wire lane order is all primary lanes, then all secondary lanes, each
 * indexed by the request source worker (independent of TLS dial order). */
static inline unsigned peer_lane_owner(unsigned lane, unsigned workers, int source)
{
    unsigned sender = lane % workers;
    return source ? sender : (sender + lane / workers) % workers;
}

#define PEER_P2C_FULL_WEIGHT 10000u /* basis points */
int peer_p2c_read_alpha(unsigned *alpha_bps);
uint64_t peer_p2c_policy(const struct peer_lb_remote_cache *, unsigned worker,
                         uint64_t now, uint64_t local_period, unsigned alpha_bps);
bool peer_p2c_draw_sub(uint64_t policy, uint64_t now, unsigned *rng_state);
struct peer_lb_remote_worker peer_p2c_expected_load(const struct peer_lb_remote_worker *primary,
                                                    const struct peer_lb_remote_worker *sub,
                                                    unsigned alpha_bps);

#endif
