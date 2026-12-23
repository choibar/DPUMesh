/* Three real pinned TLS sessions, 16 independent owner mailboxes per node.
 * NIC endpoints/crypto are fake; authority, control protocol and barriers are real. */
#include <assert.h>
#include <sys/stat.h>
#include "src/transport/peer/peer_node_pool.c"
#include "src/transport/peer/peer_carrier_tcp.c"
#include "support/signed_topology.h"
#define N 3u
struct owner;
struct nic {
    struct owner *owner;
    struct nic *remote;
    unsigned qpn;
    int active, ready;
    char bytes[16];
    size_t length;
};
struct owner {
    unsigned node, worker, prepared, closed;
    struct nic nic[PEER_NODE_LANES_MAX];
};
struct crypto {
    struct peer_crypto_completion queue[16];
    unsigned head, tail;
};
static struct owner owners[N][WORKERS];
static struct crypto crypto[N];
static struct peer_node_pool *pools[N];
static uint64_t test_time = NS;
static unsigned count;
static bool bidirectional;
static unsigned lanes_for(unsigned node)
{
    return N - 1 + (bidirectional && node < 2);
}
static uint64_t clock_test(void *unused)
{
    (void)unused;
    return test_time;
}
static int progress(void *ctx, void **accepted, int cap, int *n)
{
    (void)ctx;
    (void)accepted;
    (void)cap;
    *n = 0;
    return 0;
}
static int ready(void *ctx)
{
    struct nic *n = ctx;
    return n->active && n->ready;
}
static int fault(void *ctx)
{
    (void)ctx;
    return 0;
}
static void release(void *ctx)
{
    (void)ctx;
}
static int send_bytes(void *ctx, const void *in, size_t len)
{
    struct nic *n = ctx, *r = n->remote;
    assert(n->active && r && r->active && len <= sizeof(r->bytes));
    if (r->length)
        return 0;
    memcpy(r->bytes, in, len);
    r->length = len;
    return 1;
}
static long read_bytes(void *ctx, void *out, size_t len)
{
    struct nic *n = ctx;
    size_t take = n->length < len ? n->length : len;
    memcpy(out, n->bytes, take);
    memmove(n->bytes, n->bytes + take, n->length - take);
    n->length -= take;
    return (long)take;
}
static const struct peer_carrier_ops ops = {.progress = progress,
                                            .established = ready,
                                            .faulted = fault,
                                            .send_msg = send_bytes,
                                            .recv_msg = read_bytes,
                                            .close = release,
                                            .ctx_free = release};
static int prepare(void *ctx, void **out, struct peer_verbs_endpoint *endpoint)
{
    struct owner *o = ctx;
    assert(o->prepared < lanes_for(o->node));
    struct nic *n = &o->nic[o->prepared++];
    n->owner = o;
    n->qpn = 1 + o->node * 10000 + o->worker * 100 + o->prepared;
    *endpoint = (struct peer_verbs_endpoint){
        .qpn = n->qpn, .psn = 11, .mtu = 1024, .native = {.bytes = 1, .data = {1}}};
    endpoint->gid[0] = 1;
    *out = n;
    return 0;
}
static int activate(void *ctx, const struct peer_verbs_endpoint *endpoint, int protected)
{
    struct nic *n = ctx;
    assert(protected && !n->active);
    for (unsigned s = 0; s < N; s++)
        for (unsigned w = 0; w < count; w++)
            for (unsigned j = 0; j < lanes_for(s); j++) {
                struct nic *remote = &owners[s][w].nic[j];
                if (remote->qpn == endpoint->qpn) {
                    assert(w == n->owner->worker && s != n->owner->node);
                    n->remote = remote;
                    n->active = 1;
                    /* Hold one peer's bootstrap, while the other pair can activate. */
                    n->ready = s != 2 && n->owner->node != 2;
                    return 0;
                }
            }
    assert(0);
    return -1;
}
static int close_nic(void *ctx)
{
    struct nic *n = ctx;
    n->active = 0;
    n->owner->closed++;
    return 0;
}
static int submit_crypto(void *ctx, const struct peer_crypto_request *r)
{
    struct crypto *c = ctx;
    bool two_roles = r->binding.request_source & PEER_NODE_BIDIRECTIONAL;
    assert(c->tail - c->head < 16 && r->lane_count == count * (1u + two_roles));
    for (unsigned i = 0; i < r->lane_count; i++) {
        assert(r->lanes[i].worker[0] == i % count && r->lanes[i].worker[1] == i % count);
        assert(r->lanes[i].id == i + 1);
    }
    struct peer_crypto_completion *e = &c->queue[c->tail++ % 16];
    *e = (struct peer_crypto_completion){.token = r->token,
                                         .operation = r->operation,
                                         .action = r->action,
                                         .epoch = r->binding.epoch};
    memcpy(e->session, r->binding.session, 16);
    memcpy(e->association, r->binding.association, 16);
    return 1;
}
static int poll_crypto(void *ctx, struct peer_crypto_completion *e)
{
    struct crypto *c = ctx;
    if (c->head == c->tail)
        return 0;
    *e = c->queue[c->head++ % 16];
    return 1;
}
static int no_fd(void *ctx)
{
    (void)ctx;
    return -1;
}
static void pump(unsigned steps)
{
    for (unsigned step = 0; step < steps; step++) {
        test_time += 100000;
        for (unsigned s = 0; s < N; s++) {
            peer_node_pool_progress(pools[s], test_time + 20 * NS);
            for (unsigned w = 0; w < count; w++)
                peer_node_pool_worker_progress(peer_node_pool_worker(pools[s], w));
        }
    }
}
static void stalled_worker_does_not_stall_lease_renewal(void)
{
    struct peer_node_pool *p = pools[0];
    struct peer_node_pool_worker *stalled = &p->worker[0];
    unsigned command_tail = atomic_load(&stalled->commands.tail);
    uint64_t previous = atomic_load(&p->lease_deadline[0]);
    /* Keep authenticated control heartbeats moving for longer than the
     * five-second lease, while one owner is occupied by unrelated setup. */
    for (unsigned step = 0; step < 800; step++) {
        test_time += 10000000;
        for (unsigned s = 0; s < N; s++) {
            peer_node_pool_progress(pools[s], test_time + 20 * NS);
            for (unsigned w = 0; w < count; w++)
                if (s || w)
                    peer_node_pool_worker_progress(&pools[s]->worker[w]);
        }
        for (unsigned w = 0; w < count; w++) {
            struct peer_node_lane_info info = p->worker[w].lanes[0].info;
            assert(peer_node_pool_lane_valid(&p->worker[w], info.slot, info.instance));
        }
    }
    assert(atomic_load(&p->lease_deadline[0]) > previous);
    assert(atomic_load(&stalled->commands.tail) == command_tail);
    assert(!stalled->pending_valid[0]);
    assert(peer_node_pool_transport_ready(p));

    /* Publication stays bounded by both authority and the actual peer
     * heartbeat. It never creates an independent grace period. */
    peer_node_pool_progress(p, test_time + NS / 2);
    assert(atomic_load(&p->lease_deadline[0]) == test_time + NS / 2);
    peer_node_pool_progress(p, test_time + 20 * NS);
    uint64_t deadline = atomic_load(&p->lease_deadline[0]);
    assert(deadline == peer_control_session_lease_deadline(p->peers[0].control->session));
    struct peer_node_lane_info info = stalled->lanes[0].info;
    assert(peer_node_pool_lane_valid(stalled, info.slot, info.instance));
    uint64_t saved = test_time;
    test_time = deadline;
    assert(peer_node_pool_lane_write(stalled, info.slot, info.instance, "x", 1) == -ESTALE);
    test_time = saved;
    assert(!peer_node_pool_lane_ready(stalled, info.slot, info.instance));
}
static void worker_load_exchange(void)
{
    struct dmesh_worker_load loads[N][WORKERS] = {0};
    for (unsigned s = 0; s < N; s++) {
        for (unsigned w = 0; w < count; w++)
            loads[s][w] =
                (struct dmesh_worker_load){.eligible = true,
                                           .capacity = 64,
                                           .flow_instr_ps = s == 0 ? 100 : 0,
                                           .worker_instr_valid = true,
                                           .worker_instr_ps = s == 0 ? 100
                                                                     : (w == 0   ? 950
                                                                        : w == 1 ? 200
                                                                                 : 600),
                                           .busy_valid = true,
                                           .busy_permille = s == 0 ? 100
                                                                   : (w == 0   ? 950
                                                                      : w == 1 ? 200
                                                                               : 600)};
        /* A different peer is hot on worker 1. It must not penalize B-only RPCs. */
        if (s == 2 && count > 1)
            loads[s][1].worker_instr_ps = 999;
        peer_node_pool_load_publish(pools[s], loads[s], count, NS / 4);
    }
    pump(200);
    for (unsigned s = 0; s < N; s++)
        for (unsigned j = 0; j < N - 1; j++) {
            assert(pools[s]->peers[j].remote_load.remote_sample.remote_sequence == 1);
            assert(pools[s]->peers[j].remote_load.remote_sample.remote_period_ns == NS / 4);
            assert(pools[s]->peers[j].local_load_sent == 1);
            for (unsigned w = 0; w < count; w++)
                assert(!owners[s][w].nic[j].length);
        }
    /* The outbound local copy is not replaced by received remote telemetry. */
    assert(pools[0]->local_load.worker[0].flow_instr_ps == 100);
    assert(pools[0]->local_load.worker[0].worker_instr_ps == 100);

    struct node_peer *peer = &pools[0]->peers[0];
    uint8_t body[PEER_LB_MAX];
    size_t bytes;
    assert(!peer_lb_encode(&pools[1]->local_load, body, sizeof(body), &bytes));
    struct peer_sec_header h = {
        .type = PEER_SEC_WORKER_LOAD, .epoch = 1, .body_len = (uint32_t)bytes};
    memcpy(h.association, peer->association, 16);
    uint64_t received = peer->remote_load.remote_received_ns;
    assert(!message(peer->control, &h, body));
    assert(peer->remote_load.remote_received_ns == received);
    h.association[0] ^= 1;
    assert(message(peer->control, &h, body) == -1);
    h.association[0] ^= 1;
    h.epoch = 2;
    assert(message(peer->control, &h, body) == -1);
    /* Backpressure keeps capacity reserved for lifecycle/lease frames. */
    unsigned accepted = 0;
    while (peer_control_session_send(peer->control->session, PEER_SEC_WORKER_LOAD,
                                     peer->association, 1, body, bytes, test_time) == 1) {
        assert(++accepted <= PEER_CONTROL_SESSION_QUEUE_CAP / 2);
    }
    pump(200);
    assert(peer_node_pool_transport_ready(pools[0]));
    assert(peer->remote_load.remote_received_ns ==
           received); /* duplicate reports cannot renew freshness */
    puts("node pool LB: real control exchange, replay and backpressure PASS");
}
static void lane_failure_isolation(void)
{
    struct peer_node_pool *a = pools[0];
    struct peer_node_pool_worker *w = &a->worker[0];
    unsigned slot = 0;
    while (slot < POOLS && (!a->peers[slot].used || strcmp(a->peers[slot].node, "node-b")))
        slot++;
    assert(slot < POOLS);
    struct node_peer *peer = &a->peers[slot];
    uint64_t instance = peer->instance;
    uint64_t lease = atomic_load(&a->lease_deadline[slot]);
    assert(!peer_node_pool_lane_detach(w, slot, instance)); /* H2 connection exits */
    assert(peer_node_pool_lane_write(w, slot, instance, "x", 1) == -ESTALE);
    assert(peer_node_pool_lane_attach(w, slot, instance) == -ESTALE);
    assert(peer_node_pool_lane_ready(w, slot, instance) == -ESTALE);
    /* Control must transmit quarantine, not REVOKE. Keep renewing leases
     * beyond their old deadline; no prepare/close/crypto teardown occurs. */
    for (unsigned step = 0; step < 600; step++) {
        test_time += 10000000;
        pump(1);
    }
    assert(peer->instance == instance && peer->valid && peer->granted && !peer->retiring);
    assert(atomic_load(&a->lease_deadline[slot]) > lease);
    for (unsigned s = 0; s < N; s++)
        for (unsigned j = 0; j < N - 1; j++) {
            struct node_peer *p = &pools[s]->peers[j];
            assert(p->valid && p->granted && !p->retiring);
            assert(peer_association_admit(pools[s]->registry, p->token, test_time));
            int quarantined = (s == 0 && !strcmp(p->node, "node-b")) ||
                              (s == 1 && !strcmp(p->node, "node-a"));
            for (unsigned worker = 0; worker < count; worker++) {
                struct peer_node_pool_worker *owner = &pools[s]->worker[worker];
                assert(owners[s][worker].prepared == N - 1 && !owners[s][worker].closed);
                if (quarantined && worker == 0) {
                    assert(atomic_load(&owner->failed[j]));
                    assert(!peer_node_pool_lane_valid(owner, j, p->instance));
                } else {
                    assert(!atomic_load(&owner->failed[j]));
                    assert(peer_node_pool_lane_valid(owner, j, p->instance));
                    char byte = 0;
                    assert(peer_node_pool_lane_write(owner, j, p->instance, "q", 1) == 1);
                    struct nic *remote = ((struct nic *)owner->lanes[j].connection)->remote;
                    assert(read_bytes(remote, &byte, 1) == 1 && byte == 'q');
                }
            }
        }
    /* Full-readiness remains an honest health signal, not a teardown trigger. */
    assert(!peer_node_pool_transport_ready(a));
    assert(peer_node_pool_transport_ready(pools[2]));
    struct dmesh_worker_load loads[WORKERS] = {0};
    for (unsigned j = 0; j < count; j++)
        loads[j].eligible = true;
    struct dmesh_flow_spec f = {
        .mode = DMESH_FLOW_CLIENT, .service_ip = htonl(0x0a600001), .service_port = 8080};
    peer_node_pool_filter_workers(a, &f, loads, count);
    assert(!loads[0].eligible);
    for (unsigned j = 1; j < count; j++)
        assert(loads[j].eligible);
    loads[0].eligible = true;
    f.service_ip = htonl(0x0a600002);
    peer_node_pool_filter_workers(a, &f, loads, count);
    assert(loads[0].eligible);
    f.service_ip = htonl(0x0a010102); /* direct remote Pod */
    peer_node_pool_filter_workers(a, &f, loads, count);
    assert(!loads[0].eligible);
    /* Validate the control payload; stale association IDs cannot poison a lane. */
    uint8_t body[4];
    peer_write_put(body, 1, 4);
    struct peer_sec_header h = {.type = PEER_SEC_NODE_LANE_FAILED, .epoch = 1, .body_len = 4};
    memcpy(h.association, peer->association, 16);
    assert(!message(peer->control, &h, body)); /* idempotent */
    h.association[0] ^= 1;
    assert(message(peer->control, &h, body) == -1);
    h.association[0] ^= 1;
    h.epoch = 2;
    assert(message(peer->control, &h, body) == -1);
    h.epoch = 1;
    h.body_len = 3;
    assert(message(peer->control, &h, body) == -1);
    h.body_len = 4;
    peer_write_put(body, 1u << count, 4);
    assert(message(peer->control, &h, body) == -1);
    puts("node pool: H2 failure quarantines only its bilateral lane; healthy "
         "streams/QPs/control survive PASS");
}

static void bidirectional_rpc(struct peer_authority *authorities[N])
{
    const char *uid[2] = {"00000000-0000-0000-0000-000000000001",
                          "00000000-0000-0000-0000-000000000002"};
    uint32_t ip[2] = {htonl(0x0a010001), htonl(0x0a010102)};
    uint32_t vip = htonl(0x0a600004);
    struct peer_flow_origin origins[2] = {0};
    for (unsigned s = 0; s < 2; s++) {
        uint8_t nonce[32] = {1 + s};
        struct peer_local_registration r;
        assert(!peer_authority_register_function(authorities[s], 100 + s, 1, 305, nonce));
        assert(peer_authority_session(authorities[s], 100 + s, 1, &r));
        origins[s] = (struct peer_flow_origin){.session_id = 100 + s,
                                               .session_epoch = 1,
                                               .generation = r.peer.generation,
                                               .channel_slot = r.peer.slot};
        strcpy(origins[s].pod_uid, r.identity.pod_uid);
        strcpy(origins[s].namespace_name, r.identity.namespace_name);
        strcpy(origins[s].service_account, r.identity.service_account);
    }
    for (unsigned s = 0; s < 2; s++) {
        struct peer_node_pool_worker *source = &pools[s]->worker[0];
        struct peer_node_pool_worker *destination = &pools[1 - s]->worker[0];
        unsigned outbound = s ? POOLS : 0;
        struct peer_node_rpc tx, rx;
        uint64_t instance = source->lanes[outbound].instance;
        assert(peer_node_pool_rpc_source(source, POOLS - outbound, instance, &origins[s], vip,
                                         9090, ip[1 - s], 9090, &tx) == EACCES);
        assert(!peer_node_pool_rpc_source(source, outbound, instance, &origins[s], vip, 9090,
                                          ip[1 - s], 9090, &tx));
        assert(!peer_node_pool_rpc_destination(destination, outbound,
                                               destination->lanes[outbound].instance, uid[s],
                                               uid[1 - s], 9090, &rx));
        assert(peer_node_pool_rpc_active(&tx) && peer_node_pool_rpc_active(&rx));
        peer_node_pool_rpc_release(&tx);
        peer_node_pool_rpc_release(&rx);
    }
    for (unsigned s = 0; s < 2; s++) {
        assert(!peer_authority_release_function(authorities[s], 305, uid[s]));
        peer_authority_retire_sealed(authorities[s]);
        assert(!peer_authority_retired_done(authorities[s], 100 + s, 1));
    }
}

int main(int argc, char **argv)
{
    assert(argc <= 3);
    count = argc > 1 ? (unsigned)strtoul(argv[1], NULL, 10) : 16;
    assert(count && count <= WORKERS);
    int mismatch = argc == 3 && !strcmp(argv[2], "--mismatch");
    assert(!mismatch || count > 1);
    bidirectional = argc == 3 && !strcmp(argv[2], "--bidirectional");
    assert(argc < 3 || mismatch || bidirectional);
    uint8_t seed[N][32] = {{1}, {2}, {3}}, pub[N][32];
    struct topology_signer signer;
    topology_signer_open(&signer);
    unsigned ports[N];
    struct peer_authority *authorities[N];
    for (unsigned s = 0; s < N; s++) {
        struct peer_node_pool_config cfg = {.seed = seed[s],
                                            .workers = (mismatch && s == 2) ? count - 1 : count,
                                            .mtu = 1024,
                                            .now_ns = clock_test};
        snprintf(cfg.node, sizeof(cfg.node), "node-%c", 'a' + s);
        strcpy(cfg.cluster, "cluster");
        cfg.boot[0] = s + 1;
        EVP_PKEY_free(ed25519_key(seed[s], pub[s]));
        assert(!peer_authority_new("cluster", cfg.node, 4, &authorities[s]));
        cfg.authority = authorities[s];
        char error[256];
        assert(!peer_carrier_tcp_new(htonl(INADDR_LOOPBACK), 0, &cfg.control, &cfg.control_ctx,
                                     error, sizeof(error)));
        ports[s] = ((struct tcp_ctx *)cfg.control_ctx)->port;
        cfg.crypto = (struct peer_crypto_adapter){
            .ctx = &crypto[s], .submit = submit_crypto, .poll = poll_crypto, .fd = no_fd};
        for (unsigned w = 0; w < count; w++) {
            struct owner *o = &owners[s][w];
            o->node = s;
            o->worker = w;
            cfg.drivers[w] = (struct peer_pair_driver){.ctx = o,
                                                       .carrier = &ops,
                                                       .prepare = prepare,
                                                       .activate = activate,
                                                       .close = close_nic};
        }
        if (count > 1) {
            struct peer_pair_driver saved = cfg.drivers[1];
            cfg.drivers[1] = cfg.drivers[0];
            assert(peer_node_pool_new(&cfg, &pools[s]) == EINVAL);
            cfg.drivers[1] = saved;
        }
        assert(!peer_node_pool_new(&cfg, &pools[s]));
        assert(!peer_node_pool_worker(pools[s], count));
    }
    char base[8192], doc[8192];
    size_t n = (size_t)sprintf(base, "version=1\n");
    for (unsigned s = 0; s < N; s++) {
        n += (size_t)sprintf(base + n, "node=node-%c,127.0.0.1:%u,", 'a' + s, ports[s]);
        for (unsigned j = 0; j < 32; j++)
            n += (size_t)sprintf(base + n, "%02x", pub[s][j]);
        base[n++] = '\n';
    }
    for (unsigned a = 0; a < N; a++)
        for (unsigned b = a + 1; b < N; b++)
            n += (size_t)sprintf(base + n, "node_pool=node-%c,node-%c,%u,7%s\n", 'a' + a,
                                 'a' + b, count,
                                 bidirectional && a == 0 && b == 1 ? ",bidirectional" : "");
    memcpy(doc, base, n);
    size_t bytes = topology_sign(&signer, doc, n);
    for (unsigned s = 0; s < N; s++)
        assert(peer_authority_adopt(authorities[s], doc, bytes, signer.keys) ==
               DMESH_TOPOLOGY_ADOPTED);
    pump(600);
    if (mismatch) {
        for (unsigned s = 0; s < N; s++) {
            assert(!peer_node_pool_transport_ready(pools[s]));
            for (unsigned w = 0; w < count; w++)
                assert(owners[s][w].prepared == (s == 2 ? 0 : 1));
            for (unsigned w = 0; w < pools[s]->cfg.workers; w++)
                peer_node_pool_worker_stop(&pools[s]->worker[w]);
        }
        pump(500);
        for (unsigned s = 0; s < N; s++) {
            assert(!peer_node_pool_free(&pools[s]));
            assert(!peer_authority_free(authorities[s]));
        }
        topology_signer_close(&signer);
        puts("node pool: mismatched worker contract refused without min(worker) remap PASS");
        return 0;
    }
    for (unsigned s = 0; s < N; s++) {
        assert(!peer_node_pool_transport_ready(pools[s]));
        for (unsigned w = 0; w < count; w++)
            assert(owners[s][w].prepared == lanes_for(s));
    }
    for (unsigned s = 0; s < 2; s++)
        for (unsigned w = 0; w < count; w++) {
            unsigned cursor = 0;
            struct peer_node_lane_info info;
            assert(peer_node_pool_lane_next(&pools[s]->worker[w], &cursor, &info) == 1);
            assert(!strcmp(info.peer, s ? "node-a" : "node-b")); /* Peer C cannot stall A/B. */
        }
    for (unsigned s = 0; s < N; s++)
        for (unsigned w = 0; w < count; w++)
            for (unsigned j = 0; j < lanes_for(s); j++)
                owners[s][w].nic[j].ready = 1;
    pump(200);
    struct peer_node_lane_info info[N][WORKERS][PEER_NODE_LANES_MAX];
    for (unsigned s = 0; s < N; s++)
        for (unsigned w = 0; w < count; w++) {
            unsigned cursor = 0;
            for (unsigned j = 0; j < lanes_for(s); j++) {
                assert(peer_node_pool_lane_next(&pools[s]->worker[w], &cursor,
                                                &info[s][w][j]) == 1);
                assert(info[s][w][j].worker == w && info[s][w][j].workers == count);
                assert(!peer_node_pool_lane_attach(&pools[s]->worker[w], info[s][w][j].slot,
                                                   info[s][w][j].instance));
                if (w == count - 1 && j == lanes_for(s) - 1)
                    assert(!peer_node_pool_transport_ready(pools[s]));
                assert(!peer_node_pool_lane_ready(&pools[s]->worker[w], info[s][w][j].slot,
                                                  info[s][w][j].instance));
            }
        }
    for (unsigned s = 0; s < N; s++) {
        assert(peer_node_pool_transport_ready(pools[s]));
        unsigned sessions = 0;
        for (unsigned i = 0; i < 2 * POOLS; i++)
            sessions += !!pools[s]->controls[i].session;
        assert(sessions == N - 1);
        struct peer_assoc_stats stats;
        peer_associations_stats(pools[s]->registry, &stats);
        assert(stats.pairs == N - 1 && stats.lanes == lanes_for(s) * count &&
               stats.sas == 2 * (N - 1));
    }
    if (bidirectional)
        for (unsigned s = 0; s < 2; s++)
            for (unsigned w = 0; w < count; w++) {
                unsigned clients = 0, servers = 0;
                for (unsigned j = 0; j < lanes_for(s); j++) {
                    struct peer_node_lane_info *lane = &info[s][w][j];
                    if (strcmp(lane->peer, s ? "node-a" : "node-b"))
                        continue;
                    struct nic *nic = pools[s]->worker[w].lanes[lane->slot].connection;
                    const struct worker_lane *remote = &pools[1 - s]->worker[w].lanes[lane_slot(
                        pools[1 - s], &pools[1 - s]->peers[0],
                        w + (lane->slot >= POOLS ? count : 0))];
                    assert(remote->connection == nic->remote &&
                           remote->info.client != lane->client);
                    if (!lane->client) {
                        servers++;
                        continue;
                    }
                    clients++;
                    assert(peer_node_pool_lane_write(&pools[s]->worker[w], lane->slot,
                                                     lane->instance, "b", 1) == 1);
                    char byte = 0;
                    assert(read_bytes(nic->remote, &byte, 1) == 1 && byte == 'b');
                }
                assert(clients == 1 && servers == 1);
            }
    for (unsigned w = 0; w < count; w++)
        for (unsigned j = 0; j < N - 1; j++) {
            struct peer_node_lane_info *src = &info[0][w][j];
            char value = (char)(w + 1), out = 0;
            assert(peer_node_pool_lane_write(&pools[0]->worker[w], src->slot, src->instance,
                                             &value, 1) == 1);
            struct nic *remote =
                ((struct nic *)pools[0]->worker[w].lanes[src->slot].connection)->remote;
            assert(remote->owner->worker == w && remote->length == 1);
            assert(read_bytes(remote, &out, 1) == 1 && out == value);
        }
    for (unsigned w = 0; w < count; w++) {
        struct peer_node_lane_info *a = &info[0][w][0], *b = &info[0][w][1];
        assert(peer_node_pool_lane_write(&pools[0]->worker[w], a->slot, a->instance, "a", 1) ==
               1);
        assert(peer_node_pool_lane_write(&pools[0]->worker[w], a->slot, a->instance, "a", 1) ==
               -EAGAIN);
        /* Peer A's full receive ring consumes none of peer B's TX capacity. */
        assert(peer_node_pool_lane_write(&pools[0]->worker[w], b->slot, b->instance, "b", 1) ==
               1);
        char out;
        struct nic *remote =
            ((struct nic *)pools[0]->worker[w].lanes[b->slot].connection)->remote;
        assert(read_bytes(remote, &out, 1) == 1 && out == 'b');
        remote = ((struct nic *)pools[0]->worker[w].lanes[a->slot].connection)->remote;
        assert(read_bytes(remote, &out, 1) == 1 && out == 'a');
    }
    stalled_worker_does_not_stall_lease_renewal();
    /* Pod count is independent of the transport resource slope. */
    base[8] = '2';
    for (unsigned i = 0; i < 32; i++)
        n += (size_t)sprintf(
            base + n,
            "pod=00000000-0000-0000-0000-%012u,node-%c,bench,default,10.1.%u.%u,pod-%u\n",
            i + 1, 'a' + i % N, i % N, i + 1, i);
    n += (size_t)sprintf(
        base + n, "service=bench/remote,10.96.0.1:8080,11111111-1111-1111-1111-111111111111\n"
                  "endpoint=bench/remote,00000000-0000-0000-0000-000000000002\n"
                  "service=bench/local,10.96.0.2:8080,22222222-2222-2222-2222-222222222222\n"
                  "endpoint=bench/local,00000000-0000-0000-0000-000000000001\n"
                  "service=bench/mixed,10.96.0.3:8080,33333333-3333-3333-3333-333333333333\n"
                  "endpoint=bench/mixed,00000000-0000-0000-0000-000000000002\n"
                  "endpoint=bench/mixed,00000000-0000-0000-0000-000000000003\n");
    if (bidirectional)
        n += (size_t)sprintf(
            base + n, "service=bench/both,10.96.0.4:9090,44444444-4444-4444-4444-444444444444\n"
                      "endpoint=bench/both,00000000-0000-0000-0000-000000000001\n"
                      "endpoint=bench/both,00000000-0000-0000-0000-000000000002\n"
                      "function=node-a,305,00000000-0000-0000-0000-000000000001,pod-0,both\n"
                      "function=node-b,305,00000000-0000-0000-0000-000000000002,pod-1,both\n");
    memcpy(doc, base, n);
    bytes = topology_sign(&signer, doc, n);
    for (unsigned s = 0; s < N; s++)
        assert(peer_authority_adopt(authorities[s], doc, bytes, signer.keys) ==
               DMESH_TOPOLOGY_ADOPTED);
    pump(100);
    for (unsigned s = 0; s < N; s++)
        for (unsigned w = 0; w < count; w++)
            assert(owners[s][w].prepared == lanes_for(s));
    worker_load_exchange();
    if (bidirectional)
        bidirectional_rpc(authorities);
    else
        lane_failure_isolation();
    /* Immediate gate closure on every Wi; readers must detach before QP destroy. */
    for (unsigned s = 0; s < N; s++)
        for (unsigned w = 0; w < count; w++)
            assert(peer_node_pool_worker_stop(&pools[s]->worker[w]) == EBUSY);
    pump(100);
    for (unsigned s = 0; s < N; s++)
        for (unsigned j = 0; j < N - 1; j++)
            assert(!pools[s]->peers[j].remote_load.remote_sample.remote_sequence);
    for (unsigned s = 0; s < N; s++)
        for (unsigned w = 0; w < count; w++)
            for (unsigned j = 0; j < lanes_for(s); j++) {
                struct peer_node_lane_info *i = &info[s][w][j];
                assert(peer_node_pool_lane_write(&pools[s]->worker[w], i->slot, i->instance,
                                                 "x", 1) == -ESTALE);
                if (pools[s]->worker[w].lanes[i->slot].attached) {
                    assert(
                        ((struct nic *)pools[s]->worker[w].lanes[i->slot].connection)->active);
                    assert(!peer_node_pool_lane_detach(&pools[s]->worker[w], i->slot,
                                                       i->instance));
                } else
                    assert(atomic_load(&pools[s]->worker[w].failed[i->slot]) ||
                           !pools[s]
                                ->worker[w]
                                .lanes[i->slot]
                                .instance); /* already FORGET after shutdown */
            }
    pump(500);
    for (unsigned s = 0; s < N; s++) {
        for (unsigned w = 0; w < count; w++) {
            assert(owners[s][w].closed == lanes_for(s));
            assert(!peer_node_pool_worker_stop(&pools[s]->worker[w]));
        }
        assert(!peer_node_pool_free(&pools[s]));
        assert(!peer_authority_free(authorities[s]));
    }
    topology_signer_close(&signer);
    printf("node pool: nodes=%u workers=%u, Wi-to-Wi affinity, peer isolation, all-worker "
           "barriers, Pod-independent resources PASS\n",
           N, count);
}
