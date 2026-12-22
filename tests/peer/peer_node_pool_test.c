/* Real signed authority, pinned mutual TLS, association and owner mailboxes.
 * Only NIC and crypto completions are substituted. */
#include <assert.h>
#include <sys/stat.h>
#include "src/transport/peer/peer_node_pool.c"
#include "src/transport/peer/peer_carrier_tcp.c"
#include "support/registration_seal.h"
#include "support/signed_topology.h"
struct fake {
    unsigned side, prepared, activated, rx, tx, blocked, destroyed;
    int bootstrap, pending, close_fail;
    struct peer_crypto_completion completion;
    uint8_t rx_key[20], tx_key[20];
    unsigned char bytes[65536];
    size_t len;
};
static struct fake fake[2];
static uint64_t now = NS;
static uint64_t test_now(void *ctx)
{
    (void)ctx;
    return now;
}
static int fake_progress(void *ctx, void **a, int max, int *n)
{
    (void)ctx;
    (void)a;
    (void)max;
    *n = 0;
    return 0;
}
static int fake_ready(void *ctx)
{
    struct fake *f = ctx;
    return f->activated && f->bootstrap;
}
static int fake_fault(void *ctx)
{
    (void)ctx;
    return 0;
}
static int fake_send(void *ctx, const void *in, size_t len)
{
    struct fake *f = ctx, *remote = &fake[1 - f->side];
    assert(f->activated && f->rx && f->tx && len <= sizeof(remote->bytes) - remote->len);
    memcpy(remote->bytes + remote->len, in, len);
    remote->len += len;
    return 1;
}
static long fake_recv(void *ctx, void *out, size_t cap)
{
    struct fake *f = ctx;
    size_t n = f->len < cap ? f->len : cap;
    memcpy(out, f->bytes, n);
    memmove(f->bytes, f->bytes + n, f->len - n);
    f->len -= n;
    return (long)n;
}
static void fake_free(void *ctx)
{
    (void)ctx;
}
static const struct peer_carrier_ops raw_ops = {.progress = fake_progress,
                                                .established = fake_ready,
                                                .faulted = fake_fault,
                                                .send_msg = fake_send,
                                                .recv_msg = fake_recv,
                                                .ctx_free = fake_free,
                                                .close = fake_free};
static int prepare(void *ctx, void **out, struct peer_verbs_endpoint *e)
{
    struct fake *f = ctx;
    f->prepared++;
    *out = f;
    *e = (struct peer_verbs_endpoint){
        .qpn = 10 + f->side, .psn = 11, .mtu = 1024, .native = {.bytes = 1, .data = {1}}};
    e->gid[0] = 1;
    return 0;
}
static int activate(void *ctx, const struct peer_verbs_endpoint *e, int protected)
{
    struct fake *f = ctx;
    assert(protected && e->qpn == 11 - f->side && f->rx && f->tx && fake[1 - f->side].rx &&
           fake[1 - f->side].tx);
    assert(!f->activated);
    f->activated++;
    return 0;
}
static int destroy(void *ctx)
{
    struct fake *f = ctx;
    if (f->close_fail)
        return -1;
    f->destroyed++;
    f->activated = 0;
    return 0;
}
static int crypto_submit(void *ctx, const struct peer_crypto_request *r)
{
    struct fake *f = ctx;
    assert(!f->pending && r->lane_count == 1 &&
           r->binding.node_h2_version == PEER_NODE_H2_VERSION);
    if (r->action == PEER_CRYPTO_INSTALL_RX) {
        f->rx++;
        memcpy(f->rx_key, r->material, 20);
    }
    if (r->action == PEER_CRYPTO_INSTALL_TX) {
        assert(f->rx);
        f->tx++;
        memcpy(f->tx_key, r->material, 20);
    }
    if (r->action == PEER_CRYPTO_BLOCK)
        f->blocked++;
    f->completion = (struct peer_crypto_completion){.token = r->token,
                                                    .operation = r->operation,
                                                    .action = r->action,
                                                    .epoch = r->binding.epoch};
    memcpy(f->completion.session, r->binding.session, 16);
    memcpy(f->completion.association, r->binding.association, 16);
    f->pending = 1;
    return 1;
}
static int crypto_poll(void *ctx, struct peer_crypto_completion *out)
{
    struct fake *f = ctx;
    if (!f->pending)
        return 0;
    *out = f->completion;
    f->pending = 0;
    return 1;
}
static int no_fd(void *ctx)
{
    (void)ctx;
    return -1;
}
static void pump(struct peer_node_pool *p[2], unsigned steps)
{
    for (unsigned i = 0; i < steps; i++) {
        now += 100000;
        for (unsigned s = 0; s < 2; s++) {
            peer_node_pool_progress(p[s], now + 20 * NS);
            peer_node_pool_worker_progress(peer_node_pool_worker(p[s], 0));
        }
    }
}
static void alpn_mismatch(void)
{
    for (unsigned node_side = 0; node_side < 2; node_side++) {
        uint8_t seeds[2][32] = {{3}, {4}};
        struct peer_tls_ctx *ctx[2];
        struct peer_tls_conn *tls[2];
        for (unsigned s = 0; s < 2; s++) {
            assert(!peer_tls_ctx_new(seeds[s], s ? "node-b" : "node-a", &ctx[s], NULL, 0));
            if (s == node_side)
                assert(!peer_tls_ctx_node_h2(ctx[s]));
            assert(!peer_tls_conn_new(ctx[s], !s, &tls[s]));
        }
        int fault = 0;
        for (unsigned step = 0; step < 100 && !fault; step++) {
            for (unsigned s = 0; s < 2; s++) {
                if (peer_tls_handshake(tls[s]) < 0) {
                    fault = 1;
                    break;
                }
                uint8_t bytes[512];
                long n;
                while ((n = peer_tls_out(tls[s], bytes, sizeof(bytes))) > 0)
                    assert(!peer_tls_in(tls[1 - s], bytes, (size_t)n));
            }
        }
        assert(fault); /* pair peers cannot silently negotiate node-H2 */
        for (unsigned s = 0; s < 2; s++) {
            peer_tls_conn_free(tls[s]);
            peer_tls_ctx_free(ctx[s]);
        }
    }
}
static const char *rpc_service_uid = "55555555-5555-5555-5555-555555555555";
static const char *rpc_src = "11111111-1111-1111-1111-111111111111";
static const char *rpc_dst = "22222222-2222-2222-2222-222222222222";
static const char *rpc_new = "33333333-3333-3333-3333-333333333333";
static const char *rpc_local = "44444444-4444-4444-4444-444444444444";
static void function_rpc_contract(struct peer_node_pool *p[2],
                                  struct peer_authority *authority[2],
                                  struct peer_node_lane_info info[2])
{
    uint8_t nonce[32] = {1};
    assert(!peer_authority_register_function(authority[1], 101, 1, 305, nonce));
    nonce[0] = 2;
    assert(!peer_authority_register_function(authority[0], 100, 1, 306, nonce));
    struct peer_local_registration r;
    assert(peer_authority_session(authority[1], 101, 1, &r));
    struct peer_flow_origin origin = {.session_id = 101,
                                      .session_epoch = 1,
                                      .generation = r.peer.generation,
                                      .channel_slot = r.peer.slot};
    strcpy(origin.pod_uid, r.identity.pod_uid);
    strcpy(origin.namespace_name, r.identity.namespace_name);
    strcpy(origin.service_account, r.identity.service_account);
    uint32_t vip = htonl(0x0a600001), endpoint = htonl(0x0a010001);
    struct peer_node_rpc tx, rx, backend;
    assert(!peer_node_pool_rpc_source(&p[1]->worker[0], info[1].slot, info[1].instance, &origin,
                                      vip, 8080, endpoint, 8080, &tx));
    assert(!peer_node_pool_rpc_destination(&p[0]->worker[0], info[0].slot, info[0].instance,
                                           rpc_src, rpc_dst, 8080, &rx));
    assert(!peer_node_pool_rpc_backend(&rx, &backend));
    for (unsigned s = 0; s < 2; s++)
        peer_authority_retire_sealed(authority[s]);
    assert(peer_node_pool_rpc_validate(&tx) && peer_node_pool_rpc_validate(&rx));
    assert(!peer_authority_release_function(authority[1], 305, rpc_src));
    assert(!peer_node_pool_rpc_active(&tx));
    assert(peer_node_pool_rpc_active(&backend));
    assert(!peer_authority_release_function(authority[0], 306, rpc_dst));
    assert(!peer_node_pool_rpc_active(&rx) && !peer_node_pool_rpc_active(&backend));
    peer_node_pool_rpc_release(&tx);
    peer_node_pool_rpc_release(&rx);
    peer_node_pool_rpc_release(&backend);
    assert(!peer_authority_retired_done(authority[1], 101, 1));
    assert(!peer_authority_retired_done(authority[0], 100, 1));
    assert(peer_authority_release_function(authority[1], 305, rpc_src));
    assert(peer_authority_release_function(authority[0], 306, rpc_dst));
    assert(peer_node_pool_transport_ready(p[0]) && peer_node_pool_transport_ready(p[1]));
}
static struct peer_flow_origin register_rpc(struct peer_authority *authority, unsigned side,
                                            const char *uid, const char *ip, uint64_t session,
                                            uint64_t generation)
{
    uint8_t seal[16] = {9}, nonce[32] = {7};
    nonce[1] = (uint8_t)session;
    struct dmesh_registration_assertion_msg reg = {.type = DMESH_MSG_REG_ASSERTION,
                                                   .version = DMESH_LOCAL_VERSION};
    struct dmesh_workload_identity *id = &reg.identity;
    id->type = DMESH_IDENTITY_TYPE;
    id->version = DMESH_IDENTITY_VERSION;
    dmesh_wire_put_le(id->issued_at_le, 8, 100);
    dmesh_wire_put_le(id->expires_at_le, 8, 130);
    dmesh_wire_put_le(id->channel_generation_le, 8, generation);
    id->channel_slot_le[0] = (uint8_t)session;
    memset(id->daemon_incarnation, 3, 16);
    memcpy(id->nonce, nonce, 32);
    strcpy(id->cluster_id, "cluster");
    strcpy(id->node_name, side ? "node-b" : "node-a");
    strcpy(id->namespace_name, "bench");
    strcpy(id->service_account, "default");
    strcpy(id->pod_uid, uid);
    strcpy(id->pod_ip, ip);
    strcpy(id->pod_name, !strcmp(uid, rpc_src)     ? "caller"
                         : !strcmp(uid, rpc_local) ? "local-caller"
                                                   : "backend");
    strcpy(id->container_name, "app");
    memset(id->container_id, 'a', 64);
    seal_registration(&reg, seal);
    assert(!peer_authority_register(authority, session, 1, seal, nonce, 110, &reg));
    struct peer_flow_origin origin = {.session_id = session,
                                      .session_epoch = 1,
                                      .generation = generation,
                                      .channel_slot = (uint32_t)session};
    strcpy(origin.pod_uid, uid);
    strcpy(origin.namespace_name, "bench");
    strcpy(origin.service_account, "default");
    return origin;
}
static void rpc_contract(struct peer_node_pool *p[2], struct peer_authority *authority[2],
                         struct peer_node_lane_info info[2], char *base, size_t n,
                         const struct topology_signer *signer)
{
    struct peer_node_rpc tx, rx, backend, local, local_backend;
    struct peer_node_pool_worker *src = &p[1]->worker[0], *dst = &p[0]->worker[0];
    uint32_t endpoint = htonl(0x0a010001), vip = htonl(0x0a600001);
    assert(peer_node_pool_rpc_destination(dst, info[0].slot, info[0].instance, rpc_src, rpc_dst,
                                          8080, &rx) == EACCES);
    struct peer_flow_origin origin = register_rpc(authority[1], 1, rpc_src, "10.1.0.2", 101, 5);
    (void)register_rpc(authority[0], 0, rpc_dst, "10.1.0.1", 100, 6);
    assert(!peer_node_pool_rpc_source(src, info[1].slot, info[1].instance, &origin, vip, 8080,
                                      endpoint, 8080, &tx));
    assert(!strcmp(tx.source.uid, rpc_src) && !strcmp(tx.destination.uid, rpc_dst));
    assert(!peer_node_pool_rpc_destination(dst, info[0].slot, info[0].instance, rpc_src,
                                           rpc_dst, 8080, &rx));
    assert(!peer_node_pool_rpc_backend(&rx, &backend) && !backend.source.uid[0]);
    assert(peer_node_pool_rpc_active(&tx) && peer_node_pool_rpc_active(&rx) &&
           peer_node_pool_rpc_active(&backend));
    assert(peer_node_pool_rpc_authority_generation(&tx) == 2 &&
           peer_node_pool_rpc_validate(&tx) == 2);
    assert(!strcmp(rx.destination.name, "backend"));
    assert(rx.vip == vip && rx.vip_port == 8080 && !strcmp(rx.service_uid, rpc_service_uid));
    struct peer_node_rpc rejected;
    assert(peer_node_pool_rpc_destination(dst, info[0].slot, info[0].instance, rpc_src, rpc_dst,
                                          80, &rejected) == EACCES);
    /* Each port identifies a distinct Service on the same registered Pod. */
    struct peer_node_rpc alias;
    assert(!peer_node_pool_rpc_destination(dst, info[0].slot, info[0].instance, rpc_src,
                                           rpc_dst, 9090, &alias));
    assert(!strcmp(alias.service_key, "bench/server-alias") && alias.vip == htonl(0x0a600002) &&
           alias.vip_port == 9090 && alias.session == rx.session);
    peer_node_pool_rpc_release(&alias);
    assert(peer_node_pool_rpc_source(src, info[1].slot, info[1].instance, &origin,
                                     htonl(0x0a600002), 8080, endpoint, 8080,
                                     &rejected) == EACCES);
    assert(peer_node_pool_rpc_source(src, info[1].slot, info[1].instance, &origin, vip, 80,
                                     endpoint, 8080, &rejected) == EACCES);
    assert(peer_node_pool_rpc_source(src, info[1].slot, info[1].instance, &origin, vip, 8080,
                                     endpoint, 9090, &rejected) == EACCES);
    struct peer_flow_origin forged = origin;
    strcpy(forged.pod_uid, rpc_dst);
    assert(peer_node_pool_rpc_source(src, info[1].slot, info[1].instance, &forged, vip, 8080,
                                     endpoint, 8080, &rejected) == EACCES);
    forged = origin;
    forged.generation++;
    assert(peer_node_pool_rpc_source(src, info[1].slot, info[1].instance, &forged, vip, 8080,
                                     endpoint, 8080, &rejected) == EACCES);
    assert(peer_node_pool_rpc_destination(dst, info[0].slot, info[0].instance, rpc_dst, rpc_dst,
                                          8080, &rejected) == EACCES);
    struct peer_flow_origin local_origin =
        register_rpc(authority[0], 0, rpc_local, "10.1.0.3", 102, 7);
    /* Intra-node routing has no RDMA lane to supply an owner. It must still
     * preserve the caller Wi, including when Wi is not zero. */
    struct peer_node_pool_worker local_worker = {.authority = authority[0], .id = 7};
    struct peer_node_rpc same_worker;
    assert(!peer_node_pool_rpc_local(&local_worker, &local_origin, vip, 8080, endpoint, 8080,
                                     &same_worker));
    assert(same_worker.worker == 7);
    peer_node_pool_rpc_release(&same_worker);
    assert(!peer_node_pool_rpc_local(dst, &local_origin, vip, 8080, endpoint, 8080, &local));
    assert(!peer_node_pool_rpc_backend(&local, &local_backend) && !local_backend.source_active);
    uint64_t local_generation = peer_node_pool_rpc_validate(&local);
    assert(local_generation && peer_node_pool_rpc_validate(&local_backend) == local_generation);
    peer_authority_retire_session(authority[0], 102, 1);
    assert(!peer_node_pool_rpc_active(&local) && peer_node_pool_rpc_active(&local_backend));
    /* A cache hit must still observe registration revocation without any
     * signed topology publication. The independent backend pin stays valid. */
    assert(peer_authority_generation(authority[0]) == local_generation);
    assert(!peer_node_pool_rpc_authority_generation(&local));
    assert(peer_node_pool_rpc_authority_generation(&local_backend) == local_generation);
    peer_node_pool_rpc_release(&local);
    peer_node_pool_rpc_release(&local_backend);
    char doc[4096];
    memcpy(doc, base, n);
    doc[n] = 0;
    doc[8] = '3';
    size_t bytes = topology_sign(signer, doc, n);
    for (unsigned s = 0; s < 2; s++)
        assert(peer_authority_adopt(authority[s], doc, bytes, signer->keys) ==
               DMESH_TOPOLOGY_ADOPTED);
    assert(peer_node_pool_rpc_authority_generation(&tx) == 3 &&
           peer_node_pool_rpc_validate(&tx) == 3);
    assert(peer_node_pool_rpc_validate(&rx) == 3 && peer_node_pool_rpc_validate(&backend) == 3);
    /* Endpoint removal changes authorization while both registrations remain
     * active: an old successful generation must not authorize new body polls. */
    memcpy(doc, base, n);
    doc[n] = 0;
    doc[8] = '4';
    char endpoint_line[128];
    snprintf(endpoint_line, sizeof(endpoint_line), "endpoint=bench/server,%s\n", rpc_dst);
    char *endpoint_start = strstr(doc, endpoint_line);
    assert(endpoint_start);
    size_t endpoint_len = strlen(endpoint_line);
    memmove(endpoint_start, endpoint_start + endpoint_len,
            strlen(endpoint_start + endpoint_len) + 1);
    bytes = topology_sign(signer, doc, n - endpoint_len);
    for (unsigned s = 0; s < 2; s++)
        assert(peer_authority_adopt(authority[s], doc, bytes, signer->keys) ==
               DMESH_TOPOLOGY_ADOPTED);
    assert(peer_node_pool_rpc_authority_generation(&tx) == 4 &&
           peer_node_pool_rpc_authority_generation(&rx) == 4);
    assert(!peer_node_pool_rpc_validate(&tx) && !peer_node_pool_rpc_validate(&rx));
    assert(peer_node_pool_rpc_validate(&backend) ==
           4); /* backend IO is not per-caller policy */
    /* A new Pod reuses the IP. Old RPCs and delayed headers keep the old UID;
     * no old binding may adopt the new registration or endpoint. */
    memcpy(doc, base, n);
    doc[n] = 0;
    doc[8] = '5';
    char *change = doc;
    while ((change = strstr(change, rpc_dst))) {
        memcpy(change, rpc_new, 36);
        change += 36;
    }
    bytes = topology_sign(signer, doc, n);
    for (unsigned s = 0; s < 2; s++)
        assert(peer_authority_adopt(authority[s], doc, bytes, signer->keys) ==
               DMESH_TOPOLOGY_ADOPTED);
    (void)register_rpc(authority[0], 0, rpc_new, "10.1.0.1", 200, 8);
    assert(!peer_node_pool_rpc_active(&tx) && !peer_node_pool_rpc_active(&rx) &&
           !peer_node_pool_rpc_active(&backend));
    assert(peer_node_pool_rpc_destination(dst, info[0].slot, info[0].instance, rpc_src, rpc_dst,
                                          8080, &rejected) == EACCES);
    struct peer_node_rpc new_tx, new_rx;
    assert(!peer_node_pool_rpc_source(src, info[1].slot, info[1].instance, &origin, vip, 8080,
                                      endpoint, 8080, &new_tx));
    assert(!strcmp(new_tx.destination.uid, rpc_new));
    assert(!peer_node_pool_rpc_destination(dst, info[0].slot, info[0].instance, rpc_src,
                                           rpc_new, 8080, &new_rx));
    assert(new_rx.session == 200 && new_rx.generation == 8 && rx.session == 100);
    peer_authority_retire_session(authority[1], 101, 1);
    assert(!peer_node_pool_rpc_active(&new_tx));
    struct peer_node_rpc *pins[] = {&tx, &rx, &backend, &new_tx, &new_rx};
    for (unsigned i = 0; i < sizeof(pins) / sizeof(*pins); i++)
        peer_node_pool_rpc_release(pins[i]);
    for (unsigned s = 0; s < 2; s++) {
        peer_authority_retire_all(authority[s]);
        unsigned cursor = 0;
        struct peer_local_registration r;
        while (peer_authority_retiring(authority[s], &cursor, &r))
            assert(!peer_authority_retired_done(authority[s], r.session_id, r.session_epoch));
    }
    base[8] = '6';
    memcpy(doc, base, n);
    bytes = topology_sign(signer, doc, n);
    for (unsigned s = 0; s < 2; s++)
        assert(peer_authority_adopt(authority[s], doc, bytes, signer->keys) ==
               DMESH_TOPOLOGY_ADOPTED);
    assert(fake[0].prepared == 1 && fake[1].prepared == 1);
}
int main(int argc, char **argv)
{
    int quarantine = argc == 2 && !strcmp(argv[1], "--quarantine");
    assert(argc == 1 || quarantine);
    alpn_mismatch();
    uint8_t seeds[2][32] = {{1}, {2}}, pub[2][32];
    struct topology_signer signer;
    topology_signer_open(&signer);
    struct peer_node_pool *p[2];
    struct peer_authority *authority[2];
    struct peer_node_pool_config cfg[2] = {0};
    unsigned ports[2];
    for (unsigned s = 0; s < 2; s++) {
        fake[s] = (struct fake){.side = s};
        EVP_PKEY_free(ed25519_key(seeds[s], pub[s]));
        strcpy(cfg[s].node, s ? "node-b" : "node-a");
        strcpy(cfg[s].cluster, "cluster");
        cfg[s].seed = seeds[s];
        cfg[s].workers = 1;
        cfg[s].mtu = 1024;
        cfg[s].boot[0] = s + 1;
        cfg[s].now_ns = test_now;
        assert(!peer_authority_new("cluster", cfg[s].node, 4, &authority[s]));
        cfg[s].authority = authority[s];
        char error[256];
        assert(!peer_carrier_tcp_new(htonl(INADDR_LOOPBACK), 0, &cfg[s].control,
                                     &cfg[s].control_ctx, error, sizeof(error)));
        ports[s] = ((struct tcp_ctx *)cfg[s].control_ctx)->port;
        cfg[s].crypto = (struct peer_crypto_adapter){
            .ctx = &fake[s], .submit = crypto_submit, .poll = crypto_poll, .fd = no_fd};
        cfg[s].drivers[0] = (struct peer_pair_driver){.ctx = &fake[s],
                                                      .carrier = &raw_ops,
                                                      .prepare = prepare,
                                                      .activate = activate,
                                                      .close = destroy};
        assert(!peer_node_pool_new(&cfg[s], &p[s]));
    }
    char base[4096];
    size_t n = (size_t)sprintf(base, "version=1\n");
    for (unsigned s = 0; s < 2; s++) {
        n += (size_t)sprintf(base + n, "node=node-%c,127.0.0.1:%u,", 'a' + s, ports[s]);
        for (unsigned i = 0; i < 32; i++)
            n += (size_t)sprintf(base + n, "%02x", pub[s][i]);
        base[n++] = '\n';
    }
    /* H2 client node-b, TLS dial leader node-a; no Pods or RPCs exist. */
    n += (size_t)sprintf(base + n, "node_pool=node-b,node-a,1,7\n");
    char doc[4096];
    memcpy(doc, base, n);
    size_t signed_len = topology_sign(&signer, doc, n);
    for (unsigned s = 0; s < 2; s++)
        assert(peer_authority_adopt(authority[s], doc, signed_len, signer.keys) ==
               DMESH_TOPOLOGY_ADOPTED);
    pump(p, 200);
    assert(fake[0].prepared == 1 && fake[1].prepared == 1 && fake[0].activated &&
           fake[1].activated);
    assert(!memcmp(fake[0].tx_key, fake[1].rx_key, 20) &&
           !memcmp(fake[1].tx_key, fake[0].rx_key, 20));
    assert(memcmp(fake[0].tx_key, fake[0].rx_key, 20));
    assert(!peer_node_pool_transport_ready(p[0]) && !peer_node_pool_transport_ready(p[1]));
    unsigned cursor = 0;
    struct peer_node_lane_info info[2];
    assert(!peer_node_pool_lane_next(&p[0]->worker[0], &cursor, &info[0]));
    fake[0].bootstrap = fake[1].bootstrap = 1;
    pump(p, 200);
    for (unsigned s = 0; s < 2; s++) {
        cursor = 0;
        assert(peer_node_pool_lane_next(&p[s]->worker[0], &cursor, &info[s]) == 1);
        assert(info[s].client == s && info[s].revision == 7);
        assert(!peer_node_pool_lane_attach(&p[s]->worker[0], info[s].slot, info[s].instance));
        assert(peer_node_pool_lane_attach(&p[s]->worker[0], info[s].slot, info[s].instance) ==
               -ESTALE);
        assert(!peer_node_pool_transport_ready(p[s]));
        assert(!peer_node_pool_lane_ready(&p[s]->worker[0], info[s].slot, info[s].instance));
        assert(peer_node_pool_transport_ready(p[s]));
    }
    assert(peer_node_pool_lane_write(&p[1]->worker[0], info[1].slot, info[1].instance, "PRI",
                                     3) == 3);
    char bytes[3];
    assert(peer_node_pool_lane_read(&p[0]->worker[0], info[0].slot, info[0].instance, bytes,
                                    3) == 3);
    assert(!memcmp(bytes, "PRI", 3));
    n += (size_t)sprintf(
        base + n,
        "pod=%s,node-b,bench,default,10.1.0.2,caller\n"
        "pod=%s,node-a,bench,default,10.1.0.1,backend\n"
        "pod=%s,node-a,bench,default,10.1.0.3,local-caller\n"
        "service=bench/server,10.96.0.1:8080,55555555-5555-5555-5555-555555555555\n"
        "endpoint=bench/server,%s\n"
        "service=bench/server-alias,10.96.0.2:9090,66666666-6666-6666-6666-666666666666\n"
        "endpoint=bench/server-alias,%s\n",
        rpc_src, rpc_dst, rpc_local, rpc_dst, rpc_dst);
    n += (size_t)sprintf(base + n,
                         "function=node-b,305,%s,caller,-\n"
                         "function=node-a,306,%s,backend,server\n",
                         rpc_src, rpc_dst);
    base[8] = '2';
    memcpy(doc, base, n);
    signed_len = topology_sign(&signer, doc, n);
    for (unsigned s = 0; s < 2; s++)
        assert(peer_authority_adopt(authority[s], doc, signed_len, signer.keys) ==
               DMESH_TOPOLOGY_ADOPTED);
    pump(p, 100);
    assert(fake[0].prepared == 1 && fake[1].prepared == 1);
    function_rpc_contract(p, authority, info);
    rpc_contract(p, authority, info, base, n, &signer);
    for (unsigned s = 0; s < 2; s++) {
        unsigned controls = 0;
        for (unsigned i = 0; i < 2 * POOLS; i++)
            controls += !!p[s]->controls[i].session;
        assert(controls == 1); /* no second directional TLS connection */
    }
    /* Direction changes without a newer pool revision are rejected even when
     * the topology document's version increased and its signature is valid. */
    char reverse[4096];
    memcpy(reverse, base, n);
    reverse[n] = 0;
    reverse[8] = '7';
    char *direction = strstr(reverse, "node_pool=node-b,node-a");
    assert(direction);
    memcpy(direction, "node_pool=node-a,node-b", strlen("node_pool=node-a,node-b"));
    signed_len = topology_sign(&signer, reverse, n);
    for (unsigned s = 0; s < 2; s++)
        assert(peer_authority_adopt(authority[s], reverse, signed_len, signer.keys) ==
               DMESH_TOPOLOGY_ROLLBACK);
    memcpy(reverse, base, n);
    reverse[n] = 0;
    reverse[8] = '7';
    char *mode = strstr(reverse, "node_pool=node-b,node-a,1,7\n");
    assert(mode);
    char *end = strchr(mode, '\n');
    assert(end);
    static const char suffix[] = ",bidirectional";
    memmove(end + sizeof(suffix) - 1, end, n - (size_t)(end - reverse));
    memcpy(end, suffix, sizeof(suffix) - 1);
    signed_len = topology_sign(&signer, reverse, n + sizeof(suffix) - 1);
    for (unsigned s = 0; s < 2; s++)
        assert(peer_authority_adopt(authority[s], reverse, signed_len, signer.keys) ==
               DMESH_TOPOLOGY_ROLLBACK);
    /* A late GRANT acknowledgement must not be mistaken for the BLOCK batch
     * required by a newer revoke operation. */
    assert(submit(p[0], &p[0]->peers[0], GRANT));
    retire(p[0], &p[0]->peers[0]);
    assert(p[0]->worker[0].lanes[info[0].slot].granted); /* BLOCK has not reached Wi yet */
    assert(peer_node_pool_lane_write(&p[0]->worker[0], info[0].slot, info[0].instance, "x",
                                     1) == -ESTALE);
    assert(peer_node_pool_worker_stop(&p[0]->worker[0]) == EBUSY);
    assert(peer_node_pool_worker_stop(&p[1]->worker[0]) == EBUSY);
    pump(p, 100);
    assert(!fake[0].destroyed && !fake[1].destroyed);
    for (unsigned s = 0; s < 2; s++) {
        assert(peer_node_pool_lane_write(&p[s]->worker[0], info[s].slot, info[s].instance, "x",
                                         1) == -ESTALE);
        assert(!peer_node_pool_lane_detach(&p[s]->worker[0], info[s].slot, info[s].instance));
    }
    if (quarantine)
        fake[0].close_fail = 1;
    pump(p, 200);
    for (unsigned s = 0; s < 2; s++) {
        if (quarantine && !s) {
            assert(!fake[s].destroyed && fake[s].blocked == 1);
            assert(peer_association_phase(p[s]->registry, p[s]->peers[0].token) ==
                   PEER_ASSOC_QUARANTINED);
            assert(!peer_node_pool_transport_ready(p[s]));
            assert(peer_node_pool_worker_stop(&p[s]->worker[0]) == EBUSY);
            assert(peer_node_pool_free(&p[s]) == EBUSY);
            continue; /* this mock's unresolved fence intentionally stays charged */
        }
        assert(fake[s].destroyed == 1 && fake[s].blocked == 1);
        assert(!peer_node_pool_worker_stop(&p[s]->worker[0]));
        assert(!peer_node_pool_free(&p[s]));
        assert(!peer_authority_free(authority[s]));
    }
    topology_signer_close(&signer);
    puts(quarantine ? "node pool: failed QP fence remains quarantined and NotReady PASS"
                    : "node pool: signed no-Pod prewarm, pinned TLS/direction, bilateral "
                      "IPsec, bootstrap, H2/reader gate, raw bytes, shutdown fence PASS");
}
