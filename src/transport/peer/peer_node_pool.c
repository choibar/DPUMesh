#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "peer_node_pool.h"
#include "peer_p2c.h"
#include "peer_control_session.h"
#include "../common/comch_common.h"
#include <arpa/inet.h>
#include <errno.h>
#include <openssl/crypto.h>
#include <openssl/rand.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define POOLS PEER_RDMA_PEERS
#define QUEUE 32u
#define WORKERS PEER_RDMA_MAX_WORKERS
#define NS 1000000000ull
_Static_assert(PEER_ASSOC_LANES_MAX <= 32, "node lane failure bitmap capacity");
enum command_type { PREPARE = 1, ENABLE, GRANT, BLOCK, DESTROY, FORGET };
struct command {
    unsigned slot, wire_lane;
    uint64_t instance;
    enum command_type type;
    struct peer_node_lane_info info;
    struct peer_verbs_endpoint endpoint;
};
struct completion {
    unsigned slot, worker, wire_lane;
    uint64_t instance;
    enum command_type type;
    int status;
    struct peer_verbs_endpoint endpoint;
};
struct command_queue { _Atomic unsigned head, tail; struct command entries[QUEUE]; };
struct event_queue { _Atomic unsigned head, tail; struct completion entries[QUEUE]; };
struct worker_lane {
    void *connection;
    uint64_t instance;
    struct peer_node_lane_info info;
    int granted, attached, claimed, enabled;
};
struct peer_node_pool_worker {
    struct peer_pair_driver driver;
    struct worker_lane lanes[PEER_NODE_LANES_MAX];
    struct command_queue commands;
    struct event_queue events;
    struct command pending[PEER_NODE_LANES_MAX];
    int pending_valid[PEER_NODE_LANES_MAX];
    _Atomic int stopped, h2_ready[PEER_NODE_LANES_MAX], failed[PEER_NODE_LANES_MAX], admission[PEER_NODE_LANES_MAX];
    const _Atomic uint64_t *lease_deadline;
    uint64_t (*now_ns)(void *);
    void *now_ctx;
    struct peer_authority *authority;
    unsigned id, cursor, slots;
    unsigned p2c_rng; /* After initialization only the owning worker draws. */
    _Atomic uint64_t p2c_policy[POOLS];
};
struct control {
    struct peer_node_pool *pool;
    struct peer_control_session *session;
    int initiator;
    char remote[DMESH_K8S_NAME_MAX];
};
struct node_peer {
    int used, seen, valid, client, prepared, remote_params, params_sent, opened, retiring, granted;
    unsigned local, lane_count;
    bool bidirectional;
    uint64_t instance, revision, created, command_at;
    char node[DMESH_K8S_NAME_MAX];
    uint8_t key[32], association[16];
    uint32_t ip, spi[2];
    uint16_t port;
    struct control *control;
    struct peer_verbs_endpoint endpoint[PEER_ASSOC_LANES_MAX];
    struct peer_sec_lane lane[PEER_ASSOC_LANES_MAX];
    unsigned remaining;
    struct peer_assoc_token token;
    struct peer_crypto_request request;
    int request_live, submitted, worker_done, worker_status, blocked, destroyed;
    enum command_type waiting, completed;
    struct peer_lb_remote_cache remote_load;
    uint64_t local_load_sent;
    uint32_t failed_sent;
};
struct peer_node_pool {
    struct peer_node_pool_config cfg;
    struct peer_tls_ctx *tls;
    struct peer_associations *registry;
    struct peer_node_pool_worker worker[WORKERS];
    struct control controls[2*POOLS];
    struct node_peer peers[POOLS];
    /* Control owns lease publication; workers only read it. Unlike resource
     * commands, a renewal must not wait for every owner's event loop. */
    _Atomic uint64_t lease_deadline[POOLS];
    uint8_t key[32];
    uint64_t generation, authority_generation, now, deadline;
    int deployment_valid;
    unsigned required;
    int reported_ready;
    struct peer_lb_local_snapshot local_load;
    uint64_t local_load_at;
};

/* Wire indices are identical on both nodes. Slots are local to one worker:
 * primary slots retain the fixed mapping layout, secondary slots follow. */
static unsigned lane_slot(const struct peer_node_pool *p, const struct node_peer *peer,
                          unsigned wire_lane)
{
    return (unsigned)(peer - p->peers) + POOLS * (wire_lane / p->cfg.workers);
}

static unsigned request_source(const struct node_peer *peer)
{
    unsigned primary = peer->client ? peer->local : 1 - peer->local;
    return primary | (peer->bidirectional ? PEER_NODE_BIDIRECTIONAL : 0);
}

static uint64_t clock_now(void *unused)
{
    (void)unused;
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec*NS+t.tv_nsec;
}
/* Either owner may close these atomic gates; only the worker touches the QP.
 * A failed H2 parser cannot be restarted over its leftover byte stream. Keep
 * this lane quarantined until explicit pool retirement, without touching the
 * peer's control session, crypto association or other lanes. */
static void quarantine_lane(struct peer_node_pool_worker *w,unsigned slot)
{
    atomic_store(&w->failed[slot],1);
    atomic_store(&w->admission[slot],0);
    atomic_store(&w->h2_ready[slot],0);
}
static int token_equal(struct peer_assoc_token a, struct peer_assoc_token b)
{ return a.manager == b.manager && a.slot == b.slot && a.generation == b.generation; }
static struct node_peer *by_token(struct peer_node_pool *p, struct peer_assoc_token token)
{
    for (unsigned i=0; i<POOLS; i++)
        if (p->peers[i].opened && token_equal(p->peers[i].token, token)) return &p->peers[i];
    return NULL;
}
static void publish_lease(struct peer_node_pool *p, struct node_peer *peer)
{
    uint64_t deadline=p->deadline;
    uint64_t control=peer->control ? peer_control_session_lease_deadline(peer->control->session) : 0;
    if(control<deadline) deadline=control;
    _Atomic uint64_t *published=&p->lease_deadline[peer-p->peers];
    if(atomic_load_explicit(published,memory_order_relaxed)!=deadline)
        atomic_store_explicit(published,deadline,memory_order_release);
}
/* Reserve enough mailbox space for every lane on every owner. Only the
 * dispatcher produces these commands; workers only free queue capacity.
 * The association advances after every lane acknowledges the same command. */
static int submit(struct peer_node_pool *p, struct node_peer *peer, enum command_type type)
{
    if (peer->waiting) return 0;
    unsigned lanes_per_worker=peer->lane_count/p->cfg.workers;
    for (unsigned i=0;i<p->cfg.workers;i++) {
        struct command_queue *q=&p->worker[i].commands;
        if (atomic_load_explicit(&q->tail,memory_order_relaxed)-
            atomic_load_explicit(&q->head,memory_order_acquire)>QUEUE-lanes_per_worker) return 0;
    }
    peer->waiting=type; peer->remaining=peer->lane_count;
    peer->command_at=p->now;
    peer->worker_done=peer->worker_status=0;
    for (unsigned i=0;i<peer->lane_count;i++) {
        unsigned owner=peer->lane[i].worker[peer->local];
        unsigned slot=lane_slot(p,peer,i);
        struct command_queue *q=&p->worker[owner].commands;
        unsigned tail=atomic_load_explicit(&q->tail,memory_order_relaxed);
        struct command c={.slot=slot,.wire_lane=i,.instance=peer->instance,.type=type,
            .endpoint=peer->endpoint[i]};
        /* Control fixes each lane role before enqueueing. The existing
         * release/acquire mailbox hands off the role with the QP operation. */
        bool client=peer->client ^ (peer->bidirectional && i>=p->cfg.workers);
        c.info=(struct peer_node_lane_info){.slot=slot,.instance=peer->instance,
            .revision=peer->revision,.worker=owner,.workers=p->cfg.workers,
            .remote_worker=peer->lane[i].worker[1-peer->local],.client=client};
        strcpy(c.info.node,p->cfg.node); strcpy(c.info.peer,peer->node); strcpy(c.info.cluster,p->cfg.cluster);
        if (type==ENABLE) {
            const struct peer_sec_lane *lane=&peer->lane[i];
            c.endpoint=(struct peer_verbs_endpoint){.qpn=lane->qpn[1-peer->local],
                .psn=lane->psn[1-peer->local],.mtu=lane->mtu,.native=lane->native[1-peer->local]};
            memcpy(c.endpoint.gid,lane->gid[1-peer->local],16);
        }
        q->entries[tail%QUEUE]=c;
        atomic_store_explicit(&q->tail,tail+1,memory_order_release);
    }
    return 1;
}
static int worker_command(struct peer_node_pool_worker *w, const struct command *c,
                          struct completion *e)
{
    struct worker_lane *lane=&w->lanes[c->slot];
    *e=(struct completion){.slot=c->slot,.instance=c->instance,.type=c->type,.worker=w->id,.wire_lane=c->wire_lane};
    if (c->type==PREPARE) {
        if (lane->instance || atomic_load(&w->stopped)) return -1;
        lane->instance=c->instance; lane->info=c->info;
        return w->driver.prepare(w->driver.ctx,&lane->connection,&e->endpoint) ? -1 : 1;
    }
    if (lane->instance!=c->instance) return -1;
    switch(c->type) {
    case ENABLE:
        if (!lane->connection) return -1;
        if (!lane->enabled) {
            if (w->driver.activate(lane->connection,&c->endpoint,1)) return -1;
            lane->enabled=1;
        }
        return w->driver.carrier->established(lane->connection);
    case GRANT:
        if (atomic_load(&w->stopped) || w->driver.carrier->established(lane->connection)!=1) return -1;
        lane->granted=1; return 1;
    case BLOCK:
        lane->granted=0; atomic_store(&w->admission[c->slot],0);
        atomic_store(&w->h2_ready[c->slot],0); return 1;
    case DESTROY:
        lane->granted=0;
        if (lane->attached) return 0;
        if (lane->connection && w->driver.close(lane->connection)) return -2;
        lane->connection=NULL; return 1;
    case FORGET:
        if (lane->attached || lane->connection) return -1;
        memset(lane,0,sizeof(*lane));
        atomic_store(&w->admission[c->slot],0);
        atomic_store(&w->failed[c->slot],0); atomic_store(&w->h2_ready[c->slot],0); return 1;
    default: return -1;
    }
}
int peer_node_pool_worker_progress(struct peer_node_pool_worker *w)
{
    if (!w) return 0;
    int accepted=0;
    int moved=w->driver.carrier->progress(w->driver.ctx,NULL,0,&accepted);
    for (unsigned i=0;i<w->slots;i++) {
        struct worker_lane *l=&w->lanes[i];
        if (l->connection && w->driver.carrier->faulted(l->connection)) {
            quarantine_lane(w,i);
        }
    }
    struct command_queue *cq=&w->commands;
    unsigned head=atomic_load_explicit(&cq->head,memory_order_relaxed);
    while(head!=atomic_load_explicit(&cq->tail,memory_order_acquire)) {
        struct command c=cq->entries[head%QUEUE];
        if(w->pending_valid[c.slot]) break;
        w->pending[c.slot]=c; w->pending_valid[c.slot]=1; head++;
    }
    atomic_store_explicit(&cq->head,head,memory_order_release);
    for (unsigned visit=0;visit<w->slots;visit++) {
        unsigned slot=w->cursor++%w->slots;
        struct event_queue *eq=&w->events;
        unsigned tail=atomic_load_explicit(&eq->tail,memory_order_relaxed);
        if (tail-atomic_load_explicit(&eq->head,memory_order_acquire)==QUEUE) break;
        if(!w->pending_valid[slot]) continue;
        struct completion e;
        int status=worker_command(w,&w->pending[slot],&e);
        if (!status) continue;
        e.status=status==1 ? 0 : status;
        eq->entries[tail%QUEUE]=e;
        atomic_store_explicit(&eq->tail,tail+1,memory_order_release);
        w->pending_valid[slot]=0; moved=1;
    }
    return moved;
}
static struct worker_lane *io_lane(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance)
{
    if (!w || slot>=w->slots) return NULL;
    struct worker_lane *l=&w->lanes[slot];
    uint64_t now=w->now_ns(w->now_ctx);
    int admission=atomic_load_explicit(&w->admission[slot],memory_order_acquire);
    int stopped=atomic_load(&w->stopped);
    uint64_t deadline=atomic_load_explicit(&w->lease_deadline[slot%POOLS],memory_order_acquire);
    if (l->instance!=instance || !l->granted || !admission || stopped ||
        atomic_load(&w->failed[slot]) || now>=deadline) {
        if (atomic_exchange(&w->h2_ready[slot],0))
            fprintf(stderr,"[node pool] LANE_UNAVAILABLE worker=%u slot=%u instance=%llu expected=%llu granted=%d admission=%d stopped=%d now_ns=%llu deadline_ns=%llu expired=%d\n",
                w->id,slot,(unsigned long long)l->instance,(unsigned long long)instance,
                l->granted,admission,stopped,(unsigned long long)now,
                (unsigned long long)deadline,now>=deadline);
        return NULL;
    }
    return l;
}
int peer_node_pool_lane_next(struct peer_node_pool_worker *w,unsigned *cursor,struct peer_node_lane_info *out)
{
    if (!w || !cursor || !out) return -EINVAL;
    while (*cursor<w->slots) {
        unsigned slot=(*cursor)++;
        struct worker_lane *l=io_lane(w,slot,w->lanes[slot].instance);
        if (l && !l->claimed) { *out=l->info; return 1; }
    }
    return 0;
}
/* The control owner publishes weight and expiry in one word. Only the
 * owning Rust worker consumes the PRNG state, once per candidate pair. */
int peer_node_pool_prefer_sub(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance)
{
    if (!w || slot>=w->slots || w->lanes[slot].instance!=instance) return 0;
    uint64_t policy=atomic_load_explicit(&w->p2c_policy[slot%POOLS],memory_order_acquire);
    return peer_p2c_draw_sub(policy,w->now_ns(w->now_ctx),&w->p2c_rng);
}
int peer_node_pool_lane_attach(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance)
{
    struct worker_lane *l=io_lane(w,slot,instance);
    if (!l || l->claimed) return -ESTALE;
    l->claimed=l->attached=1; return 0;
}
int peer_node_pool_lane_ready(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance)
{
    struct worker_lane *l=io_lane(w,slot,instance);
    if (!l || !l->attached) return -ESTALE;
    atomic_store_explicit(&w->h2_ready[slot],1,memory_order_release); return 0;
}
int peer_node_pool_lane_valid(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance)
{ struct worker_lane *l=io_lane(w,slot,instance); return l && l->attached; }
int peer_node_pool_lane_detach(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance)
{
    if (!w || slot>=w->slots || w->lanes[slot].instance!=instance || !w->lanes[slot].attached) return -ESTALE;
    fprintf(stderr,"[node pool] LANE_DETACH worker=%u slot=%u instance=%llu ready=%d failed=%d stopped=%d\n",
        w->id,slot,(unsigned long long)instance,atomic_load(&w->h2_ready[slot]),atomic_load(&w->failed[slot]),atomic_load(&w->stopped));
    w->lanes[slot].attached=w->lanes[slot].granted=0;
    quarantine_lane(w,slot); return 0;
}
long peer_node_pool_lane_read(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance,void *out,size_t len)
{
    struct worker_lane *l=io_lane(w,slot,instance);
    if (!l || !l->attached) return -ESTALE;
    if (!len) return 0;
    long n=w->driver.carrier->recv_msg(l->connection,out,len);
    return n>0?n:n<0?-EIO:-EAGAIN;
}
long peer_node_pool_lane_write(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance,const void *in,size_t len)
{
    struct worker_lane *l=io_lane(w,slot,instance);
    if (!l || !l->attached) return -ESTALE;
    if (!len) return 0;
    if (len>65536) len=65536;
    int n=w->driver.carrier->send_msg(l->connection,in,len);
    return n>0?(long)len:n<0?-EIO:-EAGAIN;
}
int peer_node_pool_worker_stop(struct peer_node_pool_worker *w)
{
    if (!w) return 0;
    if (!atomic_exchange(&w->stopped,1))
        fprintf(stderr,"[node pool] WORKER_STOP worker=%u\n",w->id);
    peer_node_pool_worker_progress(w);
    for(unsigned i=0;i<w->slots;i++) if(w->lanes[i].instance) return EBUSY;
    return 0;
}
int peer_node_pool_worker_fd(struct peer_node_pool_worker *w)
{ return w && w->driver.carrier->epfd ? w->driver.carrier->epfd(w->driver.ctx) : -1; }
struct peer_node_pool_worker *peer_node_pool_worker(struct peer_node_pool *p,unsigned i)
{ return p && i<p->cfg.workers?&p->worker[i]:NULL; }

static void rpc_workload(struct peer_node_rpc_workload *out,const struct dmesh_gen_pod *pod)
{
    out->ip=htonl(pod->ip_be);
    strcpy(out->uid,pod->uid); strcpy(out->node,pod->node_name);
    strcpy(out->namespace_name,pod->namespace_name); strcpy(out->service_account,pod->service_account);
    strcpy(out->name,pod->name);
}
static int rpc_workload_matches(const struct peer_node_rpc_workload *w,const struct dmesh_gen_pod *p)
{
    return p && w->ip==htonl(p->ip_be) && !strcmp(w->node,p->node_name) &&
        !strcmp(w->namespace_name,p->namespace_name) && !strcmp(w->service_account,p->service_account) &&
        !strcmp(w->name,p->name);
}
static const struct dmesh_gen_service *rpc_service(const struct peer_authority_view *v,
    const char *uid,uint16_t port,uint32_t vip,uint16_t vip_port)
{
    const struct dmesh_topology_tables *t=peer_authority_tables(v);
    const struct dmesh_gen_service *found=NULL;
    for(size_t i=0;t && i<t->service_count;i++) {
        const struct dmesh_gen_service *s=&t->services[i];
        if(s->port==port && (!vip || (htonl(s->cluster_ip_be)==vip && s->port==vip_port)) &&
            peer_authority_pod_in_service(v,uid,s->key)) {
            /* The node-H2 header identifies a Pod and port. Two Services
             * sharing that endpoint cannot be distinguished on the wire. */
            if(found || !s->uid[0]) return NULL;
            found=s;
        }
    }
    return found;
}
static int rpc_pin(struct peer_node_pool_worker *w,const struct worker_lane *lane,
    const struct peer_authority_view *v,const struct dmesh_gen_pod *src,const struct dmesh_gen_pod *dst,
    const struct dmesh_gen_service *service,uint16_t port,int outgoing,struct peer_node_rpc *out)
{
    struct peer_local_registration r;
    const struct dmesh_gen_pod *local=outgoing?src:dst;
    if(!src || !dst || !dst->name[0] || !service || lane->info.worker!=w->id ||
        strcmp(src->node_name,outgoing?lane->info.node:lane->info.peer) ||
        strcmp(dst->node_name,outgoing?lane->info.peer:lane->info.node) ||
        !peer_authority_local(w->authority,local->uid,&r) || r.pod_ip!=local->ip_be ||
        strcmp(r.identity.namespace_name,local->namespace_name) ||
        strcmp(r.identity.service_account,local->service_account)) return EACCES;
    (void)v;
    if(peer_authority_watch(w->authority,r.session_id,r.session_epoch,&out->active)) return EACCES;
    out->authority=w->authority; out->session=r.session_id; out->epoch=r.session_epoch;
    out->generation=r.peer.generation; out->worker=lane->info.worker; out->port=port;
    out->outgoing=(uint8_t)outgoing;
    rpc_workload(&out->source,src); rpc_workload(&out->destination,dst);
    strcpy(out->service_key,service->key); strcpy(out->service_uid,service->uid);
    out->vip=htonl(service->cluster_ip_be); out->vip_port=service->port;
    return 0;
}
int peer_node_pool_rpc_source(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance,
    const struct peer_flow_origin *origin,uint32_t original_ip,uint16_t original_port,
    uint32_t endpoint_ip,uint16_t endpoint_port,struct peer_node_rpc *out)
{
    if(!out) return EINVAL;
    memset(out,0,sizeof(*out));
    struct worker_lane *lane=io_lane(w,slot,instance);
    if(!lane || !lane->attached || !lane->info.client || !origin || !endpoint_port) return EACCES;
    struct peer_authority_view *v=peer_authority_acquire(w->authority);
    const struct dmesh_topology_tables *t=peer_authority_tables(v);
    const struct dmesh_gen_pod *src=peer_authority_pod(v,origin->pod_uid),*dst=NULL;
    for(size_t i=0;t && i<t->pod_count;i++) if(htonl(t->pods[i].ip_be)==endpoint_ip) {
        if(dst) { peer_authority_release(v); return EACCES; }
        dst=&t->pods[i];
    }
    struct peer_local_registration r;
    int rc=EACCES;
    if(src && dst && peer_authority_session(w->authority,origin->session_id,origin->session_epoch,&r) &&
        !strcmp(r.identity.pod_uid,src->uid) && r.peer.generation==origin->generation &&
        r.peer.slot==origin->channel_slot && !strcmp(origin->namespace_name,src->namespace_name) &&
        !strcmp(origin->service_account,src->service_account)) {
        const struct dmesh_gen_service *s=rpc_service(v,dst->uid,endpoint_port,0,0);
        if(s && original_ip && original_port==s->port &&
            (original_ip==endpoint_ip || original_ip==htonl(s->cluster_ip_be))) {
            rc=rpc_pin(w,lane,v,src,dst,s,endpoint_port,1,out);
        }
    }
    peer_authority_release(v); return rc;
}
int peer_node_pool_rpc_destination(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance,
    const char *source_uid,const char *destination_uid,uint16_t port,struct peer_node_rpc *out)
{
    if(!out) return EINVAL;
    memset(out,0,sizeof(*out));
    struct worker_lane *lane=io_lane(w,slot,instance);
    if(!lane || !lane->attached || lane->info.client || !source_uid || !destination_uid || !port) return EACCES;
    struct peer_authority_view *v=peer_authority_acquire(w->authority);
    const struct dmesh_gen_pod *src=peer_authority_pod(v,source_uid),*dst=peer_authority_pod(v,destination_uid);
    const struct dmesh_gen_service *s=rpc_service(v,destination_uid,port,0,0);
    int rc=rpc_pin(w,lane,v,src,dst,s,port,0,out);
    peer_authority_release(v); return rc;
}
uint64_t peer_node_pool_rpc_authority_generation(const struct peer_node_rpc *r)
{
    if(!r || !r->active || !atomic_load_explicit(r->active,memory_order_acquire)) return 0;
    if(r->source_active && !atomic_load_explicit(r->source_active,memory_order_acquire)) return 0;
    return peer_authority_generation(r->authority);
}
uint64_t peer_node_pool_rpc_validate(const struct peer_node_rpc *r)
{
    if(!peer_node_pool_rpc_authority_generation(r)) return 0;
    struct peer_authority_view *v=peer_authority_acquire(r->authority);
    const struct dmesh_topology_tables *tables=peer_authority_tables(v);
    int active;
    if(r->outgoing==2) {
        active=rpc_workload_matches(&r->destination,peer_authority_pod(v,r->destination.uid));
    } else {
        const struct dmesh_gen_service *s=rpc_service(v,r->destination.uid,r->port,
            r->outgoing==3?r->vip:0,r->vip_port);
        active=rpc_workload_matches(&r->source,peer_authority_pod(v,r->source.uid)) &&
            rpc_workload_matches(&r->destination,peer_authority_pod(v,r->destination.uid)) &&
            s && !strcmp(s->key,r->service_key) && !strcmp(s->uid,r->service_uid) &&
            r->vip && htonl(s->cluster_ip_be)==r->vip && s->port==r->vip_port;
    }
    uint64_t generation=active && tables && peer_node_pool_rpc_authority_generation(r) ? tables->version:0;
    peer_authority_release(v); return generation;
}
int peer_node_pool_rpc_active(const struct peer_node_rpc *r)
{ return peer_node_pool_rpc_validate(r)!=0; }
int peer_node_pool_rpc_backend(const struct peer_node_rpc *r,struct peer_node_rpc *out)
{
    if(!out) return EINVAL;
    memset(out,0,sizeof(*out));
    if(!r || (r->outgoing!=0 && r->outgoing!=3) || !peer_node_pool_rpc_active(r)) return EACCES;
    *out=*r; out->active=NULL;
    out->source_active=NULL; out->source_session=out->source_epoch=0;
    if(peer_authority_watch(r->authority,r->session,r->epoch,&out->active)) {
        memset(out,0,sizeof(*out)); return EACCES;
    }
    out->outgoing=2; memset(&out->source,0,sizeof(out->source)); return 0;
}
void peer_node_pool_rpc_release(struct peer_node_rpc *r)
{
    if(r && r->active) {
        if(r->source_active) peer_authority_unhold(r->authority,r->source_session,r->source_epoch);
        peer_authority_unhold(r->authority,r->session,r->epoch);
        memset(r,0,sizeof(*r));
    }
}
int peer_node_pool_rpc_local(struct peer_node_pool_worker *w,const struct peer_flow_origin *origin,
    uint32_t original_ip,uint16_t original_port,uint32_t endpoint_ip,uint16_t port,struct peer_node_rpc *out)
{
    if(!out) return EINVAL;
    memset(out,0,sizeof(*out));
    if(!w || atomic_load(&w->stopped) || !origin || !original_ip || !original_port || !port) return EACCES;
    struct peer_authority_view *v=peer_authority_acquire(w->authority);
    const struct dmesh_topology_tables *t=peer_authority_tables(v);
    const struct dmesh_gen_pod *src=peer_authority_pod(v,origin->pod_uid),*dst=NULL;
    for(size_t i=0;t && i<t->pod_count;i++) if(htonl(t->pods[i].ip_be)==endpoint_ip) {
        if(dst) {peer_authority_release(v);return EACCES;} dst=&t->pods[i];
    }
    struct peer_local_registration r;
    int rc=EACCES;
    if(src && dst && !strcmp(src->node_name,dst->node_name) &&
        peer_authority_session(w->authority,origin->session_id,origin->session_epoch,&r) &&
        !strcmp(r.identity.pod_uid,src->uid) && r.peer.generation==origin->generation &&
        r.peer.slot==origin->channel_slot && !strcmp(origin->namespace_name,src->namespace_name) &&
        !strcmp(origin->service_account,src->service_account)) {
        uint32_t vip=original_ip==endpoint_ip && original_port==port?0:original_ip;
        const struct dmesh_gen_service *s=rpc_service(v,dst->uid,port,vip,original_port);
        struct worker_lane lane={.info.worker=w->id};
        strcpy(lane.info.node,src->node_name);strcpy(lane.info.peer,src->node_name);
        rc=rpc_pin(w,&lane,v,src,dst,s,port,0,out);
        if(!rc) {
            out->source_session=r.session_id;out->source_epoch=r.session_epoch;
            if(peer_authority_watch(w->authority,r.session_id,r.session_epoch,&out->source_active)) {
                peer_node_pool_rpc_release(out);rc=EACCES;
            } else {out->outgoing=3;}
        }
    }
    peer_authority_release(v);return rc;
}

int peer_node_pool_fixture_destination(struct peer_node_pool_worker *w,unsigned slot,uint64_t instance,
    const char *source_uid,const char *destination_uid,uint16_t port,struct peer_node_fixture_destination *out)
{
    if(!out) return EINVAL;
    memset(out,0,sizeof(*out));
    struct worker_lane *lane=io_lane(w,slot,instance);
    if(!lane || lane->info.client || !source_uid || !destination_uid || !port) return EACCES;
    struct peer_authority_view *view=peer_authority_acquire(w->authority);
    const struct dmesh_gen_pod *source=peer_authority_pod(view,source_uid);
    const struct dmesh_gen_pod *destination=peer_authority_pod(view,destination_uid);
    struct peer_local_registration r;
    int rc=EACCES;
    if(source && destination && !strcmp(source->node_name,lane->info.peer) &&
        !strcmp(destination->node_name,lane->info.node) &&
        peer_authority_local(w->authority,destination_uid,&r) &&
        r.pod_ip==destination->ip_be &&
        !peer_authority_watch(w->authority,r.session_id,r.session_epoch,&out->active)) {
        out->session=r.session_id; out->epoch=r.session_epoch; out->generation=r.peer.generation;
        out->authority=w->authority;
        out->ip=htonl(r.pod_ip); out->port=port; out->worker=lane->info.worker;
        strcpy(out->namespace_name,r.identity.namespace_name); strcpy(out->service_account,r.identity.service_account);
        rc=0;
    }
    peer_authority_release(view); return rc;
}
int peer_node_pool_fixture_active(const struct peer_node_fixture_destination *d)
{ return d && d->active && atomic_load_explicit(d->active,memory_order_acquire); }
void peer_node_pool_fixture_release(struct peer_node_fixture_destination *d)
{
    if(d && d->active) {
        peer_authority_unhold(d->authority,d->session,d->epoch); memset(d,0,sizeof(*d));
    }
}

static int resolve(void *ctx,const uint8_t key[32],char node[PEER_SEC_NAME_MAX])
{
    struct peer_node_pool *p=((struct control *)ctx)->pool;
    struct peer_authority_view *v=peer_authority_acquire(p->cfg.authority);
    int result=peer_authority_node_by_key(v,key,node);
    peer_authority_release(v); return result;
}
static struct node_peer *control_peer(struct peer_node_pool *p,struct control *c)
{
    const struct peer_sec_hello *h=peer_control_session_remote(c->session);
    for(unsigned i=0;h && i<POOLS;i++)
        if(p->peers[i].used && !strcmp(h->node,p->peers[i].node)) return &p->peers[i];
    return NULL;
}
static int message(void *ctx,const struct peer_sec_header *h,const uint8_t *body)
{
    struct control *c=ctx;
    struct peer_node_pool *p=c->pool;
    struct node_peer *peer=control_peer(p,c);
    if (!peer || !peer->valid || (peer->control && peer->control!=c)) return -1;
    peer->control=c;
    if(h->type==PEER_SEC_NODE_PARAMS) {
        if(h->body_len>=18 && peer_write_get(body+12,2)!=peer->lane_count) {
            fprintf(stderr,"[node pool] peer=%s lane count mismatch: local=%u remote=%u\n",
                peer->node,peer->lane_count,(unsigned)peer_write_get(body+12,2));
            return -1;
        }
        if(h->epoch!=1 || h->body_len<18 || peer->remote_params || peer->opened ||
            peer_write_get(body,8)!=peer->revision || peer_write_get(body+8,2)!=p->cfg.workers ||
            peer_write_get(body+10,2)!=request_source(peer) ||
            peer_write_get(body+14,4)<256) return -1;
        struct peer_sec_lane_params half;
        if(peer_sec_lane_params_decode(body+18,h->body_len-18,0,&half) || half.lane_count!=peer->lane_count ||
            half.mtu!=p->cfg.mtu ||
            memcmp(half.association,h->association,16)) return -1;
        /* Only the TLS dial leader chooses the association. H2 roles are
         * independently fixed by the signed deployment direction. */
        if(c->initiator) {
            if(memcmp(peer->association,h->association,16)) return -1;
        } else memcpy(peer->association,h->association,16);
        peer->spi[peer->local]=(uint32_t)peer_write_get(body+14,4);
        unsigned r=1-peer->local;
        for(unsigned i=0;i<peer->lane_count;i++) {
            if(half.lane[i].id!=i+1 || half.lane[i].generation!=1) return -1;
            peer->lane[i].qpn[r]=half.lane[i].qpn; peer->lane[i].psn[r]=half.lane[i].psn;
            memcpy(peer->lane[i].gid[r],half.lane[i].gid,16); peer->lane[i].native[r]=half.lane[i].native;
        }
        peer->remote_params=1; return 0;
    }
    if(!peer->opened || memcmp(h->association,peer->association,16)) return -1;
    if(h->type==PEER_SEC_NODE_LANE_FAILED) {
        if(h->epoch!=1 || h->body_len!=4) return -1;
        uint32_t mask=(uint32_t)peer_write_get(body,4);
        if(!mask || (peer->lane_count < 32 && (mask >> peer->lane_count))) return -1;
        for(unsigned i=0;i<peer->lane_count;i++) {
            unsigned owner=peer->lane[i].worker[peer->local];
            if(mask & (UINT32_C(1)<<i)) quarantine_lane(&p->worker[owner],lane_slot(p,peer,i));
        }
        return 0;
    }
    if(h->type==PEER_SEC_WORKER_LOAD) {
        if(h->epoch!=1 || !peer->remote_params) return -1;
        int rc=peer_lb_receive(&peer->remote_load,body,h->body_len,p->cfg.workers,p->now);
        if(rc>0 && p->cfg.p2c && peer->client) {
            for(unsigned w=0;w<p->cfg.workers;w++) {
                uint64_t policy=peer_p2c_policy(&peer->remote_load,w,p->now,p->local_load.period_ns,
                                                p->cfg.p2c_alpha_bps);
                atomic_store_explicit(&p->worker[w].p2c_policy[peer-p->peers],policy,memory_order_release);
            }
        }
        return rc<0?-1:0;
    }
    if(h->type==PEER_SEC_REVOKE) return peer_association_revoke(p->registry,peer->token);
    if(h->body_len!=32) return -1;
    return peer_association_signal(p->registry,peer->token,h->type,h->epoch,body,p->now)<0?-1:0;
}
static struct control *open_control(struct peer_node_pool *p,void *connection,int initiator,
                                   const struct node_peer *peer)
{
    struct control *c=NULL;
    for(unsigned i=0;i<2*POOLS;i++) if(!p->controls[i].session) { c=&p->controls[i]; break; }
    if(!c) return NULL;
    c->pool=p; c->initiator=initiator;
    c->remote[0]=0;
    struct peer_control_session_config cfg={.authority_deadline_ns=p->deadline,
        .setup_timeout_ns=10*NS,.control_lease_ns=5*NS,.message=message,.message_ctx=c,
        .resolve=resolve,.resolve_ctx=c};
    strcpy(cfg.local.cluster,p->cfg.cluster); strcpy(cfg.local.node,p->cfg.node);
    memcpy(cfg.local.public_key,p->key,32); memcpy(cfg.local.boot,p->cfg.boot,16);
    cfg.local.workers=p->cfg.workers; cfg.local.node_h2_version=PEER_NODE_H2_VERSION;
    if(peer) { strcpy(cfg.remote_node,peer->node); strcpy(c->remote,peer->node); memcpy(cfg.remote_key,peer->key,32); }
    if(peer_control_session_new(&cfg,p->tls,initiator,p->cfg.control,connection,p->now,&c->session)) return NULL;
    return c;
}
static void retire_at(struct peer_node_pool *p,struct node_peer *peer,unsigned line)
{
    if (!peer->retiring) {
        fprintf(stderr,"[node pool] RETIRE peer=%s instance=%llu caller_line=%u now_ns=%llu opened=%d waiting=%d status=%d\n",
            peer->node,(unsigned long long)peer->instance,line,(unsigned long long)p->now,peer->opened,peer->waiting,peer->worker_status);
        for(unsigned i=0;i<peer->lane_count;i++) {
            unsigned w=peer->lane[i].worker[peer->local];
            int failed=atomic_load(&p->worker[w].failed[lane_slot(p,peer,i)]);
            int stopped=atomic_load(&p->worker[w].stopped);
            if(failed || stopped) fprintf(stderr,"[node pool] RETIRE_WORKER worker=%u failed=%d stopped=%d\n",w,failed,stopped);
        }
    }
    peer->retiring=1; peer->valid=0;
    memset(&peer->remote_load,0,sizeof(peer->remote_load));peer->local_load_sent=0;
    atomic_store_explicit(&p->lease_deadline[peer-p->peers],0,memory_order_release);
    /* Close the producer gate before the worker can consume a queued BLOCK.
     * A delayed completion of an earlier GRANT must not reopen this gate. */
    for(unsigned i=0;i<peer->lane_count;i++) {
        struct peer_node_pool_worker *w=&p->worker[peer->lane[i].worker[peer->local]];
        unsigned slot=lane_slot(p,peer,i);
        atomic_store_explicit(&w->admission[slot],0,memory_order_release);
        atomic_store(&w->h2_ready[slot],0);
        atomic_store(&w->p2c_policy[peer-p->peers],0);
    }
    if(peer->opened) peer_association_revoke(p->registry,peer->token);
}
/* Retain the first retirement call site even with proxy tracing disabled. */
#define retire(p, peer) retire_at((p), (peer), __LINE__)
static void deployment(struct peer_node_pool *p)
{
    /* Explicit runtime shutdown is terminal. A quarantined/detached lane may
     * finish retirement before its siblings; never recreate an association
     * for a worker whose owner has already stopped. */
    for(unsigned w=0;w<p->cfg.workers;w++) if(atomic_load(&p->worker[w].stopped)) {
        p->deployment_valid=0;
        for(unsigned i=0;i<POOLS;i++) if(p->peers[i].used) retire(p,&p->peers[i]);
        return;
    }
    unsigned previous_required=p->required;
    int previous_valid=p->deployment_valid;
    for(unsigned i=0;i<POOLS;i++) p->peers[i].seen=0;
    struct peer_authority_view *v=peer_authority_acquire(p->cfg.authority);
    const struct dmesh_topology_tables *t=peer_authority_tables(v);
    p->required=0; p->deployment_valid=t && p->deadline>p->now;
    const uint8_t *local_key=NULL; uint32_t ip; uint16_t port;
    if(!t || peer_authority_node(v,p->cfg.node,&local_key,&ip,&port)!=1 ||
        CRYPTO_memcmp(local_key,p->key,32)) p->deployment_valid=0;
    int authority_valid=p->deployment_valid;
    for(size_t n=0;t && n<t->node_count;n++) {
        const struct dmesh_gen_node *node=&t->nodes[n];
        if(!strcmp(node->name,p->cfg.node)) continue;
        p->required++;
        const struct dmesh_gen_node_pool *contract=NULL;
        int client=0;
        for(size_t j=0;j<t->node_pool_count;j++) {
            const struct dmesh_gen_node_pool *q=&t->node_pools[j];
            if(!strcmp(q->source,p->cfg.node) && !strcmp(q->destination,node->name)) { contract=q; client=1; }
            if(!strcmp(q->destination,p->cfg.node) && !strcmp(q->source,node->name)) { contract=q; client=0; }
        }
        if(!contract || contract->workers!=p->cfg.workers ||
            (contract->bidirectional && p->cfg.p2c) || !peer_sec_nonzero(node->dpu_static_public_key,32)) {
            p->deployment_valid=0; continue;
        }
        struct node_peer *peer=NULL,*empty=NULL;
        for(unsigned i=0;i<POOLS;i++) {
            if(p->peers[i].used && !strcmp(p->peers[i].node,node->name)) peer=&p->peers[i];
            if(!p->peers[i].used && !empty) empty=&p->peers[i];
        }
        if(peer && (peer->revision!=contract->revision || peer->client!=client ||
            peer->bidirectional!=contract->bidirectional ||
            peer->ip!=node->rdma_ip_be || peer->port!=node->rdma_port ||
            memcmp(peer->key,node->dpu_static_public_key,32))) { retire(p,peer); p->deployment_valid=0; continue; }
        if(!peer) {
            if(!empty || p->generation==UINT64_MAX) { p->deployment_valid=0; continue; }
            peer=empty;
            *peer=(struct node_peer){.used=1,.valid=1,.client=client,.revision=contract->revision,
                .instance=++p->generation,.local=strcmp(p->cfg.node,node->name)>0,
                .bidirectional=contract->bidirectional,
                .lane_count=p->cfg.workers*(1u+(p->cfg.p2c || contract->bidirectional)),
                .ip=node->rdma_ip_be,.port=node->rdma_port,.created=p->now};
            strcpy(peer->node,node->name); memcpy(peer->key,node->dpu_static_public_key,32);
            if(peer->bidirectional)
                fprintf(stderr,"[node pool] bidirectional contract: peer=%s lanes=%u\n",peer->node,peer->lane_count);
            for(unsigned i=0;i<peer->lane_count;i++) {
                struct peer_sec_lane *lane=&peer->lane[i];
                *lane=(struct peer_sec_lane){.id=i+1,.generation=1,.mtu=p->cfg.mtu};
                lane->worker[peer->local]=peer->bidirectional ? i%p->cfg.workers :
                    peer_lane_owner(i,p->cfg.workers,client);
                lane->worker[1-peer->local]=peer->bidirectional ? i%p->cfg.workers :
                    peer_lane_owner(i,p->cfg.workers,!client);
            }
        }
        peer->seen=1;
    }
    if(p->required>POOLS) p->deployment_valid=0;
    for(unsigned i=0;i<POOLS;i++) if(p->peers[i].used && (!p->peers[i].seen || !authority_valid)) retire(p,&p->peers[i]);
    peer_authority_release(v);
    if(previous_required!=p->required || previous_valid!=p->deployment_valid || p->authority_generation==1)
        fprintf(stderr,"[node pool] required=%u deployment_valid=%d workers=%u\n",p->required,p->deployment_valid,p->cfg.workers);
}
static void worker_events(struct peer_node_pool *p)
{
    for(unsigned owner=0;owner<p->cfg.workers;owner++) {
        struct event_queue *q=&p->worker[owner].events;
        unsigned head=atomic_load_explicit(&q->head,memory_order_relaxed);
        while(head!=atomic_load_explicit(&q->tail,memory_order_acquire)) {
            struct completion e=q->entries[head%QUEUE]; head++;
            struct node_peer *peer=&p->peers[e.slot%POOLS];
            if(!peer->used || e.instance!=peer->instance || e.type!=peer->waiting || e.worker!=owner) continue;
            if(e.status) peer->worker_status=e.status;
            if(e.type==PREPARE) peer->endpoint[e.wire_lane]=e.endpoint;
            if(e.type==ENABLE && !e.status)
                fprintf(stderr,"[node pool] RDMA_BOOTSTRAP_READY peer=%s worker=%u qpn=%u instance=%llu remote_worker=%u lane=%u\n",
                    peer->node,owner,peer->endpoint[e.wire_lane].qpn,(unsigned long long)peer->instance,
                    peer->lane[e.wire_lane].worker[1-peer->local],e.wire_lane);
            if(--peer->remaining) continue;
            if(p->now-peer->command_at>NS/2 || peer->worker_status)
                fprintf(stderr,"[node pool] WORKER_COMMAND_DONE peer=%s command=%u status=%d elapsed_ns=%llu now_ns=%llu authority_deadline_ns=%llu control_deadline_ns=%llu\n",
                    peer->node,(unsigned)e.type,peer->worker_status,
                    (unsigned long long)(p->now-peer->command_at),(unsigned long long)p->now,
                    (unsigned long long)p->deadline,(unsigned long long)(peer->control ?
                        peer_control_session_lease_deadline(peer->control->session) : 0));
            peer->waiting=0; peer->worker_done=1; peer->completed=e.type;
            if(e.type==PREPARE) peer->prepared=1; /* Includes failed, possibly quarantined handles. */
            else if(e.type==BLOCK && !peer->worker_status) peer->blocked=1;
            else if(e.type==DESTROY && !peer->worker_status) peer->destroyed=1;
            else if(e.type==GRANT && !peer->worker_status) {
                peer->granted=1;
                if(peer->valid && !peer->retiring && peer_association_admit(p->registry,peer->token,p->now)) {
                    publish_lease(p,peer);
                    for(unsigned i=0;i<peer->lane_count;i++) {
                        struct peer_node_pool_worker *w=&p->worker[peer->lane[i].worker[peer->local]];
                        unsigned slot=lane_slot(p,peer,i);
                        if(!atomic_load(&w->failed[slot]))
                            atomic_store_explicit(&w->admission[slot],1,memory_order_release);
                    }
                }
            } else if(e.type==FORGET && !peer->worker_status) {
                if(peer->opened) peer_association_release(p->registry,peer->token);
                memset(peer,0,sizeof(*peer));
            }
            if(peer->worker_status) retire(p,peer);
        }
        atomic_store_explicit(&q->head,head,memory_order_release);
    }
}
static int params(struct peer_node_pool *p,struct node_peer *peer)
{
    uint8_t bytes[PEER_SEC_BODY_MAX]; size_t len;
    peer_write_put(bytes,peer->revision,8); peer_write_put(bytes+8,p->cfg.workers,2);
    peer_write_put(bytes+10,request_source(peer),2);
    peer_write_put(bytes+12,peer->lane_count,2); peer_write_put(bytes+14,peer->spi[1-peer->local],4);
    struct peer_sec_lane_params half={.mtu=p->cfg.mtu,.lane_count=peer->lane_count};
    memcpy(half.association,peer->association,16);
    for(unsigned i=0;i<peer->lane_count;i++) {
        half.lane[i]=(struct peer_sec_half_lane){.id=i+1,.generation=1,.qpn=peer->endpoint[i].qpn,
            .psn=peer->endpoint[i].psn,.native=peer->endpoint[i].native};
        memcpy(half.lane[i].gid,peer->endpoint[i].gid,16);
    }
    if(peer_sec_lane_params_encode(&half,0,bytes+18,sizeof(bytes)-18,&len)) return -1;
    return peer_control_session_send(peer->control->session,PEER_SEC_NODE_PARAMS,
        peer->association,1,bytes,len+18,p->now);
}
static int open_association(struct peer_node_pool *p,struct node_peer *peer)
{
    struct peer_sec_binding b={.node_h2_version=PEER_NODE_H2_VERSION,.workers=p->cfg.workers,.pool_revision=peer->revision,
        .request_source=request_source(peer),.epoch=1};
    strcpy(b.cluster,p->cfg.cluster);
    memcpy(b.session,peer_control_session_id(peer->control->session),16);
    memcpy(b.association,peer->association,16); memcpy(b.spi,peer->spi,sizeof(b.spi));
    const struct peer_sec_hello *remote=peer_control_session_remote(peer->control->session);
    struct peer_sec_endpoint *l=&b.endpoint[peer->local],*r=&b.endpoint[1-peer->local];
    strcpy(l->node,p->cfg.node); memcpy(l->public_key,p->key,32); memcpy(l->boot,p->cfg.boot,16);
    strcpy(r->node,remote->node); memcpy(r->public_key,remote->public_key,32); memcpy(r->boot,remote->boot,16);
    unsigned i=peer->local;
    for(unsigned w=0;w<peer->lane_count;w++) {
        peer->lane[w].qpn[i]=peer->endpoint[w].qpn; peer->lane[w].psn[i]=peer->endpoint[w].psn;
        memcpy(peer->lane[w].gid[i],peer->endpoint[w].gid,16); peer->lane[w].native[i]=peer->endpoint[w].native;
    }
    uint64_t deadlines[3]={p->deadline,p->deadline,
        peer_control_session_lease_deadline(peer->control->session)};
    if(!peer_control_session_binding_valid(peer->control->session,&b,i,p->now)) return -1;
    int rc=peer_association_open(p->registry,peer_control_session_tls(peer->control->session,p->now),
        &b,i,peer->lane,peer->lane_count,deadlines,p->now,&peer->token);
    if(!rc) peer->opened=1;
    return rc;
}
static void finish_request(struct peer_node_pool *p,struct node_peer *peer,int status)
{
    if(peer->request.action==PEER_CRYPTO_INSTALL_RX || peer->request.action==PEER_CRYPTO_INSTALL_TX || status)
        fprintf(stderr,"[node pool] crypto peer=%s action=%u status=%d\n",peer->node,peer->request.action,status);
    peer_association_complete(p->registry,&peer->request,status,p->now);
    peer_crypto_request_cleanse(&peer->request);
    peer->request_live=peer->submitted=peer->worker_done=0;
}
static void drive_request(struct peer_node_pool *p,struct node_peer *peer)
{
    if(!peer->request_live) return;
    enum peer_crypto_action action=peer->request.action;
    enum command_type cmd=0;
    if(action==PEER_CRYPTO_ENABLE_QPS) cmd=ENABLE;
    if(action==PEER_CRYPTO_DESTROY_QPS) cmd=DESTROY;
    if(action==PEER_CRYPTO_BLOCK && !peer->blocked) cmd=BLOCK;
    if(cmd) {
        if(peer->worker_done && peer->completed==cmd) {
            int status=peer->worker_status;
            peer->worker_done=0;
            if(action!=PEER_CRYPTO_BLOCK || status) { finish_request(p,peer,status); return; }
        } else { if(!peer->waiting) submit(p,peer,cmd); return; }
    }
    if(action==PEER_CRYPTO_RESUME) { finish_request(p,peer,0); return; }
    if(!peer->submitted) {
        int rc=p->cfg.crypto.submit(p->cfg.crypto.ctx,&peer->request);
        if(rc<0) finish_request(p,peer,-1);
        else if(rc) { peer->submitted=1; peer_crypto_request_cleanse(&peer->request); }
    }
}
int peer_node_pool_progress(struct peer_node_pool *p,uint64_t deadline)
{
    if(!p) return 0;
    p->now=p->cfg.now_ns(p->cfg.now_ctx); p->deadline=deadline;
    if(p->authority_generation!=UINT64_MAX) p->authority_generation++;
    deployment(p); worker_events(p);
    void *accepted[POOLS]; int count=0;
    p->cfg.control->progress(p->cfg.control_ctx,accepted,POOLS,&count);
    for(int i=0;i<count;i++) if(!open_control(p,accepted[i],0,NULL)) p->cfg.control->close(accepted[i]);
    for(unsigned i=0;i<2*POOLS;i++) {
        struct control *c=&p->controls[i];
        if(!c->session) continue;
        peer_control_session_authority(c->session,p->authority_generation,deadline,p->now);
        peer_control_session_progress(c->session,p->now);
        struct node_peer *peer=control_peer(p,c);
        int ready=peer_control_session_ready(c->session,p->now);
        const struct peer_sec_hello *remote=peer_control_session_remote(c->session);
        if(ready && (!peer || !peer->valid || memcmp(remote->public_key,peer->key,32) ||
            c->initiator!=(peer->local==0) ||
            (peer->control && peer->control!=c))) ready=0;
        if(ready) {
            if(peer->control!=c) fprintf(stderr,"[node pool] PINNED_CONTROL_READY peer=%s dial_leader=%d revision=%llu h2_client=%d\n",
                peer->node,c->initiator,(unsigned long long)peer->revision,peer->client);
            peer->control=c;
        }
        if(!ready && (peer_control_session_faulted(c->session) || peer_control_session_remote(c->session))) {
            if(peer && peer->control==c) retire(p,peer);
            int held=0;
            for(unsigned j=0;j<POOLS;j++) held |= p->peers[j].used && p->peers[j].control==c;
            if(!held) { peer_control_session_free(c->session); c->session=NULL; }
        }
    }
    struct peer_crypto_completion completion;
    while(p->cfg.crypto.poll(p->cfg.crypto.ctx,&completion)==1) {
        struct node_peer *peer=by_token(p,completion.token);
        if(peer && peer->request_live && peer->submitted && completion.operation==peer->request.operation &&
            completion.action==peer->request.action && completion.epoch==peer->request.binding.epoch &&
            !memcmp(completion.session,peer->request.binding.session,16) &&
            !memcmp(completion.association,peer->association,16)) finish_request(p,peer,completion.status);
    }
    for(unsigned i=0;i<POOLS;i++) {
        struct node_peer *peer=&p->peers[i];
        if(!peer->used) continue;
        int failed=p->cfg.crypto.healthy && !p->cfg.crypto.healthy(p->cfg.crypto.ctx);
        for(unsigned w=0;w<p->cfg.workers;w++)
            failed |= atomic_load(&p->worker[w].stopped);
        if(failed) retire(p,peer);
        if(peer->retiring) {
            if(peer->opened) {
                if(peer_association_phase(p->registry,peer->token)==PEER_ASSOC_DEAD && !peer->waiting) submit(p,peer,FORGET);
            } else if(!peer->waiting) {
                if(!peer->prepared || peer->destroyed) {
                    if(peer->prepared) submit(p,peer,FORGET);
                    else memset(peer,0,sizeof(*peer));
                } else submit(p,peer,DESTROY);
            }
            drive_request(p,peer); continue;
        }
        if(!peer->control) {
            if(peer->local==0) {
                int dialing=0;
                for(unsigned j=0;j<2*POOLS;j++) {
                    dialing |= p->controls[j].session && p->controls[j].initiator && !strcmp(p->controls[j].remote,peer->node);
                }
                if(!dialing) {
                    void *connection=NULL;
                    if(p->cfg.control->connect(p->cfg.control_ctx,htonl(peer->ip),peer->port,&connection)>=0 && connection &&
                        !open_control(p,connection,1,peer)) p->cfg.control->close(connection);
                }
            }
            continue;
        }
        if(!peer_control_session_ready(peer->control->session,p->now)) { retire(p,peer); continue; }
        if(peer->opened) {
            uint32_t mask=0;
            for(unsigned lane=0;lane<peer->lane_count;lane++) {
                unsigned w=peer->lane[lane].worker[peer->local];
                if(atomic_load(&p->worker[w].failed[lane_slot(p,peer,lane)])) mask|=UINT32_C(1)<<lane;
            }
            if(mask!=peer->failed_sent) {
                uint8_t body[4];peer_write_put(body,mask,4);
                if(peer_control_session_send(peer->control->session,PEER_SEC_NODE_LANE_FAILED,
                    peer->association,1,body,sizeof(body),p->now)==1) peer->failed_sent=mask;
            }
        }
        if(!peer->prepared && !peer->waiting && (peer->local==0 || peer->remote_params)) {
            if(peer->local==0 && RAND_bytes(peer->association,16)!=1) { retire(p,peer); continue; }
            uint32_t spi=0;
            for(unsigned attempt=0;attempt<64;attempt++) {
                if(RAND_bytes((uint8_t *)&spi,4)!=1) break;
                int busy=spi<256;
                for(unsigned j=0;j<POOLS;j++) busy |= p->peers[j].used && p->peers[j].spi[1-p->peers[j].local]==spi;
                if(!busy) break;
                spi=0;
            }
            if(!spi) { retire(p,peer); continue; }
            peer->spi[1-peer->local]=spi; submit(p,peer,PREPARE); continue;
        }
        if(peer->prepared && !peer->params_sent) {
            int rc=params(p,peer);
            if(rc<0) retire(p,peer);
            else if(rc) peer->params_sent=1;
        }
        if(peer->params_sent && peer->remote_params && !peer->opened && open_association(p,peer)) retire(p,peer);
        if(peer->opened) {
            for(unsigned source=0;source<3;source++) peer_association_renew(p->registry,peer->token,source,
                p->authority_generation,source==2?peer_control_session_lease_deadline(peer->control->session):deadline,p->now);
            if(peer_association_admit(p->registry,peer->token,p->now)) {
                if(peer->granted) publish_lease(p,peer);
                else if(!peer->waiting) submit(p,peer,GRANT);
            }
        }
        drive_request(p,peer);
        if(!peer->opened && p->now-peer->created>30*NS) retire(p,peer);
    }
    peer_associations_tick(p->registry,p->now);
    struct peer_crypto_request request;
    for(unsigned budget=0;budget<POOLS && peer_associations_next(p->registry,p->now,&request)==1;budget++) {
        struct node_peer *peer=by_token(p,request.token);
        if(peer && !peer->request_live) {
            peer->request=request; peer->request_live=1; peer->worker_done=0;
            drive_request(p,peer);
        } else peer_association_complete(p->registry,&request,-1,p->now);
        peer_crypto_request_cleanse(&request);
    }
    struct peer_assoc_event event;
    for(unsigned budget=0;budget<POOLS && peer_associations_event(p->registry,&event)==1;budget++) {
        struct node_peer *peer=by_token(p,event.token);
        int rc=peer && peer->control?peer_control_session_send(peer->control->session,event.type,
            event.association,event.epoch,event.digest,32,p->now):-1;
        if(!rc) break;
        peer_association_event_sent(p->registry,&event);
    }
    /* Only this control owner serializes/sends load snapshots. They use the
     * existing mTLS association, never a worker's data lane or a new socket. */
    if(p->local_load.sequence && p->now>=p->local_load_at && p->now-p->local_load_at<p->local_load.period_ns) {
        uint8_t body[PEER_LB_MAX];size_t bytes;
        if(!peer_lb_encode(&p->local_load,body,sizeof(body),&bytes)) for(unsigned i=0;i<POOLS;i++) {
            struct node_peer *peer=&p->peers[i];
            if(!peer->valid || peer->retiring || !peer->granted || !peer->control ||
               peer->local_load_sent==p->local_load.sequence) continue;
            if(peer_control_session_send(peer->control->session,PEER_SEC_WORKER_LOAD,
                peer->association,1,body,bytes,p->now)==1) peer->local_load_sent=p->local_load.sequence;
        }
    }
    int ready=peer_node_pool_transport_ready(p);
    if(ready!=p->reported_ready) {
        fprintf(stderr,"[node pool] TRANSPORT_READY=%d required=%u workers=%u\n",ready,p->required,p->cfg.workers);
        p->reported_ready=ready;
    }
    return 1;
}
void peer_node_pool_load_publish(struct peer_node_pool *p,const struct dmesh_worker_load *w,
                                 size_t count,uint64_t period)
{
    if(!p || count!=p->cfg.workers || !period || period>UINT64_MAX/3 || p->local_load.sequence==UINT64_MAX) return;
    if(!peer_lb_snapshot(&p->local_load,w,count,period,p->local_load.sequence+1)) p->local_load_at=p->cfg.now_ns(p->cfg.now_ctx);
}
bool peer_node_pool_filter_workers(struct peer_node_pool *p,const struct dmesh_flow_spec *f,
                                   struct dmesh_worker_load *w,size_t count)
{
    if(!p || !f || !w || count!=p->cfg.workers || f->mode!=DMESH_FLOW_MODE_CLIENT) return false;
    bool remote = false;
    struct peer_authority_view *v=peer_authority_acquire(p->cfg.authority);
    const struct dmesh_topology_tables *t=peer_authority_tables(v);
    /* An OPEN carries a VIP, not yet an RPC endpoint. Exclude a worker if a
     * candidate remote node has quarantined all its mapped lanes. */
    for(size_t e=0;t && e<t->endpoint_count;e++) {
        const struct dmesh_gen_endpoint *ep=&t->endpoints[e];
        const struct dmesh_gen_service *svc=&t->services[ep->service];
        const struct dmesh_gen_pod *pod=&t->pods[ep->pod];
        if(svc->port!=f->service_port || (htonl(svc->cluster_ip_be)!=f->service_ip &&
            htonl(pod->ip_be)!=f->service_ip) || !strcmp(pod->node_name,p->cfg.node)) continue;
        remote = true;
        for(unsigned i=0;i<POOLS;i++) if(p->peers[i].used && !strcmp(p->peers[i].node,pod->node_name)) {
            const struct node_peer *peer=&p->peers[i];
            unsigned slot=i+(peer->bidirectional && !peer->client ? POOLS : 0);
            for(size_t j=0;j<count;j++)
                if(atomic_load(&p->worker[j].failed[slot]) &&
                   (!p->cfg.p2c || atomic_load(&p->worker[j].failed[i+POOLS])))
                    w[j].eligible=false;
        }
    }
    peer_authority_release(v);
    return remote;
}
int peer_node_pool_load_select(struct peer_node_pool *p,const struct dmesh_flow_spec *f,
                               const struct dmesh_worker_load *w,size_t count,size_t cursor)
{
    if(!p || !f || (p->cfg.p2c && !f->migration) || count!=p->cfg.workers || !p->local_load.sequence || !p->deployment_valid) return -2;
    uint64_t now=p->cfg.now_ns(p->cfg.now_ctx);
    if(now<p->local_load_at || now-p->local_load_at>=3*p->local_load.period_ns) return -2;
    struct peer_authority_view *v=peer_authority_acquire(p->cfg.authority);
    const struct dmesh_topology_tables *t=peer_authority_tables(v);
    unsigned matched=0;int bad=0;unsigned char used[POOLS]={0};
    struct peer_lb_remote_snapshot remote={0};
    /* Service VIP: conservatively consider every possible remote node (H2
     * endpoint balancing happens after OPEN). Direct Pod IP: only that node.
     * Never charge unrelated peers; local-only destinations keep local LB. */
    for(size_t e=0;t && e<t->endpoint_count;e++) {
        const struct dmesh_gen_endpoint *ep=&t->endpoints[e];
        const struct dmesh_gen_service *svc=&t->services[ep->service];
        const struct dmesh_gen_pod *pod=&t->pods[ep->pod];
        if(svc->port!=f->service_port || (htonl(svc->cluster_ip_be)!=f->service_ip &&
            htonl(pod->ip_be)!=f->service_ip) || !strcmp(pod->node_name,p->cfg.node)) continue;
        unsigned i=0;for(;i<POOLS;i++) if(p->peers[i].used && !strcmp(p->peers[i].node,pod->node_name)) break;
        if(i==POOLS) {bad=1;break;}
        if(used[i]) continue;
        used[i]=1;struct node_peer *peer=&p->peers[i];
        if(!peer->valid || peer->retiring || (!peer->client && !peer->bidirectional) ||
            !peer->granted || !peer->control ||
            !peer_control_session_ready(peer->control->session,now) ||
            !peer_lb_fresh(&peer->remote_load,now,p->local_load.period_ns)) {bad=1;break;}
        const struct peer_lb_remote_snapshot *sample=&peer->remote_load.remote_sample;
        struct peer_lb_remote_snapshot mapped;
        if(p->cfg.p2c) {
            /* Use the surviving lane or the RPC-weighted mean when both
             * lanes are available, including for the current owner. */
            mapped=*sample;
            for(unsigned w=0;w<count;w++) {
                int main_failed=atomic_load(&p->worker[w].failed[i]);
                int sub_failed=atomic_load(&p->worker[w].failed[i+POOLS]);
                const struct peer_lb_remote_worker *sub=&sample->remote_worker[(w+1)%count];
                if(main_failed && sub_failed) mapped.remote_worker[w].remote_valid=0;
                else if(main_failed) mapped.remote_worker[w]=*sub;
                else if(!sub_failed)
                    mapped.remote_worker[w]=peer_p2c_expected_load(&sample->remote_worker[w],sub,
                                                                   p->cfg.p2c_alpha_bps);
            }
            sample=&mapped;
        }
        peer_lb_merge(&remote,sample,!matched++);
    }
    peer_authority_release(v);
    if(bad || !matched) return -2;
    return f->migration ? peer_lb_select_migration(w,&remote,count,cursor,f->current_worker)
                        : peer_lb_select(w,&remote,count,cursor);
}
int peer_node_pool_transport_ready(struct peer_node_pool *p)
{
    if(!p || !p->deployment_valid ||
        p->cfg.now_ns(p->cfg.now_ctx)>=p->deadline) return 0;
    for(unsigned w=0;w<p->cfg.workers;w++) {
        if(atomic_load(&p->worker[w].stopped)) return 0;
        unsigned ready=0;
        for(unsigned i=0;i<POOLS;i++) {
            struct node_peer *peer=&p->peers[i];
            if(!peer->used || !peer->valid || !peer->granted) continue;
            for(unsigned bank=0;bank<peer->lane_count/p->cfg.workers;bank++) {
                unsigned slot=i+bank*POOLS;
                if(atomic_load(&p->worker[w].failed[slot]) ||
                    !atomic_load_explicit(&p->worker[w].h2_ready[slot],memory_order_acquire)) return 0;
            }
            ready++;
        }
        if(ready!=p->required) return 0;
    }
    return 1;
}
int peer_node_pool_new(const struct peer_node_pool_config *cfg,struct peer_node_pool **out)
{
    if(!out) return EINVAL;
    *out=NULL;
    if(!cfg || !cfg->workers || cfg->workers>WORKERS ||
        (cfg->p2c && (cfg->workers<2 || cfg->p2c_alpha_bps>PEER_P2C_FULL_WEIGHT)) ||
        !cfg->authority || !cfg->seed || !cfg->control ||
        !cfg->control_ctx || !cfg->node[0] || !memchr(cfg->node,0,sizeof(cfg->node)) ||
        !cfg->cluster[0] || !memchr(cfg->cluster,0,sizeof(cfg->cluster)) ||
        !peer_sec_nonzero(cfg->boot,16) || !peer_crypto_adapter_valid(&cfg->crypto) ||
        !cfg->control->connect || !cfg->control->progress ||
        !cfg->control->close || !cfg->control->ctx_free) return EINVAL;
    for(unsigned i=0;i<cfg->workers;i++) {
        const struct peer_pair_driver *d=&cfg->drivers[i];
        if(!d->ctx || !d->carrier || !d->prepare || !d->activate || !d->close || d->prepare_pair ||
            !d->carrier->progress || !d->carrier->established || !d->carrier->faulted ||
            !d->carrier->recv_msg || !d->carrier->send_msg || !d->carrier->ctx_free) return EINVAL;
        for(unsigned j=0;j<i;j++) if(d->ctx==cfg->drivers[j].ctx) return EINVAL;
    }
    struct peer_node_pool *p=calloc(1,sizeof(*p));
    if(!p) return ENOMEM;
    p->cfg=*cfg; p->cfg.seed=NULL;
    if(!p->cfg.now_ns) p->cfg.now_ns=clock_now;
    /* boot is random per process. Give each worker its own sequence so
     * workers receiving the same telemetry do not draw in lockstep. */
    unsigned boot_seed=(unsigned)peer_write_get(cfg->boot,4);
    for(unsigned i=0;i<cfg->workers;i++) {
        p->worker[i].p2c_rng=boot_seed+i;
        p->worker[i].driver=cfg->drivers[i]; p->worker[i].now_ns=p->cfg.now_ns;
        p->worker[i].now_ctx=cfg->now_ctx; p->worker[i].authority=cfg->authority; p->worker[i].id=i;
        p->worker[i].lease_deadline=p->lease_deadline; p->worker[i].slots=PEER_NODE_LANES_MAX;
    }
    struct peer_assoc_limits limits={.pairs=POOLS,.lanes=POOLS*cfg->workers*PEER_NODE_QPS_PER_PEER,.sas=2*POOLS,
        .setup_timeout_ns=30*NS,.overlap_ns=2*NS};
    if(peer_tls_ctx_new(cfg->seed,cfg->node,&p->tls,NULL,0) || peer_tls_ctx_node_h2(p->tls) ||
        peer_associations_new(&limits,&p->registry)) {
        peer_tls_ctx_free(p->tls); free(p); return EIO;
    }
    peer_tls_ctx_public_key(p->tls,p->key); *out=p; return 0;
}
int peer_node_pool_free(struct peer_node_pool **ptr)
{
    if(!ptr || !*ptr) return 0;
    struct peer_node_pool *p=*ptr;
    for(unsigned i=0;i<p->cfg.workers;i++) if(!atomic_load(&p->worker[i].stopped)) return EBUSY;
    for(unsigned i=0;i<POOLS;i++) if(p->peers[i].used) return EBUSY;
    if(peer_associations_free(p->registry)) return EBUSY;
    for(unsigned i=0;i<2*POOLS;i++) peer_control_session_free(p->controls[i].session);
    for(unsigned i=0;i<p->cfg.workers;i++)
        p->worker[i].driver.carrier->ctx_free(p->worker[i].driver.ctx);
    p->cfg.control->ctx_free(p->cfg.control_ctx); peer_tls_ctx_free(p->tls);
    free(p); *ptr=NULL; return 0;
}
