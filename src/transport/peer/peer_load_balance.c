#include "peer_load_balance.h"
#include "peer_write_protocol.h"
#include <string.h>
#include <limits.h>

uint64_t peer_lb_add(uint64_t a, uint64_t b)
{ return b > UINT64_MAX-a ? UINT64_MAX : a+b; }
static uint64_t maximum(uint64_t a, uint64_t b) { return a>b?a:b; }
int peer_lb_snapshot(struct peer_lb_local_snapshot *s,const struct dmesh_worker_load *w,
                     size_t count,uint64_t period,uint64_t sequence)
{
    if (!s || !w || !count || count>PEER_RDMA_MAX_WORKERS || !period || period>UINT64_MAX/3 || !sequence) return -1;
    memset(s,0,sizeof(*s)); s->count=(unsigned)count;s->period_ns=period;s->sequence=sequence;
    for (unsigned i=0;i<count;i++) s->worker[i]=(struct peer_lb_local_worker){
        .flow_instr_ps=w[i].flow_instr_ps,.pending_instr_ps=w[i].pending_instr_ps,
        .worker_instr_ps=w[i].worker_instr_ps,.busy_permille=w[i].busy_permille,
        .valid=(w[i].busy_valid?PEER_LB_BUSY:0)|(w[i].worker_instr_valid?PEER_LB_INSTR:0)};
    return 0;
}
int peer_lb_encode(const struct peer_lb_local_snapshot *s,void *out,size_t cap,size_t *len)
{
    if (!s || !out || !len || !s->count || s->count>PEER_RDMA_MAX_WORKERS ||
        !s->period_ns || s->period_ns>UINT64_MAX/3 || !s->sequence || cap<PEER_LB_HEADER+s->count*PEER_LB_WORKER) return -1;
    *len=PEER_LB_HEADER+s->count*PEER_LB_WORKER;uint8_t *p=out;memset(p,0,*len);
    peer_write_put(p,PEER_LB_VERSION,2);peer_write_put(p+2,s->count,2);
    peer_write_put(p+8,s->sequence,8);peer_write_put(p+16,s->period_ns,8);
    for (unsigned i=0;i<s->count;i++) {
        const struct peer_lb_local_worker *w=&s->worker[i];uint8_t *b=p+PEER_LB_HEADER+i*PEER_LB_WORKER;
        if (w->valid & ~(PEER_LB_BUSY|PEER_LB_INSTR)) return -1;
        peer_write_put(b,w->flow_instr_ps,8);peer_write_put(b+8,w->pending_instr_ps,8);
        peer_write_put(b+16,w->worker_instr_ps,8);peer_write_put(b+24,w->busy_permille,4);
        peer_write_put(b+28,w->valid,4);
    }
    return 0;
}
int peer_lb_receive(struct peer_lb_remote_cache *cache,const void *data,size_t len,unsigned count,uint64_t now)
{
    if (!cache || !data || !count || count>PEER_RDMA_MAX_WORKERS ||
        len!=PEER_LB_HEADER+count*PEER_LB_WORKER) return -1;
    const uint8_t *p=data;struct peer_lb_remote_snapshot s={.count=count};
    if (peer_write_get(p,2)!=PEER_LB_VERSION || peer_write_get(p+2,2)!=count || peer_write_get(p+4,4)) return -1;
    s.remote_sequence=peer_write_get(p+8,8);s.remote_period_ns=peer_write_get(p+16,8);
    if (!s.remote_sequence || !s.remote_period_ns || s.remote_period_ns>UINT64_MAX/3) return -1;
    for (unsigned i=0;i<count;i++) {
        const uint8_t *b=p+PEER_LB_HEADER+i*PEER_LB_WORKER;
        s.remote_worker[i]=(struct peer_lb_remote_worker){.remote_flow_instr_ps=peer_write_get(b,8),
            .remote_pending_instr_ps=peer_write_get(b+8,8),.remote_worker_instr_ps=peer_write_get(b+16,8),
            .remote_busy_permille=(uint32_t)peer_write_get(b+24,4),.remote_valid=(uint32_t)peer_write_get(b+28,4)};
        if (s.remote_worker[i].remote_valid & ~(PEER_LB_BUSY|PEER_LB_INSTR)) return -1;
    }
    /* Duplicates/replays do not refresh freshness. Session changes clear cache. */
    if (s.remote_sequence<=cache->remote_sample.remote_sequence) return 0;
    cache->remote_sample=s;cache->remote_received_ns=now;return 1;
}
int peer_lb_fresh(const struct peer_lb_remote_cache *c,uint64_t now,uint64_t local_period)
{
    if (!c || !c->remote_sample.remote_sequence || !local_period || now<c->remote_received_ns) return 0;
    uint64_t period=c->remote_sample.remote_period_ns<local_period?c->remote_sample.remote_period_ns:local_period;
    return period && period<=UINT64_MAX/3 && now-c->remote_received_ns<3*period;
}
void peer_lb_merge(struct peer_lb_remote_snapshot *out,const struct peer_lb_remote_snapshot *s,int first)
{
    if (first) { *out=*s;return; }
    for (unsigned i=0;i<out->count;i++) {
        struct peer_lb_remote_worker *a=&out->remote_worker[i];const struct peer_lb_remote_worker *b=&s->remote_worker[i];
        a->remote_flow_instr_ps=maximum(a->remote_flow_instr_ps,b->remote_flow_instr_ps);
        a->remote_worker_instr_ps=maximum(a->remote_worker_instr_ps,b->remote_worker_instr_ps);
        a->remote_pending_instr_ps=maximum(a->remote_pending_instr_ps,b->remote_pending_instr_ps);
        a->remote_busy_permille=(uint32_t)maximum(a->remote_busy_permille,b->remote_busy_permille);
        a->remote_valid &= b->remote_valid;
    }
}
int peer_lb_select(const struct dmesh_worker_load *w,const struct peer_lb_remote_snapshot *remote,size_t n,size_t cursor)
{
    if (!w || !remote || !n || n!=remote->count || n>PEER_RDMA_MAX_WORKERS) return -2;
    for (size_t i=0;i<n;i++) if (w[i].eligible && w[i].assigned<w[i].capacity) {
        if (!(remote->remote_worker[i].remote_valid&PEER_LB_INSTR)) return -2;
    }
    int chosen=-1;uint64_t best=0,sum_best=0,flow_best=0;
    for (size_t o=0;o<n;o++) {
        size_t i=(cursor+o)%n;if (!w[i].eligible || w[i].assigned>=w[i].capacity) continue;
        const struct peer_lb_remote_worker *r=&remote->remote_worker[i];
        uint64_t local=peer_lb_add(w[i].flow_instr_ps,w[i].pending_instr_ps);
        uint64_t remote_load=peer_lb_add(r->remote_worker_instr_ps,r->remote_pending_instr_ps);
        uint64_t score=maximum(local,remote_load),sum=peer_lb_add(local,remote_load);
        if (chosen<0 || score<best || (score==best && (sum<sum_best ||
            (sum==sum_best && (local<flow_best || (local==flow_best && w[i].assigned<w[chosen].assigned)))))) {
            chosen=(int)i;best=score;sum_best=sum;flow_best=local;
        }
    }
    return chosen;
}
int peer_lb_select_migration(const struct dmesh_worker_load *w,
                             const struct peer_lb_remote_snapshot *remote,
                             size_t n,size_t cursor,size_t current)
{
    if (!w || !remote || current>=n || n!=remote->count || n>PEER_RDMA_MAX_WORKERS)
        return -2;
    if (!(remote->remote_worker[current].remote_valid&PEER_LB_INSTR)) return -2;
    int chosen=peer_lb_select(w,remote,n,cursor);
    if (chosen<0) return chosen;
    const struct peer_lb_remote_worker *from=&remote->remote_worker[current];
    const struct peer_lb_remote_worker *to=&remote->remote_worker[chosen];
    uint64_t current_score=maximum(peer_lb_add(w[current].flow_instr_ps,w[current].pending_instr_ps),
        peer_lb_add(from->remote_worker_instr_ps,from->remote_pending_instr_ps));
    uint64_t target_score=maximum(peer_lb_add(w[chosen].flow_instr_ps,w[chosen].pending_instr_ps),
        peer_lb_add(to->remote_worker_instr_ps,to->remote_pending_instr_ps));
    return target_score<current_score ? chosen : -1;
}
