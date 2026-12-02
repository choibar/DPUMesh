/* Three real pinned TLS sessions, 16 independent owner mailboxes per node.
 * NIC endpoints/crypto are fake; authority, control protocol and barriers are real. */
#include <assert.h>
#include <sys/stat.h>
#include "src/transport/peer/peer_node_pool.c"
#include "src/transport/peer/peer_carrier_tcp.c"
#define N 3u
struct owner;
struct nic {
    struct owner *owner;
    struct nic *remote;
    unsigned qpn;
    int active, ready;
    char bytes[16]; size_t length;
};
struct owner { unsigned node, worker, prepared, closed; struct nic nic[N-1]; };
struct crypto { struct peer_crypto_completion queue[16]; unsigned head,tail; };
static struct owner owners[N][WORKERS];
static struct crypto crypto[N];
static struct peer_node_pool *pools[N];
static uint64_t test_time=NS;
static unsigned count;
static uint64_t clock_test(void *unused) { (void)unused;return test_time; }
static int progress(void *ctx,void **accepted,int cap,int *n)
{ (void)ctx;(void)accepted;(void)cap;*n=0;return 0; }
static int ready(void *ctx) { struct nic *n=ctx;return n->active && n->ready; }
static int fault(void *ctx) { (void)ctx;return 0; }
static void release(void *ctx) { (void)ctx; }
static int send_bytes(void *ctx,const void *in,size_t len)
{
    struct nic *n=ctx,*r=n->remote;
    assert(n->active && r && r->active && len<=sizeof(r->bytes));
    if(r->length) return 0;
    memcpy(r->bytes,in,len);r->length=len;return 1;
}
static long read_bytes(void *ctx,void *out,size_t len)
{
    struct nic *n=ctx;size_t take=n->length<len?n->length:len;
    memcpy(out,n->bytes,take);memmove(n->bytes,n->bytes+take,n->length-take);n->length-=take;
    return (long)take;
}
static const struct peer_carrier_ops ops={.progress=progress,.established=ready,.faulted=fault,
    .send_msg=send_bytes,.recv_msg=read_bytes,.close=release,.ctx_free=release};
static int prepare(void *ctx,void **out,struct peer_verbs_endpoint *endpoint)
{
    struct owner *o=ctx;assert(o->prepared<N-1);
    struct nic *n=&o->nic[o->prepared++];
    n->owner=o;n->qpn=1+o->node*10000+o->worker*100+o->prepared;
    *endpoint=(struct peer_verbs_endpoint){.qpn=n->qpn,.psn=11,.mtu=1024,.native={.bytes=1,.data={1}}};
    endpoint->gid[0]=1;*out=n;return 0;
}
static int activate(void *ctx,const struct peer_verbs_endpoint *endpoint,int protected)
{
    struct nic *n=ctx;assert(protected && !n->active);
    for(unsigned s=0;s<N;s++) for(unsigned w=0;w<count;w++) for(unsigned j=0;j<N-1;j++) {
        struct nic *remote=&owners[s][w].nic[j];
        if(remote->qpn==endpoint->qpn) {
            assert(w==n->owner->worker && s!=n->owner->node);
            n->remote=remote;n->active=1;
            /* Hold one peer's bootstrap, while the other pair can activate. */
            n->ready=s!=2 && n->owner->node!=2;return 0;
        }
    }
    assert(0);return -1;
}
static int close_nic(void *ctx)
{ struct nic *n=ctx;n->active=0;n->owner->closed++;return 0; }
static int submit_crypto(void *ctx,const struct peer_crypto_request *r)
{
    struct crypto *c=ctx;assert(c->tail-c->head<16 && r->lane_count==count);
    for(unsigned w=0;w<count;w++) {
        assert(r->lanes[w].worker[0]==w && r->lanes[w].worker[1]==w);
        assert(r->lanes[w].id==w+1);
    }
    struct peer_crypto_completion *e=&c->queue[c->tail++%16];
    *e=(struct peer_crypto_completion){.token=r->token,.operation=r->operation,
        .action=r->action,.epoch=r->binding.epoch};
    memcpy(e->session,r->binding.session,16);memcpy(e->association,r->binding.association,16);
    return 1;
}
static int poll_crypto(void *ctx,struct peer_crypto_completion *e)
{ struct crypto *c=ctx;if(c->head==c->tail)return 0;*e=c->queue[c->head++%16];return 1; }
static int no_fd(void *ctx) { (void)ctx;return -1; }
static void pump(unsigned steps)
{
    for(unsigned step=0;step<steps;step++) {
        test_time+=100000;
        for(unsigned s=0;s<N;s++) {
            peer_node_pool_progress(pools[s],test_time+20*NS);
            for(unsigned w=0;w<count;w++) peer_node_pool_worker_progress(peer_node_pool_worker(pools[s],w));
        }
    }
}
static size_t sign_doc(char *doc,size_t n,EVP_PKEY *key)
{
    uint8_t sig[64];size_t bytes=64;EVP_MD_CTX *ctx=EVP_MD_CTX_new();assert(ctx);
    assert(EVP_DigestSignInit(ctx,NULL,NULL,NULL,key)==1);
    assert(EVP_DigestSign(ctx,sig,&bytes,(const uint8_t *)doc,n)==1);EVP_MD_CTX_free(ctx);
    n+=(size_t)sprintf(doc+n,"signature=test,");
    for(unsigned i=0;i<64;i++) n+=(size_t)sprintf(doc+n,"%02x",sig[i]);
    doc[n++]='\n';return n;
}
static void stalled_worker_does_not_stall_lease_renewal(void)
{
    struct peer_node_pool *p=pools[0];
    struct peer_node_pool_worker *stalled=&p->worker[0];
    unsigned command_tail=atomic_load(&stalled->commands.tail);
    uint64_t previous=atomic_load(&p->lease_deadline[0]);
    /* Keep authenticated control heartbeats moving for longer than the
     * five-second lease, while one owner is occupied by unrelated setup. */
    for(unsigned step=0;step<800;step++) {
        test_time+=10000000;
        for(unsigned s=0;s<N;s++) {
            peer_node_pool_progress(pools[s],test_time+20*NS);
            for(unsigned w=0;w<count;w++)
                if(s || w) peer_node_pool_worker_progress(&pools[s]->worker[w]);
        }
        for(unsigned w=0;w<count;w++) {
            struct peer_node_lane_info info=p->worker[w].lanes[0].info;
            assert(peer_node_pool_lane_valid(&p->worker[w],info.slot,info.instance));
        }
    }
    assert(atomic_load(&p->lease_deadline[0])>previous);
    assert(atomic_load(&stalled->commands.tail)==command_tail);
    assert(!stalled->pending_valid[0]);
    assert(peer_node_pool_transport_ready(p));

    /* Publication stays bounded by both authority and the actual peer
     * heartbeat. It never creates an independent grace period. */
    peer_node_pool_progress(p,test_time+NS/2);
    assert(atomic_load(&p->lease_deadline[0])==test_time+NS/2);
    peer_node_pool_progress(p,test_time+20*NS);
    uint64_t deadline=atomic_load(&p->lease_deadline[0]);
    assert(deadline==peer_control_session_lease_deadline(p->peers[0].control->session));
    struct peer_node_lane_info info=stalled->lanes[0].info;
    assert(peer_node_pool_lane_valid(stalled,info.slot,info.instance));
    uint64_t saved=test_time;test_time=deadline;
    assert(peer_node_pool_lane_write(stalled,info.slot,info.instance,"x",1)==-ESTALE);
    test_time=saved;
    assert(!peer_node_pool_lane_ready(stalled,info.slot,info.instance));
}
int main(int argc,char **argv)
{
    assert(argc<=3);count=argc>1?(unsigned)strtoul(argv[1],NULL,10):16;assert(count && count<=WORKERS);
    int mismatch=argc==3 && !strcmp(argv[2],"--mismatch");assert(!mismatch || count>1);
    char keys[]="/tmp/dmesh-node-multi-XXXXXX";assert(mkdtemp(keys));
    uint8_t seed[N][32]={{1},{2},{3}},pub[N][32],sign_seed[32]={9},sign_pub[32];
    EVP_PKEY *signer=EVP_PKEY_new_raw_private_key(EVP_PKEY_ED25519,NULL,sign_seed,32);size_t size=32;
    assert(EVP_PKEY_get_raw_public_key(signer,sign_pub,&size)==1);
    char path[256];snprintf(path,sizeof(path),"%s/test.key",keys);
    FILE *file=fopen(path,"wb");assert(file && fwrite(sign_pub,1,32,file)==32);fclose(file);chmod(path,0600);
    unsigned ports[N];struct peer_authority *authorities[N];
    for(unsigned s=0;s<N;s++) {
        struct peer_node_pool_config cfg={.seed=seed[s],.workers=(mismatch && s==2)?count-1:count,.mtu=1024,.now_ns=clock_test};
        snprintf(cfg.node,sizeof(cfg.node),"node-%c",'a'+s);strcpy(cfg.cluster,"cluster");cfg.boot[0]=s+1;
        EVP_PKEY *key=EVP_PKEY_new_raw_private_key(EVP_PKEY_ED25519,NULL,seed[s],32);size=32;
        assert(EVP_PKEY_get_raw_public_key(key,pub[s],&size)==1);EVP_PKEY_free(key);
        assert(!peer_authority_new("cluster",cfg.node,4,&authorities[s]));cfg.authority=authorities[s];
        char error[256];assert(!peer_carrier_tcp_new(htonl(INADDR_LOOPBACK),0,
            &cfg.control,&cfg.control_ctx,error,sizeof(error)));
        ports[s]=((struct tcp_ctx *)cfg.control_ctx)->port;
        cfg.crypto=(struct peer_crypto_adapter){.ctx=&crypto[s],.submit=submit_crypto,.poll=poll_crypto,.fd=no_fd};
        for(unsigned w=0;w<count;w++) {
            struct owner *o=&owners[s][w];o->node=s;o->worker=w;
            cfg.drivers[w]=(struct peer_pair_driver){.ctx=o,.carrier=&ops,.prepare=prepare,.activate=activate,.close=close_nic};
        }
        if(count>1) {
            struct peer_pair_driver saved=cfg.drivers[1];cfg.drivers[1]=cfg.drivers[0];
            assert(peer_node_pool_new(&cfg,&pools[s])==EINVAL);cfg.drivers[1]=saved;
        }
        assert(!peer_node_pool_new(&cfg,&pools[s]));
        assert(!peer_node_pool_worker(pools[s],count));
    }
    char base[8192],doc[8192];size_t n=(size_t)sprintf(base,"version=1\n");
    for(unsigned s=0;s<N;s++) {
        n+=(size_t)sprintf(base+n,"node=node-%c,127.0.0.1:%u,",'a'+s,ports[s]);
        for(unsigned j=0;j<32;j++) n+=(size_t)sprintf(base+n,"%02x",pub[s][j]);
        base[n++]='\n';
    }
    for(unsigned a=0;a<N;a++) for(unsigned b=a+1;b<N;b++)
        n+=(size_t)sprintf(base+n,"node_pool=node-%c,node-%c,%u,7\n",'a'+a,'a'+b,count);
    memcpy(doc,base,n);size_t bytes=sign_doc(doc,n,signer);
    for(unsigned s=0;s<N;s++)assert(peer_authority_adopt(authorities[s],doc,bytes,keys)==DMESH_TOPOLOGY_ADOPTED);
    pump(600);
    if(mismatch) {
        for(unsigned s=0;s<N;s++) {
            assert(!peer_node_pool_transport_ready(pools[s]));
            for(unsigned w=0;w<count;w++) assert(owners[s][w].prepared==(s==2?0:1));
            for(unsigned w=0;w<pools[s]->cfg.workers;w++) peer_node_pool_worker_stop(&pools[s]->worker[w]);
        }
        pump(500);
        for(unsigned s=0;s<N;s++) {assert(!peer_node_pool_free(&pools[s]));assert(!peer_authority_free(authorities[s]));}
        EVP_PKEY_free(signer);unlink(path);rmdir(keys);
        puts("node pool: mismatched worker contract refused without min(worker) remap PASS");return 0;
    }
    for(unsigned s=0;s<N;s++) {
        assert(!peer_node_pool_transport_ready(pools[s]));
        for(unsigned w=0;w<count;w++)assert(owners[s][w].prepared==N-1);
    }
    for(unsigned s=0;s<2;s++) for(unsigned w=0;w<count;w++) {
        unsigned cursor=0;struct peer_node_lane_info info;
        assert(peer_node_pool_lane_next(&pools[s]->worker[w],&cursor,&info)==1);
        assert(!strcmp(info.peer,s?"node-a":"node-b")); /* Peer C cannot stall A/B. */
    }
    for(unsigned s=0;s<N;s++)for(unsigned w=0;w<count;w++)for(unsigned j=0;j<N-1;j++)owners[s][w].nic[j].ready=1;
    pump(200);
    struct peer_node_lane_info info[N][WORKERS][N-1];
    for(unsigned s=0;s<N;s++) for(unsigned w=0;w<count;w++) {
        unsigned cursor=0;
        for(unsigned j=0;j<N-1;j++) {
            assert(peer_node_pool_lane_next(&pools[s]->worker[w],&cursor,&info[s][w][j])==1);
            assert(info[s][w][j].worker==w && info[s][w][j].workers==count);
            assert(!peer_node_pool_lane_attach(&pools[s]->worker[w],info[s][w][j].slot,info[s][w][j].instance));
            if(s==N-1 && w==count-1 && j==N-2)assert(!peer_node_pool_transport_ready(pools[s]));
            assert(!peer_node_pool_lane_ready(&pools[s]->worker[w],info[s][w][j].slot,info[s][w][j].instance));
        }
    }
    for(unsigned s=0;s<N;s++) {
        assert(peer_node_pool_transport_ready(pools[s]));unsigned sessions=0;
        for(unsigned i=0;i<2*POOLS;i++)sessions+=!!pools[s]->controls[i].session;
        assert(sessions==N-1);
        struct peer_assoc_stats stats;peer_associations_stats(pools[s]->registry,&stats);
        assert(stats.pairs==N-1 && stats.lanes==(N-1)*count && stats.sas==2*(N-1));
    }
    for(unsigned w=0;w<count;w++)for(unsigned j=0;j<N-1;j++) {
        struct peer_node_lane_info *src=&info[0][w][j];char value=(char)(w+1),out=0;
        assert(peer_node_pool_lane_write(&pools[0]->worker[w],src->slot,src->instance,&value,1)==1);
        struct nic *remote=((struct nic *)pools[0]->worker[w].lanes[src->slot].connection)->remote;
        assert(remote->owner->worker==w && remote->length==1);
        assert(read_bytes(remote,&out,1)==1 && out==value);
    }
    for(unsigned w=0;w<count;w++) {
        struct peer_node_lane_info *a=&info[0][w][0],*b=&info[0][w][1];
        assert(peer_node_pool_lane_write(&pools[0]->worker[w],a->slot,a->instance,"a",1)==1);
        assert(peer_node_pool_lane_write(&pools[0]->worker[w],a->slot,a->instance,"a",1)==-EAGAIN);
        /* Peer A's full receive ring consumes none of peer B's TX capacity. */
        assert(peer_node_pool_lane_write(&pools[0]->worker[w],b->slot,b->instance,"b",1)==1);
        char out;
        struct nic *remote=((struct nic *)pools[0]->worker[w].lanes[b->slot].connection)->remote;
        assert(read_bytes(remote,&out,1)==1 && out=='b');
        remote=((struct nic *)pools[0]->worker[w].lanes[a->slot].connection)->remote;
        assert(read_bytes(remote,&out,1)==1 && out=='a');
    }
    stalled_worker_does_not_stall_lease_renewal();
    /* Pod count is independent of the transport resource slope. */
    base[8]='2';
    for(unsigned i=0;i<32;i++)n+=(size_t)sprintf(base+n,"pod=00000000-0000-0000-0000-%012u,node-%c,bench,default,10.1.%u.%u,pod-%u\n",i+1,'a'+i%N,i%N,i+1,i);
    memcpy(doc,base,n);bytes=sign_doc(doc,n,signer);
    for(unsigned s=0;s<N;s++)assert(peer_authority_adopt(authorities[s],doc,bytes,keys)==DMESH_TOPOLOGY_ADOPTED);
    pump(100);
    for(unsigned s=0;s<N;s++)for(unsigned w=0;w<count;w++)assert(owners[s][w].prepared==N-1);
    /* Immediate gate closure on every Wi; readers must detach before QP destroy. */
    for(unsigned s=0;s<N;s++)for(unsigned w=0;w<count;w++)assert(peer_node_pool_worker_stop(&pools[s]->worker[w])==EBUSY);
    pump(100);
    for(unsigned s=0;s<N;s++)for(unsigned w=0;w<count;w++)for(unsigned j=0;j<N-1;j++) {
        struct peer_node_lane_info *i=&info[s][w][j];
        assert(peer_node_pool_lane_write(&pools[s]->worker[w],i->slot,i->instance,"x",1)==-ESTALE);
        assert(!owners[s][w].closed);
        assert(!peer_node_pool_lane_detach(&pools[s]->worker[w],i->slot,i->instance));
    }
    pump(500);
    for(unsigned s=0;s<N;s++) {
        for(unsigned w=0;w<count;w++) {assert(owners[s][w].closed==N-1);assert(!peer_node_pool_worker_stop(&pools[s]->worker[w]));}
        assert(!peer_node_pool_free(&pools[s]));assert(!peer_authority_free(authorities[s]));
    }
    EVP_PKEY_free(signer);unlink(path);rmdir(keys);
    printf("node pool: nodes=%u workers=%u, Wi-to-Wi affinity, peer isolation, all-worker barriers, Pod-independent resources PASS\n",N,count);
}
