/* least-instr placement through the real dispatcher, no DOCA device: a flow
 * placed but not yet measured counts as the mean measured flow, so opens
 * between two statistics samples spread instead of all taking the worker that
 * looked least loaded at the last sample. */
#include <assert.h>
#include "src/transport/dpu/dispatcher.c"
#include "src/transport/peer/peer_load_balance.h"

static struct peer_lb_remote_snapshot remote;
static unsigned selections, publications;
static uint64_t published_period;
static int remote_select(void *ctx,const struct dmesh_flow_spec *f,const struct dmesh_worker_load *w,size_t n,size_t cursor)
{ (void)ctx;selections++;return f->migration ?
    peer_lb_select_migration(w,&remote,n,cursor,f->current_worker) : peer_lb_select(w,&remote,n,cursor); }
static void publish(void *ctx,const struct dmesh_worker_load *w,size_t n,uint64_t period)
{ (void)ctx;(void)w;(void)n;publications++;published_period=period; }
static bool remote_destination(void *ctx,const struct dmesh_flow_spec *f,struct dmesh_worker_load *w,size_t n)
{ (void)ctx;(void)f;(void)w;(void)n;return true; }
static const struct dmesh_dispatch_peer_ops remote_ops={.filter_workers=remote_destination,.load_select=remote_select,.load_publish=publish};

static void *check_control_cpu(void *ctx)
{ assert(sched_getcpu()==*(int *)ctx);return NULL; }
static void affinity_test(void)
{
    cpu_set_t allowed;assert(!sched_getaffinity(0,sizeof(allowed),&allowed));
    int cpu=0;while(cpu<CPU_SETSIZE && !CPU_ISSET(cpu,&allowed))cpu++;
    assert(cpu<CPU_SETSIZE);char value[32];snprintf(value,sizeof(value),"%d",cpu);
    setenv("DPUMESH_PEER_POOL","node-h2",1);setenv("DMESH_CONTROL_CPU",value,1);
    pthread_attr_t attr;assert(!pthread_attr_init(&attr));assert(!control_thread_attr(&attr));
    pthread_t thread;assert(!pthread_create(&thread,&attr,check_control_cpu,&cpu));assert(!pthread_join(thread,NULL));
    setenv("DMESH_CONTROL_CPU","-1",1);assert(control_thread_attr(&attr)==EINVAL);
    unsetenv("DMESH_CONTROL_CPU");unsetenv("DPUMESH_PEER_POOL");pthread_attr_destroy(&attr);
}

doca_error_t dmesh_session_send(struct objects *o, struct dmesh_session *s, uint16_t type,
    uint32_t id, uint32_t generation, const void *payload, size_t length, int32_t status)
{
    (void)o; (void)s; (void)type; (void)id; (void)generation; (void)payload; (void)length; (void)status;
    return DOCA_SUCCESS;
}

int main(void)
{
    affinity_test();
    /* Local-only OPENs use configured placement even when node-H2 P2C is enabled. */
    struct dmesh_dispatcher d = {.p2c = true, .count = 3, .control_count = 3, .policy = dmesh_placement_least_instructions};
    unsetenv("DMESH_MIGRATE_SOURCE_BUSY_MIN_PERMILLE");
    unsetenv("DMESH_MIGRATE_BUSY_DIFF_MIN_PERMILLE");
    migration_cpu_configure(&d);
    assert(d.migrate_source_busy_min_permille == 800 && d.migrate_busy_diff_min_permille == 150);
    setenv("DMESH_MIGRATE_SOURCE_BUSY_MIN_PERMILLE", "900", 1);
    setenv("DMESH_MIGRATE_BUSY_DIFF_MIN_PERMILLE", "200", 1);
    migration_cpu_configure(&d);
    assert(d.migrate_source_busy_min_permille == 900 && d.migrate_busy_diff_min_permille == 200);
    setenv("DMESH_MIGRATE_SOURCE_BUSY_MIN_PERMILLE", "1001", 1);
    setenv("DMESH_MIGRATE_BUSY_DIFF_MIN_PERMILLE", "-1", 1);
    migration_cpu_configure(&d);
    assert(d.migrate_source_busy_min_permille == 800 && d.migrate_busy_diff_min_permille == 150);
    unsetenv("DMESH_MIGRATE_SOURCE_BUSY_MIN_PERMILLE");
    unsetenv("DMESH_MIGRATE_BUSY_DIFF_MIN_PERMILLE");
    d.fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    d.controls = calloc(d.count, sizeof(*d.controls));
    d.workers = calloc(d.count, sizeof(*d.workers));
    d.loads = calloc(d.count, sizeof(*d.loads));
    d.flows = calloc(d.count * DMESH_MAX_CONNECTIONS, sizeof(*d.flows));
    assert(d.controls && d.workers && d.loads && d.flows);
    for (unsigned w = 0; w < d.count; ++w) {
        d.controls[w] = calloc(1, sizeof(struct objects));
        d.controls[w]->dispatcher = &d;
        d.workers[w].dispatcher = &d;
        d.workers[w].fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        d.workers[w].instr_fd = -1;
        atomic_store(&d.workers[w].ready, true);
        pthread_mutex_init(&d.workers[w].requests.lock, NULL);
        pthread_mutex_init(&d.workers[w].replies.lock, NULL);
        d.loads[w].capacity = DMESH_MAX_CONNECTIONS;
    }
    struct dmesh_session *s = &d.controls[0]->sessions[0];
    s->occupied = s->negotiated = true; s->epoch = 2;

    /* The last sample: w0 retires 100M instructions/s, w1 and w2 300M each;
     * a measured flow averages 150M. */
    d.loads[0].flow_instr_ps = 100000000;
    d.loads[1].flow_instr_ps = d.loads[2].flow_instr_ps = 300000000;
    d.flow_instr_mean = 150000000;

    /* Three opens before the next sample, each a different pair so the pair
     * rule leaves every worker eligible. The first two fit on w0 (100M, then
     * 100M + 150M assumed); the third would make w0 400M, so it goes to w1. */
    struct dmesh_export_metadata_msg metadata = {0};
    metadata.flow.mode = DMESH_FLOW_MODE_CLIENT;
    struct dmesh_session_header open = {.type = DMESH_SESSION_OPEN, .generation = 1,
                                        .payload_len = sizeof(metadata)};
    int owners[3];
    for (uint32_t i = 0; i < 3; ++i) {
        open.flow_id = i + 1;
        metadata.flow.dst_port = (uint16_t)(8000 + i);
        dmesh_dispatcher_request(d.controls[0], s, &open, &metadata);
        struct assignment *a = find(&d, s, i + 1);
        assert(a && a->opening);
        owners[i] = (int)a->location.worker;
    }
    assert(owners[0] == 0 && owners[1] == 0 && owners[2] == 1);
    assert(d.loads[0].pending_instr_ps == 2 * d.flow_instr_mean);

    /* Once measured, a flow counts by its measurement only. */
    find(&d, s, 1)->stat_valid = find(&d, s, 2)->stat_valid = true;
    pending_instr(&d);
    assert(d.loads[0].pending_instr_ps == 0 && d.loads[1].pending_instr_ps == d.flow_instr_mean);

    /* Migration takes the policy's choice too, the not-yet-reconnected
     * migration counting on its target: two measured flows (250M each) leave
     * w0 in one pass; with w1 at 300M and w2 at 100M, the first goes to w2,
     * which then stands at 350M, so the second goes to w1. (The old rule sent
     * both to the next worker, w1.) */
    find(&d, s, 3)->stat_valid = true;
    d.loads[0].flow_instr_ps = 500000000;
    d.loads[1].flow_instr_ps = 300000000;
    d.loads[2].flow_instr_ps = 100000000;
    d.migrate_period_ms = 1; d.steer_ms = 5000;
    for (uint32_t i = 0; i < 2; ++i) {
        struct assignment *a = &d.flows[10 + i];
        *a = (struct assignment){.used = true, .ready = true, .control = d.controls[0], .session = s,
            .key = {1, s->epoch, 10 + i, 1}, .location = {.worker = 0, .slot = 10 + i, .ownership_epoch = 1},
            .mode = DMESH_FLOW_MODE_CLIENT, .pair = 0x10 + i, .dst_ip = 0x0109630a + i,
            .stat_valid = true, .rps = 1000, .instr_per_req = 250000};
    }
    bool remote_flow;
    /* Local migration can choose a target before a peer CPU sample exists. */
    assert(migration_target(&d, &d.flows[10], &remote_flow) == 2 && !remote_flow);
    d.p2c = false;
    d.peer_ops = &remote_ops;
    /* Missing CPU telemetry or a source just below 80% must not drain flows. */
    migrate_due(&d);
    assert(!d.migrations && !d.flows[10].draining && !d.flows[11].draining);
    for (unsigned w = 0; w < d.count; ++w) {
        d.loads[w].busy_valid = true;
        d.loads[w].busy_permille = w == 0 ? 799 : 650;
    }
    migrate_due(&d);
    assert(!d.migrations && !d.flows[10].draining);
    d.loads[0].busy_permille = 800;
    /* The CPU gap must reach 150, even when the source reaches 800. */
    d.loads[1].busy_permille = d.loads[2].busy_permille = 651;
    migrate_due(&d);
    assert(!d.migrations && !d.flows[10].draining);
    /* A hotter destination must not pass via unsigned subtraction wraparound. */
    d.loads[1].busy_permille = d.loads[2].busy_permille = 1000;
    assert(migration_target(&d, &d.flows[10], &remote_flow) == -1);
    d.loads[1].busy_permille = d.loads[2].busy_permille = 650;
    d.loads[1].busy_valid = d.loads[2].busy_valid = false;
    assert(migration_target(&d, &d.flows[10], &remote_flow) == -1);
    d.loads[1].busy_valid = d.loads[2].busy_valid = true;
    /* Filter before ranking: the lowest-instruction worker is too busy. */
    d.loads[2].busy_permille = 651;
    assert(migration_target(&d, &d.flows[10], &remote_flow) == 1);
    d.loads[2].busy_permille = 650;
    assert(migration_target(&d, &d.flows[10], &remote_flow) == 2); /* Inclusive 800/650 boundary. */
    /* Both gates follow runtime configuration, with inclusive boundaries. */
    setenv("DMESH_MIGRATE_SOURCE_BUSY_MIN_PERMILLE", "900", 1);
    setenv("DMESH_MIGRATE_BUSY_DIFF_MIN_PERMILLE", "200", 1);
    migration_cpu_configure(&d);
    d.loads[0].busy_permille = 899;
    assert(migration_target(&d, &d.flows[10], &remote_flow) == -1);
    d.loads[0].busy_permille = 900;
    d.loads[1].busy_permille = d.loads[2].busy_permille = 701;
    assert(migration_target(&d, &d.flows[10], &remote_flow) == -1);
    d.loads[1].busy_permille = d.loads[2].busy_permille = 700;
    assert(migration_target(&d, &d.flows[10], &remote_flow) == 2);
    unsetenv("DMESH_MIGRATE_SOURCE_BUSY_MIN_PERMILLE");
    unsetenv("DMESH_MIGRATE_BUSY_DIFF_MIN_PERMILLE");
    migration_cpu_configure(&d);
    d.loads[0].busy_permille = 800;
    d.loads[1].busy_permille = d.loads[2].busy_permille = 650;
    migrate_due(&d);
    int to[2] = {-1, -1};
    for (unsigned j = 0; j < DMESH_MAX_CONNECTIONS; ++j)
        if (d.steers[j].session && d.steers[j].replaced_key.flow_id >= 10)
            to[d.steers[j].replaced_key.flow_id - 10] = (int)d.steers[j].worker;
    assert(to[0] == 2 && to[1] == 1);
    assert(d.flows[10].draining && d.flows[11].draining);

    /* Actual dispatcher OPEN and migration call the same remote selector. */
    d.peer_ops=&remote_ops;d.flowstat_ms=250;
    remote.count=3;
    for(unsigned w=0;w<3;w++) {
        d.loads[w].busy_valid=true;d.loads[w].busy_permille=w==0?800:100;
        remote.remote_worker[w]=(struct peer_lb_remote_worker){
            .remote_worker_instr_ps=w==2?50000000:950000000,.remote_valid=PEER_LB_INSTR};
        d.workers[w].objs=d.controls[w];
    }
    assert(migration_target(&d,&d.flows[10], &remote_flow)==2);assert(selections==1);
    d.loads[0].busy_permille=799;
    assert(migration_target(&d,&d.flows[10], &remote_flow)==-1);assert(selections==1);
    d.loads[0].busy_permille=800;
    open.flow_id=30;metadata.flow.dst_port=9999;
    dmesh_dispatcher_request(d.controls[0],s,&open,&metadata);
    assert(find(&d,s,30)->location.worker==2);assert(selections==2);
    /* Missing remote PMU data delegates to the unchanged local flow policy,
     * even when whole-thread/CPU counters would prefer another worker. */
    struct dmesh_flow_spec spec={0};
    for(unsigned w=0;w<3;w++) remote.remote_worker[w].remote_valid=PEER_LB_BUSY;
    d.loads[2].worker_instr_ps=UINT64_MAX;d.loads[2].busy_permille=1000;
    int local_choice=d.policy.select(&spec,d.loads,d.count,0,d.policy.context);
    assert(select_peer_worker(&d,&spec,0)==local_choice);assert(selections==3);
    d.flowstat_ms=0;
    select_peer_worker(&d,&spec,0);assert(selections==3);
    flowstat_due(&d);assert(!publications);
    d.flowstat_ms=250;flowstat_due(&d);
    assert(publications==1 && published_period==250000000ull);
    flowstat_due(&d);assert(publications==1); /* no independent remote timer */
    d.flowstat_next_ms=0;flowstat_due(&d);assert(publications==2);

    printf("least-instr placement: unmeasured flows assumed at the mean, opens spread, "
           "remote OPEN/migration hooks, shared timer, control CPU isolation: PASS\n");
    return 0;
}
