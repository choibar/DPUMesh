/* A flow's life on a worker, without a device: opened, failed and closed as the
 * dispatcher and the program ask. The two directions' copies are played here. */
#include <assert.h>
#include <stdio.h>
#include <sys/eventfd.h>

#include "src/transport/dpu/worker.c"

/* ------------------------------------------------------------------------
 * What the worker uses. Every step of a flow's set-up and end is a letter in
 * `steps`, and the step named by `failing` fails.
 * ------------------------------------------------------------------------ */

static char steps[64], failing;
static doca_error_t failure;
static unsigned imports, events;

static doca_error_t step(char name)
{
    const size_t count = strlen(steps);

    assert(count + 1 < sizeof(steps));
    steps[count] = name;
    steps[count + 1] = '\0';
    return name == failing ? failure : DOCA_SUCCESS;
}

static void expect_steps(const char *expected)
{
    if (strcmp(steps, expected) != 0) {
        fprintf(stderr, "steps %s, expected %s\n", steps, expected);
        abort();
    }
    steps[0] = '\0';
}

doca_error_t dmesh_reverse_open(struct dmesh_conn *conn, const void *export, size_t bytes)
{
    assert(export == conn->request->session_page_export && bytes == 5);
    return step('R');
}
void dmesh_reverse_send_end(struct dmesh_conn *conn)
{
    (void)conn;
}
doca_error_t dmesh_reverse_close(struct dmesh_conn *conn)
{
    (void)conn;
    return step('r');
}
doca_error_t dmesh_forward_conn_init(struct dmesh_conn *conn)
{
    (void)conn;
    return step('I');
}
doca_error_t dmesh_forward_conn_destroy(struct dmesh_conn *conn)
{
    (void)conn;
    return step('i');
}
doca_error_t dmesh_forward_open(struct dmesh_conn *conn)
{
    (void)conn;
    return step('F');
}
doca_error_t dmesh_forward_close(struct dmesh_conn *conn)
{
    (void)conn;
    return step('f');
}
void dmesh_forward_watch(struct dmesh_worker *worker)
{
    (void)worker;
}

int peer_node_worker_stop(struct peer_node_worker *peer)
{
    (void)peer;
    return 0;
}

bool dmesh_dpa_failed(struct doca_dpa *dpa)
{
    (void)dpa;
    return false;
}

/* Imported memory: one address range, whatever the descriptor. */
#define HOST_BASE  0x10000000ull
#define HOST_BYTES 0x01000000ull

doca_error_t doca_mmap_create_from_export(const union doca_data *user_data, const void *export,
                                          size_t bytes, struct doca_dev *device,
                                          struct doca_mmap **mmap)
{
    (void)user_data;
    (void)export;
    (void)bytes;
    (void)device;
    *mmap = (struct doca_mmap *)(uintptr_t)++imports;
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_start(struct doca_mmap *mmap)
{
    (void)mmap;
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_get_memrange(const struct doca_mmap *mmap, void **base, size_t *bytes)
{
    (void)mmap;
    *base = (void *)(uintptr_t)HOST_BASE;
    *bytes = HOST_BYTES;
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_destroy(struct doca_mmap *mmap)
{
    assert(mmap != NULL);
    return step('m');
}

uint8_t doca_pe_progress(struct doca_pe *engine)
{
    assert(engine != NULL);
    if (events == 0)
        return 0;
    events--;
    return 1;
}

/* An engine is its handle's address here, and its events are the handle's. */
static unsigned arms;

doca_error_t doca_pe_get_notification_handle(const struct doca_pe *engine,
                                             doca_notification_handle_t *handle)
{
    *handle = *(const int *)engine;
    return DOCA_SUCCESS;
}
doca_error_t doca_pe_request_notification(struct doca_pe *engine)
{
    dmesh_wake_clear(*(int *)engine);
    arms++;
    return DOCA_SUCCESS;
}

/* ------------------------------------------------------------------------ */

static struct dmesh_mailbox mailbox;

static struct dmesh_worker *new_worker(void)
{
    struct dmesh_worker *worker = calloc(1, sizeof(*worker));

    assert(worker != NULL);
    assert(dmesh_mailbox_init(&mailbox, eventfd(0, EFD_NONBLOCK)) == DOCA_SUCCESS);
    *worker = (struct dmesh_worker){.count = 1, .mailbox = &mailbox, .wait_fd = -1};
    for (uint32_t slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot)
        worker->conns[slot] = (struct dmesh_conn){.worker = worker, .slot = slot};
    steps[0] = failing = '\0';
    return worker;
}

static void delete_worker(struct dmesh_worker *worker)
{
    close(mailbox.worker_fd);
    close(mailbox.dispatcher_fd);
    free(worker);
}

static const struct dmesh_flow_key key = {
    .session_id = 1, .session_epoch = 4, .flow_id = 3, .generation = 7};

static void command(struct dmesh_worker *worker, enum dmesh_mailbox_message_type type,
                    uint32_t slot, struct dmesh_flow_key flow, uint64_t value)
{
    struct dmesh_flow_request *request = NULL;

    if (type == DMESH_COMMAND_OPEN) {
        request = calloc(1, sizeof(*request));
        assert(request != NULL);
        request->session_page_export_bytes = 5;
        request->open = (struct dmesh_open_message){
            .type = DMESH_OPEN_MESSAGE_TYPE,
            .flow = {.mode = DMESH_FLOW_CLIENT, .dst_port = 9000, .src_workload = "client"},
            .ring_address = value,
            .ring_bytes = sizeof(struct dmesh_forward_ring),
            .ring_export_bytes = 1,
            .send_address = HOST_BASE,
            .send_bytes = 4096,
            .send_export_bytes = 1,
            .window_address = HOST_BASE,
            .window_bytes = DMESH_WINDOW_BYTES,
            .window_export_bytes = 1,
        };
    }
    assert(dmesh_mailbox_send_command(
        &mailbox,
        &(struct dmesh_mailbox_message){
            .type = type, .slot = slot, .key = flow, .value = value, .request = request}));
    dmesh_worker_drain(worker, 0);
}

static void expect_reply(enum dmesh_mailbox_message_type type, int32_t status)
{
    struct dmesh_mailbox_message reply;

    assert(dmesh_mailbox_peek(&mailbox.replies, &reply));
    dmesh_mailbox_pop(&mailbox.replies);
    assert(reply.type == type && reply.status == status && reply.slot == 2 &&
           dmesh_flow_same_key(&reply.key, &key));
}

static void expect_no_reply(void)
{
    assert(mailbox.replies.count == 0);
}

static void lifetime_test(void)
{
    struct dmesh_worker *worker = new_worker();
    struct dmesh_conn *conn = &worker->conns[2];

    command(worker, DMESH_COMMAND_OPEN, 2, key, HOST_BASE);
    assert(conn->state == DMESH_CONN_OPENING);
    dmesh_worker_advance(worker);
    assert(conn->state == DMESH_CONN_RUNNING && conn->request == NULL);
    assert(strcmp(dmesh_conn_get_identity(worker, 2)->src_workload, "client") == 0);
    expect_steps("RIF");
    expect_reply(DMESH_REPLY_READY, 0);

    /* Commands for the slot's earlier flow come too late. */
    struct dmesh_flow_key old = key;
    old.generation--;
    command(worker, DMESH_COMMAND_CLOSE, 2, old, 0);
    command(worker, DMESH_COMMAND_MIGRATE, 2, old, 0);
    assert(conn->state == DMESH_CONN_RUNNING);
    assert(dmesh_worker_take_migration(worker) == -1);
    command(worker, DMESH_COMMAND_HOST_ENDED, 2, key, 12);
    assert(conn->forward.host_ended && conn->forward.host_descriptors == 12);
    command(worker, DMESH_COMMAND_MIGRATE, 2, key, 0);
    assert(dmesh_worker_take_migration(worker) == 2);
    assert(dmesh_worker_take_migration(worker) == -1);

    /* Nothing goes while the program may still read the flow's memory. */
    dmesh_conn_readers_detached(worker, 2); /* it still runs: no effect */
    command(worker, DMESH_COMMAND_CLOSE, 2, key, 0);
    dmesh_worker_advance(worker);
    assert(conn->state == DMESH_CONN_CLOSING);
    expect_steps("");
    expect_no_reply();
    dmesh_conn_readers_detached(worker, 2);

    /* Then the copies end, reverse first, and the memory after both. Each step
     * waits for the one before it. */
    failing = 'r';
    failure = DOCA_ERROR_AGAIN;
    dmesh_worker_advance(worker);
    dmesh_worker_advance(worker);
    expect_steps("rr");
    failing = 'f';
    dmesh_worker_advance(worker);
    expect_steps("rf");
    expect_no_reply();
    failing = '\0';
    dmesh_worker_advance(worker);
    expect_steps("rfimmm");
    expect_reply(DMESH_REPLY_RETIRED, 0);
    assert(conn->state == DMESH_CONN_FREE && conn->key.session_id == 0);

    /* The slot's next flow starts afresh. */
    command(worker, DMESH_COMMAND_OPEN, 2, key, HOST_BASE);
    assert(!conn->readers_detached && !conn->forward.host_ended);
    free(conn->request);
    delete_worker(worker);
}

static void close_failure_test(void)
{
    static const struct {
        char step;
        const char *steps;
    } failures[] = {{'r', "r"}, {'f', "rf"}, {'i', "rfi"}, {'m', "rfim"}};
    struct dmesh_worker *worker = new_worker();
    struct dmesh_conn *conn = &worker->conns[2];

    command(worker, DMESH_COMMAND_OPEN, 2, key, HOST_BASE);
    dmesh_worker_advance(worker);
    expect_steps("RIF");
    expect_reply(DMESH_REPLY_READY, 0);

    /* The flow keeps its slot and what is left, and the host may try again. */
    failure = DOCA_ERROR_TIME_OUT;
    for (size_t i = 0; i < sizeof(failures) / sizeof(failures[0]); ++i) {
        failing = failures[i].step;
        command(worker, DMESH_COMMAND_CLOSE, 2, key, 0);
        dmesh_conn_readers_detached(worker, 2);
        dmesh_worker_advance(worker);
        expect_steps(failures[i].steps);
        expect_reply(DMESH_REPLY_CLOSE_FAILED, ETIMEDOUT);
        assert(conn->state == DMESH_CONN_ERROR && conn->ring.mmap != NULL);
    }

    /* A lost session has nobody to tell. */
    command(worker, DMESH_COMMAND_SESSION_LOST, 2, key, 0);
    dmesh_worker_advance(worker);
    expect_steps("rfim");
    expect_no_reply();
    assert(conn->state == DMESH_CONN_ERROR);
    failing = '\0';
    command(worker, DMESH_COMMAND_SESSION_LOST, 2, key, 0);
    dmesh_worker_advance(worker);
    expect_steps("rfimmm");
    expect_reply(DMESH_REPLY_RETIRED, 0);
    delete_worker(worker);
}

static void open_failure_test(void)
{
    static const char *const steps_until[] = {"R", "RI", "RIF"};
    struct dmesh_worker *worker = new_worker();
    struct dmesh_conn *conn = &worker->conns[2];

    /* A ring outside the memory the host exported */
    command(worker, DMESH_COMMAND_OPEN, 2, key, HOST_BASE + HOST_BYTES - 64);
    dmesh_worker_advance(worker);
    expect_steps("");
    expect_reply(DMESH_REPLY_ERROR, EINVAL);
    assert(conn->state == DMESH_CONN_ERROR);
    command(worker, DMESH_COMMAND_CLOSE, 2, key, 0);
    dmesh_conn_readers_detached(worker, 2);
    dmesh_worker_advance(worker);
    expect_steps("rfim");
    expect_reply(DMESH_REPLY_RETIRED, 0);

    failure = DOCA_ERROR_DRIVER;
    for (int i = 0; i < 3; ++i) {
        failing = steps_until[i][i];
        command(worker, DMESH_COMMAND_OPEN, 2, key, HOST_BASE);
        dmesh_worker_advance(worker);
        expect_steps(steps_until[i]);
        expect_reply(DMESH_REPLY_ERROR, EIO);
        command(worker, DMESH_COMMAND_CLOSE, 2, key, 0);
        dmesh_conn_readers_detached(worker, 2);
        dmesh_worker_advance(worker);
        expect_steps("rfimmm");
        expect_reply(DMESH_REPLY_RETIRED, 0);
    }

    /* The DPA stopped the ring of a running flow. */
    failing = '\0';
    command(worker, DMESH_COMMAND_OPEN, 2, key, HOST_BASE);
    dmesh_worker_advance(worker);
    expect_reply(DMESH_REPLY_READY, 0);
    atomic_store(&conn->forward.failed, true);
    dmesh_worker_advance(worker);
    expect_reply(DMESH_REPLY_ERROR, EIO);
    assert(conn->state == DMESH_CONN_ERROR);
    delete_worker(worker);
}

static void queue_test(void)
{
    struct dmesh_worker *worker = new_worker();
    struct dmesh_mailbox_message message = {.type = DMESH_REPLY_LOAD};

    /* A reply waits until the dispatcher made room for it. */
    while (dmesh_mailbox_send_reply(&mailbox, &message))
        ;
    command(worker, DMESH_COMMAND_OPEN, 2, key, HOST_BASE);
    dmesh_worker_advance(worker);
    assert(worker->conns[2].reply_pending);
    assert(dmesh_worker_request_backend(worker, 1, 80) == DOCA_ERROR_AGAIN);
    while (dmesh_mailbox_peek(&mailbox.replies, &message))
        dmesh_mailbox_pop(&mailbox.replies);
    dmesh_worker_advance(worker);
    expect_reply(DMESH_REPLY_READY, 0);
    assert(dmesh_worker_request_backend(worker, 0x0a000001, 80) == DOCA_SUCCESS);
    assert(dmesh_mailbox_peek(&mailbox.replies, &message) &&
           message.type == DMESH_REPLY_BACKEND_REQUEST && message.value == 0x0a00000100000050);

    /* Draining stops at the budget, or when no engine has anything left. */
    worker->engines[0] = (struct doca_pe *)&steps[0];
    worker->engines[1] = (struct doca_pe *)&steps[1];
    worker->engine_count = 2;
    events = 5;
    assert(dmesh_worker_drain(worker, 3) == 3);
    assert(dmesh_worker_drain(worker, 8) == 2);

    /* A stopped worker takes no commands. */
    dmesh_worker_stop(worker);
    assert(!dmesh_mailbox_send_command(&mailbox, &message));
    delete_worker(worker);
}

static bool is_readable(struct dmesh_worker *worker)
{
    struct epoll_event event;

    return epoll_wait(dmesh_worker_fd(worker), &event, 1, 0) == 1;
}

static void arm_test(void)
{
    struct dmesh_worker *worker = new_worker();
    int handles[3];

    worker->wait_fd = epoll_create1(0);
    assert(wait_on(worker, mailbox.worker_fd, NULL) == DOCA_SUCCESS);
    for (int i = 0; i < 3; ++i) {
        handles[i] = eventfd(0, EFD_NONBLOCK);
        assert(dmesh_worker_add_engine(worker, (struct doca_pe *)&handles[i]) == DOCA_SUCCESS);
    }
    assert(arms == 3 && !is_readable(worker));

    /* Only an engine with an event is armed again. */
    dmesh_wake(handles[1]);
    assert(is_readable(worker));
    assert(dmesh_worker_arm(worker) == DOCA_SUCCESS && arms == 4 && !is_readable(worker));
    dmesh_wake(mailbox.worker_fd);
    assert(is_readable(worker));
    assert(dmesh_worker_arm(worker) == DOCA_SUCCESS && arms == 4 && !is_readable(worker));

    /* An engine that left wakes nobody. */
    dmesh_worker_remove_engine(worker, (struct doca_pe *)&handles[0]);
    dmesh_wake(handles[0]);
    assert(worker->engine_count == 2 && !is_readable(worker));
    for (int i = 0; i < 3; ++i)
        close(handles[i]);
    close(worker->wait_fd);
    delete_worker(worker);
}

int main(void)
{
    lifetime_test();
    close_failure_test();
    open_failure_test();
    queue_test();
    arm_test();
    puts("worker_test: PASS");
    return 0;
}
