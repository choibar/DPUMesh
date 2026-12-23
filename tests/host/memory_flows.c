/*
 * The flows of flow.h in memory, for tests of the core: a client flow's first
 * send opens a server flow on the channel that serves its destination, and what
 * one flow sends the other receives. Tests hold back acknowledgements, break
 * flows and sessions and raise the DPU's requests. Included by the tests.
 */
#include <arpa/inet.h>
#include <assert.h>
#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include "src/core/flow.h"
#include "src/core/send_stream.h"
#include "src/core/service_resolve.h"
#include "session_protocol.h"

#define TEST_SERVICE "10.99.1.1:80"

struct queued_event {
    struct dmesh_flow_event event;
    struct queued_event *next;
};

struct memory_flow {
    enum { MEMORY_FREE, MEMORY_RESERVED, MEMORY_OPEN, MEMORY_CLOSING } state;
    bool is_server;
    uint16_t port;
    int service_id;
    struct memory_flow *peer;
    struct dmesh_flows *owner;
    struct queued_event *first;
    struct queued_event *held; /* SENT events the test holds back */
    struct dmesh_flow_request requests[4];
    unsigned request_count;
    int fd;
    bool is_armed;
    bool is_leased[DMESH_WINDOW_BATCHES]; /* a batch is held by the application */
};

struct dmesh_flows {
    int service_id;
    uint8_t *send_memory;
    uint8_t *receive_memory;
    int session_fd;
    uint32_t news;
    uint16_t next_client_port;
    uint16_t next_server_port;
    struct memory_flow flows[DMESH_MAX_FLOWS];
};

/* What a test sets, for every channel. */
static bool test_holds_sent;  /* sends stay in flight */
static bool test_fails_close; /* dmesh_flows_close fails with EIO */
static bool test_fails_send;  /* dmesh_flow_send fails with EPIPE */
static int test_session_error;
static void (*test_on_flow_arm)(void); /* runs once, inside the next arm */

/* What it reads; the masks are flows, bit (id - 1) each. */
static unsigned test_progress_count;
static unsigned test_session_arm_count;
static uint32_t test_polled_flows;
static uint32_t test_armed_flows;
static uint32_t test_spare_ready_flow;
static uint32_t test_scale_ack[2]; /* token, applied */

static pthread_mutex_t memory_lock = PTHREAD_MUTEX_INITIALIZER;
static struct dmesh_flows *memory_channels[4];

static struct memory_flow *memory_flow(struct dmesh_flows *flows, uint32_t flow_id)
{
    assert(flow_id >= 1 && flow_id <= DMESH_MAX_FLOWS);
    return &flows->flows[flow_id - 1];
}

static void append(struct queued_event **list, struct dmesh_flow_event event)
{
    struct queued_event *queued = malloc(sizeof(*queued));

    assert(queued != NULL);
    *queued = (struct queued_event){event, NULL};
    while (*list != NULL)
        list = &(*list)->next;
    *list = queued;
}

static void drop_events(struct queued_event **list)
{
    while (*list != NULL) {
        struct queued_event *queued = *list;
        *list = queued->next;
        free(queued);
    }
}

/* The lease of a batch, or NULL for an end of stream's token. */
static bool *lease_of(struct memory_flow *flow, int32_t token)
{
    uint32_t offset = (uint32_t)token % DMESH_WINDOW_BYTES;

    if (offset == 0)
        return NULL;
    assert((offset - DMESH_WINDOW_DATA_OFFSET) % SEND_UNIT_BYTES == 0);
    return &flow->is_leased[(offset - DMESH_WINDOW_DATA_OFFSET) / SEND_UNIT_BYTES];
}

static bool has_leases(const struct memory_flow *flow)
{
    return memchr(flow->is_leased, true, sizeof(flow->is_leased)) != NULL;
}

static void raise_fd(int fd)
{
    uint64_t one = 1;
    assert(write(fd, &one, sizeof(one)) == sizeof(one));
}

static void clear_raised(int fd)
{
    uint64_t count;
    assert(read(fd, &count, sizeof(count)) > 0 || errno == EAGAIN);
}

static void raise_news(struct memory_flow *flow)
{
    flow->owner->news |= UINT32_C(1) << (flow - flow->owner->flows);
    raise_fd(flow->owner->session_fd);
}

/* ---- Controls ---- */

void test_release_sent(void)
{
    pthread_mutex_lock(&memory_lock);
    test_holds_sent = false;
    for (int i = 0; i < 4; ++i)
        for (uint32_t id = 1; memory_channels[i] != NULL && id <= DMESH_MAX_FLOWS; ++id) {
            struct memory_flow *flow = memory_flow(memory_channels[i], id);
            for (struct queued_event *held = flow->held; held != NULL; held = held->next)
                append(&flow->first, held->event);
            drop_events(&flow->held);
        }
    pthread_mutex_unlock(&memory_lock);
}

void test_break_flow(struct dmesh_flows *flows, uint32_t flow_id, int error)
{
    pthread_mutex_lock(&memory_lock);
    append(&memory_flow(flows, flow_id)->first,
           (struct dmesh_flow_event){.type = DMESH_FLOW_FAILED, .error = error});
    raise_news(memory_flow(flows, flow_id));
    pthread_mutex_unlock(&memory_lock);
}

void test_request(struct dmesh_flows *flows, uint32_t flow_id, uint32_t type, uint32_t count,
                  uint32_t token)
{
    struct memory_flow *flow = memory_flow(flows, flow_id);

    pthread_mutex_lock(&memory_lock);
    assert(flow->request_count < 4);
    struct dmesh_flow_request *request = &flow->requests[flow->request_count++];
    *request = (struct dmesh_flow_request){.type = type, .count = count, .token = token};
    assert(dmesh_target_addr(flow->service_id, &request->ip, &request->port) == 0);
    append(&flow->first, (struct dmesh_flow_event){.type = DMESH_FLOW_REQUESTED});
    raise_news(flow);
    pthread_mutex_unlock(&memory_lock);
}

uint32_t test_take(uint32_t *mask)
{
    uint32_t value = *mask;
    *mask = 0;
    return value;
}

/* ---- flow.h ---- */

int dmesh_flows_open(size_t send_bytes, struct dmesh_flows **out)
{
    struct dmesh_flows *flows = calloc(1, sizeof(*flows));
    const char *service = getenv("DPUMESH_SERVICE");
    int index = 0;

    assert(flows != NULL);
    flows->service_id = service != NULL ? dmesh_target_resolve(service) : DMESH_SVC_NONE;
    flows->send_memory = calloc(1, send_bytes);
    flows->receive_memory = calloc(DMESH_MAX_FLOWS, DMESH_WINDOW_BYTES);
    flows->session_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    flows->next_client_port = 1;
    flows->next_server_port = DMESH_UPORT_BASE;
    assert(flows->send_memory != NULL && flows->receive_memory != NULL);
    for (uint32_t id = 1; id <= DMESH_MAX_FLOWS; ++id) {
        memory_flow(flows, id)->owner = flows;
        memory_flow(flows, id)->fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        assert(memory_flow(flows, id)->fd >= 0);
    }
    pthread_mutex_lock(&memory_lock);
    while (memory_channels[index] != NULL)
        assert(++index < 4);
    memory_channels[index] = flows;
    pthread_mutex_unlock(&memory_lock);
    *out = flows;
    return 0;
}

int dmesh_flows_close(struct dmesh_flows *flows)
{
    if (test_fails_close) {
        errno = EIO;
        return -1;
    }
    for (uint32_t id = 1; id <= DMESH_MAX_FLOWS; ++id)
        if (has_leases(memory_flow(flows, id))) {
            errno = EBUSY;
            return -1;
        }
    pthread_mutex_lock(&memory_lock);
    for (int i = 0; i < 4; ++i)
        if (memory_channels[i] == flows)
            memory_channels[i] = NULL;
    pthread_mutex_unlock(&memory_lock);
    for (uint32_t id = 1; id <= DMESH_MAX_FLOWS; ++id) {
        drop_events(&memory_flow(flows, id)->first);
        drop_events(&memory_flow(flows, id)->held);
        close(memory_flow(flows, id)->fd);
    }
    close(flows->session_fd);
    free(flows->send_memory);
    free(flows->receive_memory);
    free(flows);
    return 0;
}

uint8_t *dmesh_flows_send_memory(const struct dmesh_flows *flows)
{
    return flows->send_memory;
}

const uint8_t *dmesh_flows_receive_memory(const struct dmesh_flows *flows)
{
    return flows->receive_memory;
}

int dmesh_flows_service(const struct dmesh_flows *flows)
{
    return flows->service_id;
}

uint32_t dmesh_flows_progress(struct dmesh_flows *flows)
{
    uint32_t active = 0;

    ++test_progress_count;
    pthread_mutex_lock(&memory_lock);
    for (uint32_t id = 1; id <= DMESH_MAX_FLOWS; ++id)
        if (memory_flow(flows, id)->state >= MEMORY_OPEN)
            active |= UINT32_C(1) << (id - 1);
    pthread_mutex_unlock(&memory_lock);
    return active;
}

uint32_t dmesh_flows_take_news(struct dmesh_flows *flows)
{
    pthread_mutex_lock(&memory_lock);
    uint32_t news = test_take(&flows->news);
    pthread_mutex_unlock(&memory_lock);
    return news;
}

int dmesh_flows_error(const struct dmesh_flows *flows)
{
    (void)flows;
    return test_session_error;
}

int dmesh_flows_fd(struct dmesh_flows *flows)
{
    return flows->session_fd;
}

int dmesh_flows_arm(struct dmesh_flows *flows)
{
    ++test_session_arm_count;
    clear_raised(flows->session_fd);
    return 0;
}

static struct memory_flow *take_memory_flow(struct dmesh_flows *flows, bool is_server)
{
    for (uint32_t id = 1; id <= DMESH_MAX_FLOWS; ++id) {
        struct memory_flow *flow = memory_flow(flows, id);
        if (flow->state != MEMORY_FREE || has_leases(flow))
            continue;
        flow->state = MEMORY_RESERVED;
        flow->is_server = is_server;
        flow->port = is_server ? flows->next_server_port++ : flows->next_client_port++;
        flow->peer = NULL;
        flow->is_armed = false;
        return flow;
    }
    errno = ENOSPC;
    return NULL;
}

uint32_t dmesh_flow_reserve(struct dmesh_flows *flows)
{
    pthread_mutex_lock(&memory_lock);
    const struct memory_flow *flow = take_memory_flow(flows, false);
    pthread_mutex_unlock(&memory_lock);
    return flow != NULL ? (uint32_t)(flow - flows->flows) + 1 : 0;
}

int dmesh_flow_connect(struct dmesh_flows *flows, uint32_t flow_id, int service_id)
{
    struct memory_flow *flow = memory_flow(flows, flow_id);

    assert(flow->state == MEMORY_RESERVED);
    if (test_session_error != 0) {
        errno = test_session_error;
        return -1;
    }
    flow->service_id = service_id;
    flow->state = MEMORY_OPEN;
    return 0;
}

uint16_t dmesh_flow_port(const struct dmesh_flows *flows, uint32_t flow_id)
{
    return flows->flows[flow_id - 1].port;
}

static void deliver(struct memory_flow *to, const uint8_t *data, uint32_t bytes)
{
    struct dmesh_flow_event event = {.type = DMESH_FLOW_RECEIVED, .received.bytes = bytes};
    uint32_t window = (uint32_t)(to - to->owner->flows) * DMESH_WINDOW_BYTES;
    uint32_t batch = 0;

    if (to->state != MEMORY_OPEN)
        return;
    if (bytes > 0) {
        while (to->is_leased[batch])
            assert(++batch < DMESH_WINDOW_BATCHES);
        to->is_leased[batch] = true;
        window += DMESH_WINDOW_DATA_OFFSET + batch * SEND_UNIT_BYTES;
        memcpy(to->owner->receive_memory + window, data, bytes);
    }
    event.received.token = (int32_t)window;
    append(&to->first, event);
    if (to->is_armed) {
        to->is_armed = false;
        raise_fd(to->fd);
    }
}

static struct memory_flow *open_peer(struct memory_flow *client)
{
    for (int i = 0; i < 4; ++i) {
        if (memory_channels[i] == NULL || memory_channels[i]->service_id != client->service_id)
            continue;
        struct memory_flow *server = take_memory_flow(memory_channels[i], true);
        assert(server != NULL);
        server->state = MEMORY_OPEN;
        server->peer = client;
        return server;
    }
    assert(!"nobody serves the destination");
    return NULL;
}

int dmesh_flow_send(struct dmesh_flows *flows, uint32_t flow_id, uint32_t offset,
                    uint32_t bytes, uint64_t end)
{
    struct memory_flow *flow = memory_flow(flows, flow_id);

    if (test_fails_send) {
        errno = EPIPE;
        return -1;
    }
    assert(flow->state == MEMORY_OPEN && bytes > 0 && bytes <= SEND_UNIT_BYTES);
    pthread_mutex_lock(&memory_lock);
    if (flow->peer == NULL)
        flow->peer = open_peer(flow);
    deliver(flow->peer, flows->send_memory + offset, bytes);
    append(test_holds_sent ? &flow->held : &flow->first,
           (struct dmesh_flow_event){.type = DMESH_FLOW_SENT, .sent = {1, end}});
    pthread_mutex_unlock(&memory_lock);
    return 0;
}

int dmesh_flow_shutdown(struct dmesh_flows *flows, uint32_t flow_id)
{
    pthread_mutex_lock(&memory_lock);
    if (memory_flow(flows, flow_id)->peer != NULL)
        deliver(memory_flow(flows, flow_id)->peer, NULL, 0);
    pthread_mutex_unlock(&memory_lock);
    return 0;
}

int dmesh_flow_close(struct dmesh_flows *flows, uint32_t flow_id)
{
    struct memory_flow *flow = memory_flow(flows, flow_id);

    assert(flow->state == MEMORY_OPEN);
    (void)dmesh_flow_shutdown(flows, flow_id);
    pthread_mutex_lock(&memory_lock);
    for (int i = 0; i < 4; ++i)
        for (uint32_t id = 1; memory_channels[i] != NULL && id <= DMESH_MAX_FLOWS; ++id)
            if (memory_flow(memory_channels[i], id)->peer == flow)
                memory_flow(memory_channels[i], id)->peer = NULL;
    /* What the core has not taken is lost, and with it its leases. */
    for (struct queued_event *queued = flow->first; queued != NULL; queued = queued->next)
        if (queued->event.type == DMESH_FLOW_RECEIVED && queued->event.received.bytes > 0)
            *lease_of(flow, queued->event.received.token) = false;
    drop_events(&flow->held);
    drop_events(&flow->first);
    append(&flow->first, (struct dmesh_flow_event){.type = DMESH_FLOW_CLOSED});
    flow->state = MEMORY_CLOSING;
    raise_news(flow);
    pthread_mutex_unlock(&memory_lock);
    return 0;
}

int dmesh_flow_disconnect(struct dmesh_flows *flows, uint32_t flow_id)
{
    struct memory_flow *flow = memory_flow(flows, flow_id);

    assert(flow->state == MEMORY_OPEN && flow->peer == NULL);
    flow->state = MEMORY_RESERVED;
    return 0;
}

void dmesh_flow_free(struct dmesh_flows *flows, uint32_t flow_id)
{
    struct memory_flow *flow = memory_flow(flows, flow_id);

    assert(flow->state == MEMORY_RESERVED);
    flow->request_count = 0;
    flow->state = MEMORY_FREE;
}

int dmesh_flow_poll(struct dmesh_flows *flows, uint32_t flow_id,
                    struct dmesh_flow_event *events, int max_events)
{
    struct memory_flow *flow = memory_flow(flows, flow_id);
    int count = 0;

    pthread_mutex_lock(&memory_lock);
    test_polled_flows |= UINT32_C(1) << (flow_id - 1);
    while (count < max_events && flow->first != NULL) {
        struct queued_event *queued = flow->first;
        flow->first = queued->next;
        events[count++] = queued->event;
        if (queued->event.type == DMESH_FLOW_CLOSED)
            flow->state = MEMORY_RESERVED;
        free(queued);
    }
    pthread_mutex_unlock(&memory_lock);
    return count;
}

void dmesh_flow_release(struct dmesh_flows *flows, int32_t token)
{
    struct memory_flow *flow = memory_flow(flows, (uint32_t)token / DMESH_WINDOW_BYTES + 1);
    bool *lease = lease_of(flow, token);

    pthread_mutex_lock(&memory_lock);
    assert(lease == NULL || *lease);
    if (lease != NULL)
        *lease = false;
    pthread_mutex_unlock(&memory_lock);
}

int dmesh_flow_fd(struct dmesh_flows *flows, uint32_t flow_id)
{
    return memory_flow(flows, flow_id)->fd;
}

bool dmesh_flow_arm(struct dmesh_flows *flows, uint32_t flow_id, bool was_raised)
{
    struct memory_flow *flow = memory_flow(flows, flow_id);

    if (test_on_flow_arm != NULL) {
        void (*on_arm)(void) = test_on_flow_arm;
        test_on_flow_arm = NULL;
        on_arm();
    }
    pthread_mutex_lock(&memory_lock);
    test_armed_flows |= UINT32_C(1) << (flow_id - 1);
    if (was_raised)
        clear_raised(flow->fd);
    flow->is_armed = true;
    bool is_copying = flow->held != NULL;
    pthread_mutex_unlock(&memory_lock);
    return is_copying;
}

bool dmesh_flow_take_request(struct dmesh_flows *flows, uint32_t flow_id,
                             struct dmesh_flow_request *request)
{
    struct memory_flow *flow = memory_flow(flows, flow_id);

    pthread_mutex_lock(&memory_lock);
    bool has_request = flow->request_count > 0;
    if (has_request) {
        *request = flow->requests[0];
        memmove(&flow->requests[0], &flow->requests[1],
                --flow->request_count * sizeof(flow->requests[0]));
    }
    pthread_mutex_unlock(&memory_lock);
    return has_request;
}

int dmesh_flow_spare_ready(struct dmesh_flows *flows, uint32_t flow_id)
{
    (void)flows;
    test_spare_ready_flow = flow_id;
    return 0;
}

int dmesh_flow_scale_ack(struct dmesh_flows *flows, uint32_t flow_id, uint32_t token,
                         uint32_t applied)
{
    (void)flows;
    (void)flow_id;
    test_scale_ack[0] = token;
    test_scale_ack[1] = applied;
    return 0;
}
