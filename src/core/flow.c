#include "flow.h"

#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include <dpumesh/dmesh.h>

#include "channel.h"
#include "service_resolve.h"

/* A send takes at most two descriptors, and the core keeps so many in flight
 * that every one finds room in the ring. */
#define MAX_SENDS (DMESH_FORWARD_RING_SIZE / 2)

enum flow_state {
    FLOW_FREE = 0,
    FLOW_RESERVED, /* the id is taken, and no flow is open under it */
    FLOW_OPENING,  /* a server flow until the DPU's READY */
    FLOW_OPEN,
    FLOW_CLOSING, /* until the DPU's CLOSED */
    FLOW_HELD     /* closed and given back; the application still holds batches */
};

struct send {
    uint64_t posted; /* the flow's descriptors up to its last one */
    uint64_t end;
};

/* The received batches [released + 1, received] that the application holds. It
 * releases them in any order, but the DPU learns only of the released prefix.
 * Batch s is batches[s % DMESH_WINDOW_BATCHES]. */
struct held_batches {
    uint64_t received;
    uint64_t released;
    uint64_t released_bytes;
    struct {
        uint32_t offset;
        uint32_t bytes;
        bool is_released;
    } batches[DMESH_WINDOW_BATCHES];
};

struct flow {
    pthread_mutex_t lock;
    _Atomic enum flow_state state;
    bool is_server;
    bool is_armed;         /* its fd will report the next batch */
    bool has_ended;        /* the end of stream or a failure was reported */
    bool has_close_failed; /* the DPU may still read the ring: never reused */
    uint16_t port;
    struct dmesh_flow_identity identity;
    struct channel_backend_request request; /* that a server flow answers */
    uint32_t first_send;                    /* in flight: [first_send, end_send) */
    uint32_t end_send;
    struct send sends[MAX_SENDS];
    struct held_batches held;
};

struct dmesh_flows {
    struct channel *channel;
    uint32_t pod_ip;
    char workload[64];
    int service_id; /* that this process provides, or DMESH_SVC_NONE */
    int max_server_flows;
    _Atomic int error;
    _Atomic uint32_t active; /* bit (id - 1): opening, open or closing */
    pthread_mutex_t lock;    /* taking an id and a port; before a flow's lock */
    uint16_t next_client_port;
    uint16_t next_server_port;
    struct flow flows[DMESH_MAX_FLOWS];
};

static struct flow *flow_of(struct dmesh_flows *flows, uint32_t flow_id)
{
    return &flows->flows[flow_id - 1];
}

static uint32_t id_of(const struct dmesh_flows *flows, const struct flow *flow)
{
    return (uint32_t)(flow - flows->flows) + 1;
}

static int fail(int error)
{
    errno = error;
    return -1;
}

static void note_error(struct dmesh_flows *flows, int error)
{
    int none = 0;

    atomic_compare_exchange_strong(&flows->error, &none, error != 0 ? error : EIO);
}

/* ---- Batches the application holds ---- */

static bool holds_batches(const struct held_batches *held)
{
    return held->received != held->released;
}

static bool hold_batch(struct held_batches *held, const struct channel_batch *batch)
{
    if (held->received - held->released == DMESH_WINDOW_BATCHES)
        return false;
    held->received = batch->sequence;
    held->batches[batch->sequence % DMESH_WINDOW_BATCHES].offset = batch->offset;
    held->batches[batch->sequence % DMESH_WINDOW_BATCHES].bytes = batch->bytes;
    held->batches[batch->sequence % DMESH_WINDOW_BATCHES].is_released = false;
    return true;
}

/* Marks the batch at `offset` as released and returns whether the released
 * prefix grew. Batches come back mostly in order, so the search starts at the
 * oldest one. */
static bool release_batch(struct held_batches *held, uint32_t offset)
{
    uint64_t oldest = held->released + 1;

    for (uint64_t sequence = oldest; sequence <= held->received; ++sequence) {
        uint32_t slot = sequence % DMESH_WINDOW_BATCHES;
        if (held->batches[slot].offset == offset && !held->batches[slot].is_released) {
            held->batches[slot].is_released = true;
            break;
        }
    }
    while (holds_batches(held) &&
           held->batches[(held->released + 1) % DMESH_WINDOW_BATCHES].is_released) {
        ++held->released;
        held->released_bytes += held->batches[held->released % DMESH_WINDOW_BATCHES].bytes;
    }
    return held->released >= oldest;
}

/* ---- Flow ids and ports ---- */

static bool is_port_taken(const struct dmesh_flows *flows, uint16_t port)
{
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i)
        if (atomic_load(&flows->flows[i].state) != FLOW_FREE && flows->flows[i].port == port)
            return true;
    return false;
}

/* Ports go round, so that one is not used again soon. */
static uint16_t take_port(struct dmesh_flows *flows, bool is_server)
{
    uint16_t *next = is_server ? &flows->next_server_port : &flows->next_client_port;
    uint16_t first = is_server ? DMESH_UPORT_BASE : 1;
    uint16_t last = is_server ? UINT16_MAX : DMESH_UPORT_BASE - 1;
    uint16_t port;

    do {
        port = *next;
        *next = port == last ? first : port + 1;
    } while (is_port_taken(flows, port));
    return port;
}

/* The channel can hold an id that is free here: one whose open timed out, until
 * the DPU confirms the close. */
static struct flow *take_flow(struct dmesh_flows *flows, bool is_server)
{
    struct flow *taken = NULL;
    int server_flows = 0;

    pthread_mutex_lock(&flows->lock);
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i) {
        struct flow *flow = &flows->flows[i];
        if (atomic_load(&flow->state) != FLOW_FREE)
            server_flows += flow->is_server;
        else if (taken == NULL && channel_flow_is_free(flows->channel, i + 1))
            taken = flow;
    }
    if (is_server && server_flows >= flows->max_server_flows)
        taken = NULL;
    if (taken != NULL) {
        taken->port = take_port(flows, is_server);
        taken->is_server = is_server;
        atomic_store(&taken->state, FLOW_RESERVED);
    }
    pthread_mutex_unlock(&flows->lock);
    if (taken == NULL)
        errno = ENOSPC;
    return taken;
}

uint32_t dmesh_flow_reserve(struct dmesh_flows *flows)
{
    const struct flow *flow = take_flow(flows, false);

    return flow != NULL ? id_of(flows, flow) : 0;
}

void dmesh_flow_free(struct dmesh_flows *flows, uint32_t flow_id)
{
    struct flow *flow = flow_of(flows, flow_id);

    pthread_mutex_lock(&flow->lock);
    atomic_store(&flow->state, holds_batches(&flow->held) ? FLOW_HELD : FLOW_FREE);
    pthread_mutex_unlock(&flow->lock);
}

uint16_t dmesh_flow_port(const struct dmesh_flows *flows, uint32_t flow_id)
{
    return flows->flows[flow_id - 1].port;
}

/* ---- Opening ---- */

static int identify(const struct dmesh_flows *flows, struct flow *flow, int service_id)
{
    flow->identity = (struct dmesh_flow_identity){
        .src_ip = flows->pod_ip,
        .src_port = flow->port,
        .mode = flow->is_server ? DMESH_FLOW_BACKEND : DMESH_FLOW_CLIENT,
    };
    memcpy(flow->identity.src_workload, flows->workload, sizeof(flows->workload));
    return dmesh_target_addr(service_id, &flow->identity.dst_ip, &flow->identity.dst_port);
}

/* The flow is polled from here on. */
static void start_flow(struct dmesh_flows *flows, struct flow *flow, enum flow_state state)
{
    pthread_mutex_lock(&flow->lock);
    flow->is_armed = false;
    flow->has_ended = false;
    flow->first_send = flow->end_send = 0;
    flow->held = (struct held_batches){0};
    atomic_store(&flow->state, state);
    pthread_mutex_unlock(&flow->lock);
    atomic_fetch_or(&flows->active, UINT32_C(1) << (id_of(flows, flow) - 1));
}

/* Ends the polling. The id stays taken. Under the flow's lock. */
static void end_flow(struct dmesh_flows *flows, struct flow *flow)
{
    flow->is_armed = false;
    atomic_store(&flow->state, FLOW_RESERVED);
    atomic_fetch_and(&flows->active, ~(UINT32_C(1) << (id_of(flows, flow) - 1)));
}

int dmesh_flow_connect(struct dmesh_flows *flows, uint32_t flow_id, int service_id)
{
    struct flow *flow = flow_of(flows, flow_id);

    if (identify(flows, flow, service_id) != 0)
        return -1;
    if (channel_flow_open(flows->channel, flow_id, &flow->identity) != 0) {
        /* A client whose connections are idle progresses nothing, so opening
         * one is often the first to meet a dead session. */
        int error = errno;
        if (channel_progress(flows->channel) != 0)
            note_error(flows, errno);
        return fail(error);
    }
    start_flow(flows, flow, FLOW_OPEN);
    return 0;
}

/* Opens the server flow a worker of the proxy asks for. The DPU takes tens of
 * milliseconds to set a flow up, and waiting for that would stall every stream
 * this thread polls: dmesh_flow_poll finishes the open. */
static int open_server_flow(struct dmesh_flows *flows,
                            const struct channel_backend_request *request)
{
    struct flow *flow = take_flow(flows, true);

    if (flow == NULL)
        return -1;
    flow->request = *request;
    if (identify(flows, flow, flows->service_id) != 0 ||
        channel_flow_open_start(flows->channel, id_of(flows, flow), &flow->identity, request) !=
            0) {
        atomic_store(&flow->state, FLOW_FREE);
        return -1;
    }
    start_flow(flows, flow, FLOW_OPENING);
    return 0;
}

static void finish_open(struct dmesh_flows *flows, struct flow *flow)
{
    uint32_t flow_id = id_of(flows, flow);
    int result = channel_flow_open_finish(flows->channel, flow_id);

    if (result == 0) {
        atomic_store(&flow->state, FLOW_OPEN);
    } else if (result < 0) {
        int error = errno;
        fprintf(stderr, "dpumesh: server flow %u (port %u) did not open: %s\n", flow_id,
                flow->port, strerror(error));
        (void)channel_flow_close_start(flows->channel, flow_id); /* finish_close repeats it */
        atomic_store(&flow->state, FLOW_CLOSING);
        channel_reject_backend_request(flows->channel, &flow->request, error);
    }
}

/* ---- Closing ---- */

int dmesh_flow_disconnect(struct dmesh_flows *flows, uint32_t flow_id)
{
    struct flow *flow = flow_of(flows, flow_id);

    pthread_mutex_lock(&flow->lock);
    int result = channel_flow_close(flows->channel, flow_id);
    if (result == 0)
        end_flow(flows, flow);
    pthread_mutex_unlock(&flow->lock);
    return result;
}

/* The ring stays shared with the DPU until finish_close sees CLOSED. The DPU's
 * tear-down takes tens of milliseconds, so nobody waits for it here. */
int dmesh_flow_close(struct dmesh_flows *flows, uint32_t flow_id)
{
    struct flow *flow = flow_of(flows, flow_id);

    pthread_mutex_lock(&flow->lock);
    int result = channel_flow_close_start(flows->channel, flow_id);
    if (result == 0) {
        flow->is_armed = false;
        atomic_store(&flow->state, FLOW_CLOSING);
    }
    pthread_mutex_unlock(&flow->lock);
    return result;
}

/* Returns whether the DPU confirmed the close. */
static bool finish_close(struct dmesh_flows *flows, struct flow *flow)
{
    uint32_t flow_id = id_of(flows, flow);

    if (flow->has_close_failed || channel_flow_close_start(flows->channel, flow_id) != 0)
        return false;
    int result = channel_flow_close_finish(flows->channel, flow_id);
    if (result < 0 && errno != ETIMEDOUT) {
        flow->has_close_failed = true;
        fprintf(stderr, "dpumesh: flow %u (port %u) did not close: %s; it is not used again\n",
                flow_id, flow->port, strerror(errno));
    }
    if (result != 0)
        return false;
    end_flow(flows, flow);
    return true;
}

/* ---- Sending ---- */

/* The DPA copies a multiple of DMESH_FORWARD_ALIGNMENT bytes or fewer bytes than
 * that, at most DMESH_FORWARD_MAX_BYTES. A send is thus one or two copies. */
static uint32_t first_copy_bytes(uint32_t bytes)
{
    if (bytes >= DMESH_FORWARD_MAX_BYTES)
        return DMESH_FORWARD_MAX_BYTES;
    if (bytes <= DMESH_FORWARD_ALIGNMENT)
        return bytes;
    return bytes & ~(DMESH_FORWARD_ALIGNMENT - 1);
}

int dmesh_flow_send(struct dmesh_flows *flows, uint32_t flow_id, uint32_t offset,
                    uint32_t bytes, uint64_t end)
{
    struct flow *flow = flow_of(flows, flow_id);
    uint32_t first = first_copy_bytes(bytes);
    int result = 0;

    pthread_mutex_lock(&flow->lock);
    if (atomic_load_explicit(&flow->state, memory_order_relaxed) == FLOW_OPEN) {
        uint64_t posted = channel_flow_post(flows->channel, flow_id, offset, first);
        if (first < bytes)
            posted = channel_flow_post(flows->channel, flow_id, offset + first, bytes - first);
        flow->sends[flow->end_send++ % MAX_SENDS] = (struct send){posted, end};
    } else {
        result = fail(EPIPE);
    }
    pthread_mutex_unlock(&flow->lock);
    return result;
}

int dmesh_flow_shutdown(struct dmesh_flows *flows, uint32_t flow_id)
{
    struct flow *flow = flow_of(flows, flow_id);

    pthread_mutex_lock(&flow->lock);
    int result = atomic_load(&flow->state) == FLOW_OPEN
                     ? channel_flow_shutdown(flows->channel, flow_id)
                     : fail(EPIPE);
    pthread_mutex_unlock(&flow->lock);
    return result;
}

/* ---- Events ---- */

/* The flow's token space is its window: the end of stream has the window's
 * start, where no batch can be. */
static struct dmesh_flow_event received(uint32_t flow_id, uint32_t window_offset,
                                        uint32_t bytes)
{
    return (struct dmesh_flow_event){
        .type = DMESH_FLOW_RECEIVED,
        .received.token = (int32_t)((flow_id - 1) * DMESH_WINDOW_BYTES + window_offset),
        .received.bytes = bytes,
    };
}

static bool has_copied_send(const struct flow *flow, uint64_t completed)
{
    return flow->first_send != flow->end_send &&
           flow->sends[flow->first_send % MAX_SENDS].posted <= completed;
}

/* Takes all sends the DPU has copied, as one event. */
static struct dmesh_flow_event sent(struct flow *flow, uint64_t completed)
{
    struct dmesh_flow_event event = {.type = DMESH_FLOW_SENT};

    while (has_copied_send(flow, completed)) {
        event.sent.end = flow->sends[flow->first_send++ % MAX_SENDS].end;
        ++event.sent.sends;
    }
    return event;
}

static int poll_open_flow(struct dmesh_flows *flows, struct flow *flow,
                          struct dmesh_flow_event *events, int max_events)
{
    struct channel *channel = flows->channel;
    uint32_t flow_id = id_of(flows, flow);
    int count = 0;

    channel_flow_progress(channel, flow_id);
    if (flow->first_send == flow->end_send && channel_flow_is_idle(channel, flow_id))
        return 0; /* most polls */
    if (channel_flow_take_request_notice(channel, flow_id))
        events[count++].type = DMESH_FLOW_REQUESTED;

    int status = channel_flow_status(channel, flow_id);
    int error = errno;
    /* What a broken flow sent stays in flight until the flow is closed. */
    uint64_t completed = status < 0 ? 0 : channel_flow_completed(channel, flow_id);
    while (count < max_events) {
        struct channel_batch batch;
        int next;

        if (has_copied_send(flow, completed)) {
            events[count++] = sent(flow, completed);
        } else if (status != 0 && !flow->has_ended) {
            flow->has_ended = true;
            events[count++] = status > 0 ? received(flow_id, 0, 0)
                                         : (struct dmesh_flow_event){.type = DMESH_FLOW_FAILED,
                                                                     .error = error};
        } else if ((next = channel_flow_next_batch(channel, flow_id, &batch)) > 0) {
            if (!hold_batch(&flow->held, &batch))
                break;
            events[count++] =
                received(flow_id, DMESH_WINDOW_DATA_OFFSET + batch.offset, batch.bytes);
        } else if (next < 0 && !flow->has_ended) {
            flow->has_ended = true;
            events[count++] = received(flow_id, 0, 0);
        } else {
            break;
        }
    }
    return count;
}

int dmesh_flow_poll(struct dmesh_flows *flows, uint32_t flow_id,
                    struct dmesh_flow_event *events, int max_events)
{
    struct flow *flow = flow_of(flows, flow_id);
    enum flow_state state = atomic_load_explicit(&flow->state, memory_order_acquire);
    int count = 0;

    if (state != FLOW_OPENING && state != FLOW_OPEN && state != FLOW_CLOSING)
        return 0;
    pthread_mutex_lock(&flow->lock);
    /* A flow that just opened is read at once: its first batches may be there,
     * and nothing would report them. */
    if (state == FLOW_OPENING)
        finish_open(flows, flow);
    state = atomic_load_explicit(&flow->state, memory_order_relaxed);
    if (state == FLOW_OPEN)
        count = poll_open_flow(flows, flow, events, max_events);
    else if (state == FLOW_CLOSING && finish_close(flows, flow))
        events[count++].type = DMESH_FLOW_CLOSED;
    pthread_mutex_unlock(&flow->lock);
    return count;
}

void dmesh_flow_release(struct dmesh_flows *flows, int32_t token)
{
    uint32_t flow_id = (uint32_t)token / DMESH_WINDOW_BYTES + 1;
    uint32_t window_offset = (uint32_t)token % DMESH_WINDOW_BYTES;

    if (token < 0 || flow_id > DMESH_MAX_FLOWS || window_offset < DMESH_WINDOW_DATA_OFFSET)
        return;
    struct flow *flow = flow_of(flows, flow_id);
    pthread_mutex_lock(&flow->lock);
    enum flow_state state = atomic_load_explicit(&flow->state, memory_order_relaxed);
    if (release_batch(&flow->held, window_offset - DMESH_WINDOW_DATA_OFFSET) &&
        state == FLOW_OPEN)
        channel_flow_release(flows->channel, flow_id, flow->held.released,
                             flow->held.released_bytes);
    if (state == FLOW_HELD && !holds_batches(&flow->held))
        atomic_store(&flow->state, FLOW_FREE);
    pthread_mutex_unlock(&flow->lock);
}

int dmesh_flow_fd(struct dmesh_flows *flows, uint32_t flow_id)
{
    return channel_flow_fd(flows->channel, flow_id);
}

/* An arm lasts until the next batch raises the fd, which stays readable until
 * the arm after that. So a consumer that slept through no batch arms nothing.
 * The wait outlives the flow: it is armed whatever the flow's state, and what
 * raised it as the flow closed is completed here, since no poll does that. */
bool dmesh_flow_arm(struct dmesh_flows *flows, uint32_t flow_id, bool was_raised)
{
    struct flow *flow = flow_of(flows, flow_id);

    pthread_mutex_lock(&flow->lock);
    bool is_open = atomic_load_explicit(&flow->state, memory_order_relaxed) == FLOW_OPEN;
    if (was_raised) {
        if (!is_open)
            channel_flow_progress(flows->channel, flow_id);
        flow->is_armed = false;
    }
    if (!flow->is_armed)
        flow->is_armed = channel_flow_arm(flows->channel, flow_id) == 0;
    bool is_copying = is_open && flow->first_send != flow->end_send;
    pthread_mutex_unlock(&flow->lock);
    return is_copying;
}

/* ---- Requests of the DPU ---- */

/* Locks an open client flow. */
static struct flow *lock_client_flow(struct dmesh_flows *flows, uint32_t flow_id)
{
    struct flow *flow = flow_of(flows, flow_id);

    pthread_mutex_lock(&flow->lock);
    if (atomic_load(&flow->state) == FLOW_OPEN && !flow->is_server)
        return flow;
    pthread_mutex_unlock(&flow->lock);
    errno = ENOTCONN;
    return NULL;
}

bool dmesh_flow_take_request(struct dmesh_flows *flows, uint32_t flow_id,
                             struct dmesh_flow_request *request)
{
    struct flow *flow = lock_client_flow(flows, flow_id);
    struct channel_flow_request taken;

    if (flow == NULL)
        return false;
    bool has_request = channel_flow_take_request(flows->channel, flow_id, &taken);
    if (has_request)
        *request = (struct dmesh_flow_request){taken.type, taken.count, taken.token,
                                               flow->identity.dst_ip, flow->identity.dst_port};
    pthread_mutex_unlock(&flow->lock);
    return has_request;
}

int dmesh_flow_spare_ready(struct dmesh_flows *flows, uint32_t flow_id)
{
    struct flow *flow = lock_client_flow(flows, flow_id);

    if (flow == NULL)
        return -1;
    int result = channel_flow_spare_ready(flows->channel, flow_id);
    pthread_mutex_unlock(&flow->lock);
    return result;
}

int dmesh_flow_scale_ack(struct dmesh_flows *flows, uint32_t flow_id, uint32_t token,
                         uint32_t applied)
{
    struct flow *flow = lock_client_flow(flows, flow_id);

    if (flow == NULL)
        return -1;
    int result = channel_flow_scale_ack(flows->channel, flow_id, token, applied);
    pthread_mutex_unlock(&flow->lock);
    return result;
}

/* ---- The session ---- */

uint32_t dmesh_flows_progress(struct dmesh_flows *flows)
{
    struct channel_backend_request request;

    if (channel_progress(flows->channel) != 0)
        note_error(flows, errno);
    else if (channel_take_backend_request(flows->channel, &request) &&
             open_server_flow(flows, &request) != 0)
        channel_reject_backend_request(flows->channel, &request, errno);
    return atomic_load(&flows->active);
}

uint32_t dmesh_flows_take_news(struct dmesh_flows *flows)
{
    return channel_take_news(flows->channel);
}

int dmesh_flows_error(const struct dmesh_flows *flows)
{
    return atomic_load(&flows->error);
}

int dmesh_flows_fd(struct dmesh_flows *flows)
{
    return channel_fd(flows->channel);
}

int dmesh_flows_arm(struct dmesh_flows *flows)
{
    return channel_arm(flows->channel);
}

uint8_t *dmesh_flows_send_memory(const struct dmesh_flows *flows)
{
    return channel_send_memory(flows->channel);
}

const uint8_t *dmesh_flows_receive_memory(const struct dmesh_flows *flows)
{
    return channel_windows(flows->channel);
}

int dmesh_flows_service(const struct dmesh_flows *flows)
{
    return flows->service_id;
}

/* ---- What the environment says ---- */

/* An environment variable's value; NULL when it is unset or empty. */
static const char *setting(const char *name)
{
    const char *value = getenv(name);

    return value != NULL && *value != '\0' ? value : NULL;
}

static int max_server_flows(void)
{
    const char *value = setting("DPUMESH_BACKEND_MAX");
    int limit = value != NULL ? atoi(value) : 0;

    return limit >= 1 && limit <= (int)DMESH_MAX_FLOWS ? limit : (int)DMESH_MAX_FLOWS;
}

/* The address this network namespace would send from to the Kubernetes API
 * server, which kubelet names in every container: the Pod's. Connecting a UDP
 * socket only picks the route. */
static bool find_pod_ip(uint32_t *ip)
{
    const char *api_server = setting("KUBERNETES_SERVICE_HOST");
    struct sockaddr_in address = {.sin_family = AF_INET, .sin_port = htons(443)};
    socklen_t length = sizeof(address);

    if (api_server == NULL || inet_pton(AF_INET, api_server, &address.sin_addr) != 1)
        return false;
    int fd = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
    if (fd < 0)
        return false;
    bool is_found = connect(fd, (struct sockaddr *)&address, sizeof(address)) == 0 &&
                    getsockname(fd, (struct sockaddr *)&address, &length) == 0;
    close(fd);
    *ip = address.sin_addr.s_addr;
    return is_found;
}

static int read_pod_ip(uint32_t *ip)
{
    const char *value = setting("DPUMESH_POD_IP");

    if (value != NULL ? inet_pton(AF_INET, value, ip) == 1 : find_pod_ip(ip))
        return 0;
    if (value != NULL)
        fprintf(stderr, "dpumesh: DPUMESH_POD_IP '%s' is not an IPv4 address\n", value);
    else
        fprintf(stderr, "dpumesh: set DPUMESH_POD_IP: there is no route to find it by\n");
    return fail(EINVAL);
}

/* The service this process provides: $DPUMESH_SERVICE, or with $DPUMESH_PORT
 * alone "<pod ip>:<port>", which is how Kubernetes lists the Pod as an endpoint
 * of a Service with that target port. Its address is resolved once. */
static int resolve_service(struct dmesh_flows *flows)
{
    const char *service = setting("DPUMESH_SERVICE");
    int port = dmesh_served_port();
    char endpoint[INET_ADDRSTRLEN + sizeof(":65535")];

    flows->service_id = DMESH_SVC_NONE;
    if (service == NULL && port < 0)
        return 0;
    if (service == NULL) {
        inet_ntop(AF_INET, &flows->pod_ip, endpoint, sizeof(endpoint));
        sprintf(endpoint + strlen(endpoint), ":%u", (unsigned)port);
        service = endpoint;
    }
    flows->service_id = dmesh_target_resolve(service);
    if (flows->service_id >= 0)
        return 0;
    int error = errno;
    fprintf(stderr, "dpumesh: the service '%s' did not resolve: %s\n", service,
            strerror(error));
    return fail(error);
}

static int open_channel(struct dmesh_flows *flows, size_t send_bytes)
{
    const char *server = setting("DPUMESH_SERVER");
    const char *workload = setting("DPUMESH_WORKLOAD");
    struct channel_config config = {
        .ibdev_name = setting("DPUMESH_DEV"),
        .pci_address = setting("DPUMESH_PCI_ADDR"),
        .server_name = server != NULL ? server : "DPUMesh0",
        .send_bytes = send_bytes,
    };
    uint32_t ip;
    uint16_t port;

    if (config.ibdev_name == NULL && config.pci_address == NULL)
        return fail(EINVAL);
    snprintf(flows->workload, sizeof(flows->workload), "%s", workload != NULL ? workload : "");
    flows->max_server_flows = max_server_flows();
    if (read_pod_ip(&flows->pod_ip) != 0 || resolve_service(flows) != 0 ||
        channel_open(&config, &flows->channel) != 0)
        return -1;
    if (flows->service_id == DMESH_SVC_NONE)
        return 0;
    if (dmesh_target_addr(flows->service_id, &ip, &port) != 0)
        return -1;
    return channel_listen(flows->channel, ip, port);
}

int dmesh_flows_open(size_t send_bytes, struct dmesh_flows **out)
{
    struct dmesh_flows *flows = calloc(1, sizeof(*flows));

    if (flows == NULL)
        return -1;
    pthread_mutex_init(&flows->lock, NULL);
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i)
        pthread_mutex_init(&flows->flows[i].lock, NULL);
    flows->next_client_port = 1;
    flows->next_server_port = DMESH_UPORT_BASE;
    if (open_channel(flows, send_bytes) != 0) {
        int error = errno != 0 ? errno : EIO;
        (void)dmesh_flows_close(flows);
        return fail(error);
    }
    *out = flows;
    return 0;
}

int dmesh_flows_close(struct dmesh_flows *flows)
{
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i)
        if (holds_batches(&flows->flows[i].held))
            return fail(EBUSY);
    if (flows->channel != NULL && channel_close(flows->channel) != 0)
        return -1;
    free(flows);
    return 0;
}
