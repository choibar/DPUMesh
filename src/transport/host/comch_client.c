#include "comch_client.h"

#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "doca_util.h"

DOCA_LOG_REGISTER(COMCH_CLIENT);

#define SEND_TASKS         1024u
#define RECEIVE_QUEUE_SIZE 1024u
#define CONNECT_TIMEOUT_MS 5000u

static void send_completed(struct doca_comch_task_send *task, union doca_data task_data,
                           union doca_data context_data)
{
    (void)context_data;
    doca_task_free(doca_comch_task_send_as_task(task));
    free(task_data.ptr);
}

/* A send fails when the DPU's process is gone. */
static void send_failed(struct doca_comch_task_send *task, union doca_data task_data,
                        union doca_data context_data)
{
    struct dmesh_comch_client *client = context_data.ptr;

    DOCA_LOG_WARN(
        "control message was not delivered: %s",
        doca_error_get_name(doca_task_get_status(doca_comch_task_send_as_task(task))));
    client->is_disconnected = true;
    doca_task_free(doca_comch_task_send_as_task(task));
    free(task_data.ptr);
    (void)doca_ctx_stop(doca_comch_client_as_ctx(client->context));
}

/* The DPU disconnecting this client moves its context out of RUNNING. */
static void state_changed(const union doca_data context_data, struct doca_ctx *context,
                          enum doca_ctx_states previous, enum doca_ctx_states next)
{
    struct dmesh_comch_client *client = context_data.ptr;

    (void)context;
    if (previous == DOCA_CTX_STATE_RUNNING &&
        (next == DOCA_CTX_STATE_STOPPING || next == DOCA_CTX_STATE_IDLE))
        client->is_disconnected = true;
}

static void message_received(struct doca_comch_event_msg_recv *event, uint8_t *message,
                             uint32_t bytes, struct doca_comch_connection *connection)
{
    struct doca_comch_client *context = doca_comch_client_get_client_ctx(connection);
    union doca_data context_data;

    (void)event;
    if (doca_ctx_get_user_data(doca_comch_client_as_ctx(context), &context_data) !=
        DOCA_SUCCESS)
        return;
    struct dmesh_comch_client *client = context_data.ptr;
    client->on_message(client->owner, message, bytes);
}

static doca_error_t configure(struct dmesh_comch_client *client, struct doca_dev *device)
{
    struct doca_ctx *context = doca_comch_client_as_ctx(client->context);
    union doca_data context_data = {.ptr = client};
    uint32_t max_message_bytes;

    DOCA_TRY(doca_pe_connect_ctx(client->engine, context),
             "connect Comch client to its engine");
    DOCA_TRY(doca_ctx_set_state_changed_cb(context, state_changed), "set state callback");
    DOCA_TRY(doca_comch_client_task_send_set_conf(client->context, send_completed, send_failed,
                                                  SEND_TASKS),
             "configure send tasks");
    DOCA_TRY(doca_comch_client_event_msg_recv_register(client->context, message_received),
             "register message callback");
    DOCA_TRY(doca_comch_cap_get_max_msg_size(doca_dev_as_devinfo(device), &max_message_bytes),
             "get max message size");
    DOCA_TRY(doca_comch_client_set_max_msg_size(client->context, max_message_bytes),
             "set max message size");
    DOCA_TRY(doca_comch_client_set_recv_queue_size(client->context, RECEIVE_QUEUE_SIZE),
             "set receive queue size");
    DOCA_TRY(doca_ctx_set_user_data(context, context_data), "set context user data");
    return DOCA_SUCCESS;
}

static doca_error_t wait_until_connected(struct dmesh_comch_client *client)
{
    const struct timespec pause = {.tv_nsec = 10000};
    const uint64_t deadline_ms = dmesh_monotonic_ms() + CONNECT_TIMEOUT_MS;
    struct doca_ctx *context = doca_comch_client_as_ctx(client->context);
    enum doca_ctx_states state = DOCA_CTX_STATE_STARTING;

    while (doca_ctx_get_state(context, &state) != DOCA_SUCCESS ||
           state != DOCA_CTX_STATE_RUNNING) {
        if (client->is_disconnected)
            return DOCA_ERROR_CONNECTION_ABORTED;
        if (dmesh_monotonic_ms() >= deadline_ms)
            return DOCA_ERROR_TIME_OUT;
        (void)doca_pe_progress(client->engine);
        nanosleep(&pause, NULL);
    }
    return DOCA_SUCCESS;
}

doca_error_t dmesh_comch_client_connect(struct dmesh_comch_client *client,
                                        struct doca_dev *device, const char *server_name)
{
    doca_error_t result;

    DOCA_TRY(doca_pe_create(&client->engine), "create Comch engine");
    /* In the default selective mode an armed engine delivers no event until
     * its raised notification is cleared, which would stall a wait for a reply
     * behind an idle wake. */
    DOCA_TRY_GOTO(doca_pe_set_event_mode(client->engine, DOCA_PE_EVENT_MODE_PROGRESS_ALL),
                  "set Comch engine event mode", fail);
    DOCA_TRY_GOTO(doca_comch_client_create(device, server_name, &client->context),
                  "create Comch client", fail);
    DOCA_TRY_GOTO(configure(client, device), "configure Comch client", fail);
    result = doca_ctx_start(doca_comch_client_as_ctx(client->context));
    if (result != DOCA_SUCCESS && result != DOCA_ERROR_IN_PROGRESS)
        DOCA_TRY_GOTO(result, "start Comch client", fail);
    DOCA_TRY_GOTO(wait_until_connected(client), "connect to the DPU", fail);
    DOCA_TRY_GOTO(doca_comch_client_get_connection(client->context, &client->connection),
                  "get Comch connection", fail);
    return DOCA_SUCCESS;

fail:
    (void)dmesh_comch_client_close(client);
    return result;
}

doca_error_t dmesh_comch_client_send(struct dmesh_comch_client *client, const void *message,
                                     size_t bytes)
{
    struct doca_comch_task_send *send;
    /* The SDK reads the message until the task completes. */
    union doca_data copy = {.ptr = malloc(bytes)};

    if (copy.ptr == NULL)
        return DOCA_ERROR_NO_MEMORY;
    memcpy(copy.ptr, message, bytes);
    doca_error_t result = doca_comch_client_task_send_alloc_init(
        client->context, client->connection, copy.ptr, bytes, &send);
    if (result != DOCA_SUCCESS) {
        free(copy.ptr);
        return result;
    }
    struct doca_task *task = doca_comch_task_send_as_task(send);
    doca_task_set_user_data(task, copy);
    result = doca_task_submit(task);
    if (result != DOCA_SUCCESS) {
        doca_task_free(task);
        free(copy.ptr);
    }
    return result;
}

doca_error_t dmesh_comch_client_close(struct dmesh_comch_client *client)
{
    if (client->context != NULL) {
        DOCA_TRY(dmesh_context_stop(doca_comch_client_as_ctx(client->context), client->engine),
                 "stop Comch client");
        DOCA_TRY(doca_comch_client_destroy(client->context), "destroy Comch client");
        client->context = NULL;
    }
    if (client->engine != NULL) {
        DOCA_TRY(doca_pe_destroy(client->engine), "destroy Comch engine");
        client->engine = NULL;
    }
    return DOCA_SUCCESS;
}
