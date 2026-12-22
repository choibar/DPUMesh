/* SDK callback ownership and send-buffer lifetime, without opening a device. */
#include <assert.h>
#include <stdio.h>
#include "../src/transport/host/comch_client.c"

static struct dmesh_comch_client control;
static int owner, messages, freed, stopped;
static struct {
    const void *bytes;
    size_t len;
    union doca_data user;
} task;
static doca_error_t allocation_result, submit_result;

struct doca_comch_client *doca_comch_client_get_client_ctx(
    const struct doca_comch_connection *connection)
{
    assert(connection == control.connection);
    return control.context;
}
struct doca_ctx *doca_comch_client_as_ctx(struct doca_comch_client *client)
{
    assert(client == control.context);
    return (void *)client;
}
doca_error_t doca_ctx_get_user_data(const struct doca_ctx *ctx, union doca_data *data)
{
    assert(ctx == (void *)control.context);
    data->ptr = &control;
    return DOCA_SUCCESS;
}
doca_error_t doca_ctx_stop(struct doca_ctx *ctx)
{
    assert(ctx == (void *)control.context);
    ++stopped;
    return DOCA_SUCCESS;
}
struct doca_task *doca_comch_task_send_as_task(struct doca_comch_task_send *send)
{
    assert(send == (void *)&task);
    return (void *)send;
}
doca_error_t doca_comch_client_task_send_alloc_init(struct doca_comch_client *client,
                                                    struct doca_comch_connection *connection,
                                                    const void *data, uint32_t len,
                                                    struct doca_comch_task_send **out)
{
    assert(client == control.context && connection == control.connection);
    if (allocation_result != DOCA_SUCCESS)
        return allocation_result;
    task.bytes = data;
    task.len = len;
    *out = (void *)&task;
    return DOCA_SUCCESS;
}
void doca_task_set_user_data(struct doca_task *send, union doca_data data)
{
    assert(send == (void *)&task);
    task.user = data;
}
doca_error_t doca_task_submit(struct doca_task *send)
{
    assert(send == (void *)&task);
    return submit_result;
}
void doca_task_free(struct doca_task *send)
{
    assert(send == (void *)&task);
    ++freed;
}
doca_error_t doca_task_get_status(const struct doca_task *send)
{
    assert(send == (void *)&task);
    return DOCA_ERROR_IO_FAILED;
}

static void message(void *arg, const uint8_t *data, size_t len)
{
    assert(arg == &owner && len == 4 && !memcmp(data, "test", 4));
    ++messages;
}

int main(void)
{
    const union doca_data context_data = {.ptr = &control};
    struct doca_ctx *context = (void *)&control;

    control = (struct dmesh_comch_client){
        .context = (void *)&control,
        .connection = (void *)&owner,
        .owner = &owner,
        .on_message = message,
    };
    message_received(NULL, (uint8_t *)"test", 4, control.connection);
    assert(messages == 1);
    state_changed(context_data, context, DOCA_CTX_STATE_STARTING, DOCA_CTX_STATE_RUNNING);
    assert(!control.is_disconnected);
    state_changed(context_data, context, DOCA_CTX_STATE_RUNNING, DOCA_CTX_STATE_STOPPING);
    assert(control.is_disconnected);

    char bytes[] = "test";
    assert(dmesh_comch_client_send(&control, bytes, 4) == DOCA_SUCCESS);
    bytes[0] = 'X';
    assert(task.bytes != bytes && task.len == 4 && !memcmp(task.bytes, "test", 4));
    send_completed((void *)&task, task.user, context_data);
    assert(freed == 1);
    /* A failed send is how a client learns that the DPU's process is gone. */
    control.is_disconnected = false;
    assert(dmesh_comch_client_send(&control, bytes, 4) == DOCA_SUCCESS);
    send_failed((void *)&task, task.user, context_data);
    assert(freed == 2 && stopped == 1 && control.is_disconnected);
    submit_result = DOCA_ERROR_AGAIN;
    assert(dmesh_comch_client_send(&control, bytes, 4) == DOCA_ERROR_AGAIN && freed == 3);
    allocation_result = DOCA_ERROR_NO_MEMORY;
    assert(dmesh_comch_client_send(&control, bytes, 4) == DOCA_ERROR_NO_MEMORY && freed == 3);
    puts("comch_client_test: PASS");
    return 0;
}
