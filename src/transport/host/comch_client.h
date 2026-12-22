#ifndef DMESH_COMCH_CLIENT_H
#define DMESH_COMCH_CLIENT_H

/* The host's end of a session's Comch connection: connect, send, and hand
 * received messages to the owner. Not thread-safe; callbacks run inside
 * doca_pe_progress(). */
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include <doca_comch.h>
#include <doca_dev.h>
#include <doca_error.h>
#include <doca_pe.h>

/* Stays at one address from connect to close: the SDK's callbacks hold it. */
struct dmesh_comch_client {
    struct doca_pe *engine;
    struct doca_comch_client *context;
    struct doca_comch_connection *connection;
    bool is_disconnected; /* a send failed or the DPU dropped the connection */
    void (*on_message)(void *owner, const uint8_t *message, size_t bytes);
    void *owner; /* on_message's */
};

/* Connects to the server `server_name`; on_message and owner are already set.
 * A failure leaves nothing open unless the context did not stop. */
doca_error_t dmesh_comch_client_connect(struct dmesh_comch_client *client,
                                        struct doca_dev *device, const char *server_name);
/* The message is copied: the caller's buffer is free on return. */
doca_error_t dmesh_comch_client_send(struct dmesh_comch_client *client, const void *message,
                                     size_t bytes);
/* Idempotent. Keeps what it could not stop. */
doca_error_t dmesh_comch_client_close(struct dmesh_comch_client *client);

#endif
