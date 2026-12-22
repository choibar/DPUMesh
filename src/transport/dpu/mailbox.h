#ifndef DMESH_MAILBOX_H
#define DMESH_MAILBOX_H

/*
 * The messages between the dispatcher's thread and one worker's thread. Only
 * control passes here: flows opening and closing, and requests about placement.
 * No descriptor, payload or completion does.
 */
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <sys/types.h>
#include <time.h>

#include "session_protocol.h"
#include "worker_api.h"

/* What a host sent to open a flow. */
struct dmesh_flow_request {
    struct dmesh_open_message open;
    uint32_t session_page_export_bytes;
    uint8_t session_page_export[DMESH_SESSION_EXPORT_MAX];
};

enum dmesh_mailbox_message_type {
    /* Dispatcher -> worker, about one flow */
    DMESH_COMMAND_OPEN,         /* `request` changes hands */
    DMESH_COMMAND_HOST_ENDED,   /* `value`: descriptors in the host's stream */
    DMESH_COMMAND_MIGRATE,      /* the proxy should make the client reconnect */
    DMESH_COMMAND_CLOSE,        /* the host closed it */
    DMESH_COMMAND_SESSION_LOST, /* the host is gone */

    /* Worker -> dispatcher, about one flow */
    DMESH_REPLY_READY,
    DMESH_REPLY_ERROR,        /* `status` */
    DMESH_REPLY_CLOSE_FAILED, /* `status`; the flow keeps its slot */
    DMESH_REPLY_RETIRED,      /* closed, and the slot is free */

    /* Worker -> dispatcher, about the worker */
    DMESH_REPLY_BACKEND_REQUEST, /* `value`: ip << 32 | port */
    DMESH_REPLY_LOAD,            /* `value`: instructions per second */
};

struct dmesh_mailbox_message {
    enum dmesh_mailbox_message_type type;
    int32_t status; /* errno */
    uint32_t slot;
    struct dmesh_flow_key key;
    uint64_t value;
    struct dmesh_flow_request *request;
};

#define DMESH_MAILBOX_QUEUE_SIZE 128u
struct dmesh_mailbox_queue {
    pthread_mutex_t lock;
    _Atomic unsigned count;
    unsigned head;
    bool closed;
    struct dmesh_mailbox_message messages[DMESH_MAILBOX_QUEUE_SIZE];
};

struct dmesh_mailbox {
    struct dmesh_mailbox_queue commands, replies;
    int worker_fd;           /* eventfd: commands wait */
    int dispatcher_fd;       /* eventfd: replies wait, on any worker; the dispatcher's */
    uint64_t load_period_ms; /* the worker reports its load this often; 0 = never */
    _Atomic bool ready;      /* the worker takes flows, and the next two are set */
    pid_t thread_id;
    clockid_t cpu_clock; /* the CPU time of its thread */
};

doca_error_t dmesh_mailbox_init(struct dmesh_mailbox *mailbox, int dispatcher_fd);

/* Appends a message and wakes the receiver; false when the queue is full or
 * closed. */
bool dmesh_mailbox_send_command(struct dmesh_mailbox *mailbox,
                                const struct dmesh_mailbox_message *message);
bool dmesh_mailbox_send_reply(struct dmesh_mailbox *mailbox,
                              const struct dmesh_mailbox_message *message);

/* The oldest message, left in place until dmesh_mailbox_pop. One receiver. */
bool dmesh_mailbox_peek(struct dmesh_mailbox_queue *queue,
                        struct dmesh_mailbox_message *message);
void dmesh_mailbox_pop(struct dmesh_mailbox_queue *queue);

/* The worker takes no more commands. */
void dmesh_mailbox_close_commands(struct dmesh_mailbox *mailbox);

/* eventfds: a wake-up, and taking the pending ones */
void dmesh_wake(int fd);
void dmesh_wake_clear(int fd);

#endif
