#include "mailbox.h"

#include <errno.h>
#include <sys/eventfd.h>
#include <unistd.h>

doca_error_t dmesh_mailbox_init(struct dmesh_mailbox *mailbox, int dispatcher_fd)
{
    mailbox->dispatcher_fd = dispatcher_fd;
    pthread_mutex_init(&mailbox->commands.lock, NULL);
    pthread_mutex_init(&mailbox->replies.lock, NULL);
    mailbox->worker_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    return mailbox->worker_fd >= 0 ? DOCA_SUCCESS : DOCA_ERROR_OPERATING_SYSTEM;
}

static bool push(struct dmesh_mailbox_queue *queue, const struct dmesh_mailbox_message *message)
{
    pthread_mutex_lock(&queue->lock);
    const unsigned count = atomic_load_explicit(&queue->count, memory_order_relaxed);
    const bool fits = !queue->closed && count < DMESH_MAILBOX_QUEUE_SIZE;

    if (fits) {
        queue->messages[(queue->head + count) % DMESH_MAILBOX_QUEUE_SIZE] = *message;
        atomic_store_explicit(&queue->count, count + 1, memory_order_release);
    }
    pthread_mutex_unlock(&queue->lock);
    return fits;
}

bool dmesh_mailbox_send_command(struct dmesh_mailbox *mailbox,
                                const struct dmesh_mailbox_message *message)
{
    if (!push(&mailbox->commands, message))
        return false;
    dmesh_wake(mailbox->worker_fd);
    return true;
}

bool dmesh_mailbox_send_reply(struct dmesh_mailbox *mailbox,
                              const struct dmesh_mailbox_message *message)
{
    if (!push(&mailbox->replies, message))
        return false;
    dmesh_wake(mailbox->dispatcher_fd);
    return true;
}

bool dmesh_mailbox_peek(struct dmesh_mailbox_queue *queue,
                        struct dmesh_mailbox_message *message)
{
    if (atomic_load_explicit(&queue->count, memory_order_acquire) == 0)
        return false;
    pthread_mutex_lock(&queue->lock);
    *message = queue->messages[queue->head];
    pthread_mutex_unlock(&queue->lock);
    return true;
}

void dmesh_mailbox_pop(struct dmesh_mailbox_queue *queue)
{
    pthread_mutex_lock(&queue->lock);
    queue->head = (queue->head + 1) % DMESH_MAILBOX_QUEUE_SIZE;
    atomic_fetch_sub_explicit(&queue->count, 1, memory_order_release);
    pthread_mutex_unlock(&queue->lock);
}

void dmesh_mailbox_close_commands(struct dmesh_mailbox *mailbox)
{
    atomic_store(&mailbox->ready, false);
    pthread_mutex_lock(&mailbox->commands.lock);
    mailbox->commands.closed = true;
    pthread_mutex_unlock(&mailbox->commands.lock);
}

void dmesh_wake(int fd)
{
    const uint64_t one = 1;

    /* EAGAIN: a wake-up is already pending. */
    while (write(fd, &one, sizeof(one)) < 0 && errno == EINTR)
        ;
}

void dmesh_wake_clear(int fd)
{
    uint64_t count;

    while (read(fd, &count, sizeof(count)) > 0)
        ;
}
