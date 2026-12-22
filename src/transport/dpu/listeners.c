#include "listeners.h"

#include <pthread.h>
#include <stdlib.h>

#include "doca_util.h"
#include "settings.h"
#include "worker_api.h"

struct listener {
    uint32_t ip;
    uint16_t port;
    uint64_t retired_ms; /* 0 while a process listens */
    struct listener *next;
};

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static struct listener *listeners;

static struct listener *find(uint32_t ip, uint16_t port)
{
    struct listener *listener = listeners;

    while (listener != NULL && (listener->ip != ip || listener->port != port))
        listener = listener->next;
    return listener;
}

bool dmesh_listener_add(uint32_t ip, uint16_t port)
{
    pthread_mutex_lock(&lock);
    struct listener *listener = find(ip, port);

    if (listener == NULL && (listener = malloc(sizeof(*listener))) != NULL) {
        *listener = (struct listener){.ip = ip, .port = port, .next = listeners};
        listeners = listener;
    }
    if (listener != NULL)
        listener->retired_ms = 0;
    pthread_mutex_unlock(&lock);
    return listener != NULL;
}

void dmesh_listener_retire(uint32_t ip, uint16_t port)
{
    pthread_mutex_lock(&lock);
    struct listener *listener = find(ip, port);

    if (listener != NULL && listener->retired_ms == 0)
        listener->retired_ms = dmesh_monotonic_ms();
    pthread_mutex_unlock(&lock);
}

int dmesh_listener_live(uint32_t ip, uint16_t port)
{
    pthread_mutex_lock(&lock);
    const struct listener *listener = find(ip, port);
    const int live = listener != NULL && listener->retired_ms == 0;

    pthread_mutex_unlock(&lock);
    return live;
}

static void forget_expired(void)
{
    static uint64_t grace_ms = UINT64_MAX;
    const uint64_t now = dmesh_monotonic_ms();

    if (grace_ms == UINT64_MAX)
        grace_ms = dmesh_setting("DMESH_LISTENER_GRACE_MS", 30000);
    for (struct listener **link = &listeners; *link != NULL;) {
        struct listener *listener = *link;

        if (listener->retired_ms != 0 && now - listener->retired_ms >= grace_ms) {
            *link = listener->next;
            free(listener);
        } else {
            link = &listener->next;
        }
    }
}

bool dmesh_listener_known(uint32_t ip, uint16_t port)
{
    pthread_mutex_lock(&lock);
    forget_expired();
    const bool known = find(ip, port) != NULL;

    pthread_mutex_unlock(&lock);
    return known;
}
