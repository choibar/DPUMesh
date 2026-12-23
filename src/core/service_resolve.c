#include "service_resolve.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <netdb.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>

#define TARGET_BYTES   (DMESH_TARGET_HOST_MAX + sizeof(":65535"))
#define LIST_DELIMITER ", \t\n"

struct answer {
    char target[TARGET_BYTES];
    int error; /* 0, or ENOENT for a name without an address */
    uint32_t ip;
    uint16_t port;
    uint64_t expires_ns; /* 0 = no answer */
};

struct address {
    uint32_t ip;
    uint16_t port;
};

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER; /* of everything below */
static struct answer answers[DMESH_RESOLVE_ENTRIES];
static unsigned next_answer; /* the entry to replace next */
static struct address addresses[DMESH_RESOLVE_IDS];
static int address_count;
static char listed_targets[DMESH_TARGETS_MAX][TARGET_BYTES];
static uint16_t listed_ports[DMESH_TARGETS_MAX];
static int listed_count = -1; /* -1 until $DPUMESH_TARGETS is read */
static bool is_list_malformed;

static int fail(int error)
{
    errno = error;
    return -1;
}

static uint64_t monotonic_ns(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return (uint64_t)now.tv_sec * 1000000000ull + (uint64_t)now.tv_nsec;
}

/* Returns the port, or -1. */
static int parse_port(const char *text)
{
    char *end;
    long port = strtol(text, &end, 10);

    return isdigit((unsigned char)*text) && *end == '\0' && port >= 1 && port <= 65535
               ? (int)port
               : -1;
}

int dmesh_served_port(void)
{
    const char *value = getenv("DPUMESH_PORT");

    return value != NULL ? parse_port(value) : -1;
}

static int parse_target(const char *target, char host[DMESH_TARGET_HOST_MAX + 1],
                        uint16_t *port)
{
    const char *colon = target != NULL ? strrchr(target, ':') : NULL;
    size_t length = colon != NULL ? (size_t)(colon - target) : 0;
    int parsed_port = colon != NULL ? parse_port(colon + 1) : -1;

    if (length == 0 || length > DMESH_TARGET_HOST_MAX || parsed_port < 0)
        return fail(EINVAL);
    for (size_t i = 0; i < length; ++i)
        if (!isalnum((unsigned char)target[i]) && strchr(".-_", target[i]) == NULL)
            return fail(EINVAL);
    memcpy(host, target, length);
    host[length] = '\0';
    *port = (uint16_t)parsed_port;
    return 0;
}

/* Asks DNS. Returns 0 or an errno: ENOENT says that the name has no address,
 * anything else that there is no answer. */
static int ask_dns(const char *host, uint32_t *ip)
{
    struct addrinfo hints = {.ai_family = AF_INET, .ai_socktype = SOCK_STREAM};
    struct addrinfo *results = NULL;

    switch (getaddrinfo(host, NULL, &hints, &results)) {
    case 0:
        *ip = ((const struct sockaddr_in *)results->ai_addr)->sin_addr.s_addr;
        freeaddrinfo(results);
        return 0;
    case EAI_NONAME:
    case EAI_NODATA:
    case EAI_ADDRFAMILY:
        return ENOENT;
    case EAI_MEMORY:
        return ENOMEM;
    default:
        return EAGAIN;
    }
}

/* Under the lock. */
static struct answer *find_answer(const char *target)
{
    for (int i = 0; i < DMESH_RESOLVE_ENTRIES; ++i)
        if (strcmp(answers[i].target, target) == 0)
            return &answers[i];
    return NULL;
}

static void cache_answer(const char *target, int error, uint32_t ip, uint16_t port)
{
    pthread_mutex_lock(&lock);
    struct answer *answer = find_answer(target);
    if (answer == NULL) {
        answer = &answers[next_answer];
        next_answer = (next_answer + 1) % DMESH_RESOLVE_ENTRIES;
    }
    snprintf(answer->target, sizeof(answer->target), "%s", target);
    answer->error = error;
    answer->ip = ip;
    answer->port = port;
    answer->expires_ns = monotonic_ns() + DMESH_RESOLVE_TTL_NS;
    pthread_mutex_unlock(&lock);
}

static int look_up(const char *target, uint32_t *ip, uint16_t *port)
{
    char host[DMESH_TARGET_HOST_MAX + 1];

    if (parse_target(target, host, port) != 0)
        return -1;
    if (inet_pton(AF_INET, host, ip) == 1)
        return 0;

    pthread_mutex_lock(&lock);
    const struct answer *answer = find_answer(target);
    bool is_cached = answer != NULL && answer->expires_ns > monotonic_ns();
    int error = is_cached ? answer->error : 0;
    if (is_cached)
        *ip = answer->ip;
    pthread_mutex_unlock(&lock);
    if (!is_cached) {
        error = ask_dns(host, ip);
        if (error == 0 || error == ENOENT)
            cache_answer(target, error, error == 0 ? *ip : 0, *port);
    }
    return error == 0 ? 0 : fail(error);
}

static int id_of_address(uint32_t ip, uint16_t port)
{
    int id = 0;

    pthread_mutex_lock(&lock);
    while (id < address_count && (addresses[id].ip != ip || addresses[id].port != port))
        ++id;
    if (id == address_count) {
        if (address_count < DMESH_RESOLVE_IDS)
            addresses[address_count++] = (struct address){ip, port};
        else
            id = fail(ENOSPC);
    }
    pthread_mutex_unlock(&lock);
    return id;
}

/* Reads $DPUMESH_TARGETS: targets between commas or white space. Under the lock. */
static void read_list(void)
{
    const char *list = getenv("DPUMESH_TARGETS");
    char host[DMESH_TARGET_HOST_MAX + 1];

    listed_count = 0;
    while (list != NULL && *(list += strspn(list, LIST_DELIMITER)) != '\0') {
        size_t length = strcspn(list, LIST_DELIMITER);
        is_list_malformed = length >= TARGET_BYTES || listed_count == DMESH_TARGETS_MAX;
        if (is_list_malformed)
            return;
        char *target = listed_targets[listed_count];
        memcpy(target, list, length);
        target[length] = '\0';
        is_list_malformed = parse_target(target, host, &listed_ports[listed_count]) != 0;
        if (is_list_malformed)
            return;
        ++listed_count;
        list += length;
    }
}

int dmesh_target_resolve(const char *target)
{
    uint32_t ip;
    uint16_t port;

    return look_up(target, &ip, &port) == 0 ? id_of_address(ip, port) : -1;
}

int dmesh_target_member(uint32_t ip, uint16_t port)
{
    bool is_unknown = false;

    pthread_mutex_lock(&lock);
    if (listed_count < 0)
        read_list();
    pthread_mutex_unlock(&lock);
    if (is_list_malformed)
        return fail(EINVAL);
    for (int i = 0; i < listed_count; ++i) {
        uint32_t listed_ip;
        uint16_t listed_port;
        if (listed_ports[i] != port)
            continue;
        if (look_up(listed_targets[i], &listed_ip, &listed_port) != 0)
            is_unknown |= errno != ENOENT;
        else if (listed_ip == ip)
            return id_of_address(ip, port);
    }
    return fail(is_unknown ? EAGAIN : ENOENT);
}

int dmesh_target_addr(int id, uint32_t *ip, uint16_t *port)
{
    pthread_mutex_lock(&lock);
    bool is_known = id >= 0 && id < address_count;
    if (is_known) {
        *ip = addresses[id].ip;
        *port = addresses[id].port;
    }
    pthread_mutex_unlock(&lock);
    return is_known ? 0 : fail(ENOENT);
}

void dmesh_target_invalidate(uint32_t ip, uint16_t port)
{
    pthread_mutex_lock(&lock);
    for (int i = 0; i < DMESH_RESOLVE_ENTRIES; ++i)
        if (answers[i].error == 0 && answers[i].ip == ip && answers[i].port == port)
            answers[i].expires_ns = 0;
    pthread_mutex_unlock(&lock);
}
