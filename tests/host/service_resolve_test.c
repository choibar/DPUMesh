/* Targets and their addresses, with a DNS server and a clock of the test. */
#include <arpa/inet.h>
#include <assert.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static int fake_getaddrinfo(const char *host, const char *service, const struct addrinfo *hints,
                            struct addrinfo **results);
static int fake_clock_gettime(clockid_t clock, struct timespec *now);

#define getaddrinfo   fake_getaddrinfo
#define clock_gettime fake_clock_gettime
#include "src/core/service_resolve.c"
#undef getaddrinfo
#undef clock_gettime

/* DNS knows one name and has an address or an error for it. */
static const char *dns_name, *dns_address;
static int dns_error;
static int dns_queries;
static uint64_t now_ns = 1;

static int fake_getaddrinfo(const char *host, const char *service, const struct addrinfo *hints,
                            struct addrinfo **results)
{
    struct {
        struct addrinfo info;
        struct sockaddr_in address;
    } *result;

    assert(service == NULL && hints->ai_family == AF_INET);
    ++dns_queries;
    if (strcmp(host, "localhost") == 0) /* every host has it: the system's resolver */
        return getaddrinfo(host, service, hints, results);
    if (dns_name == NULL || strcmp(host, dns_name) != 0)
        return EAI_NONAME;
    if (dns_error != 0)
        return dns_error;
    result = calloc(1, sizeof(*result)); /* one block, as glibc's freeaddrinfo frees it */
    assert(result != NULL);
    result->address.sin_family = AF_INET;
    result->address.sin_addr.s_addr = inet_addr(dns_address);
    result->info.ai_family = AF_INET;
    result->info.ai_addr = (struct sockaddr *)&result->address;
    result->info.ai_addrlen = sizeof(result->address);
    *results = &result->info;
    return 0;
}

static int fake_clock_gettime(clockid_t clock, struct timespec *now)
{
    assert(clock == CLOCK_MONOTONIC);
    now->tv_sec = (time_t)(now_ns / 1000000000u);
    now->tv_nsec = (long)(now_ns % 1000000000u);
    return 0;
}

static void set_dns(const char *name, const char *address, int error)
{
    dns_name = name;
    dns_address = address;
    dns_error = error;
}

/* As in a new process. */
static void reset(const char *targets)
{
    memset(answers, 0, sizeof(answers));
    next_answer = 0;
    address_count = 0;
    listed_count = -1;
    is_list_malformed = false;
    dns_queries = 0;
    set_dns(NULL, NULL, 0);
    if (targets != NULL)
        assert(setenv("DPUMESH_TARGETS", targets, 1) == 0);
    else
        assert(unsetenv("DPUMESH_TARGETS") == 0);
}

static void expect_error(int result, int error)
{
    assert(result == -1 && errno == error);
}

static void expect_address(int id, const char *expected_ip, uint16_t expected_port)
{
    uint32_t ip;
    uint16_t port;

    assert(dmesh_target_addr(id, &ip, &port) == 0);
    assert(ip == inet_addr(expected_ip) && port == expected_port);
}

static void test_grammar(void)
{
    char long_host[DMESH_TARGET_HOST_MAX + 8];
    const char *malformed[] = {"",           "echo",     "echo:",    ":80",      "echo:0",
                               "echo:65536", "echo:+80", "echo: 80", "echo:80x", "[::1]:80",
                               "::1:80",     "a b:80",   "a,b:80",   long_host};

    memset(long_host, 'a', DMESH_TARGET_HOST_MAX + 1);
    strcpy(long_host + DMESH_TARGET_HOST_MAX + 1, ":80");
    for (size_t i = 0; i < sizeof(malformed) / sizeof(malformed[0]); ++i)
        expect_error(dmesh_target_resolve(malformed[i]), EINVAL);
    expect_error(dmesh_target_resolve(NULL), EINVAL);

    unsetenv("DPUMESH_PORT");
    assert(dmesh_served_port() == -1);
    setenv("DPUMESH_PORT", "8080", 1);
    assert(dmesh_served_port() == 8080);
    setenv("DPUMESH_PORT", "0", 1);
    assert(dmesh_served_port() == -1);
    setenv("DPUMESH_PORT", "80 ", 1);
    assert(dmesh_served_port() == -1);
}

/* An IPv4 address needs no DNS. One address has one id. */
static void test_addresses(void)
{
    uint32_t ip;
    uint16_t port;

    reset(NULL);
    int first = dmesh_target_resolve("10.0.0.1:80");
    assert(first >= 0 && dmesh_target_resolve("10.0.0.1:80") == first);
    int second = dmesh_target_resolve("10.0.0.1:81");
    assert(second >= 0 && second != first && dns_queries == 0);
    expect_address(first, "10.0.0.1", 80);
    expect_error(dmesh_target_addr(-1, &ip, &port), ENOENT);
    expect_error(dmesh_target_addr(second + 1, &ip, &port), ENOENT);
}

/* A name's address is kept for the TTL. A Service that moved gets a new id, and
 * the old id keeps its address. */
static void test_names(void)
{
    reset(NULL);
    set_dns("echo.shop", "10.96.0.15", 0);
    int echo = dmesh_target_resolve("echo.shop:9095");
    assert(echo >= 0 && dns_queries == 1);
    now_ns += DMESH_RESOLVE_TTL_NS - 1;
    assert(dmesh_target_resolve("echo.shop:9095") == echo && dns_queries == 1);
    now_ns += 1;
    set_dns("echo.shop", "10.96.0.16", 0);
    int moved = dmesh_target_resolve("echo.shop:9095");
    assert(moved >= 0 && moved != echo && dns_queries == 2);
    expect_address(echo, "10.96.0.15", 9095);
    expect_address(moved, "10.96.0.16", 9095);

    dmesh_target_invalidate(inet_addr("10.96.0.16"), 9095);
    assert(dmesh_target_resolve("echo.shop:9095") == moved && dns_queries == 3);
}

/* That a name does not exist is an answer and is kept; no answer is not. */
static void test_dns_errors(void)
{
    reset(NULL);
    expect_error(dmesh_target_resolve("gone:80"), ENOENT);
    expect_error(dmesh_target_resolve("gone:80"), ENOENT);
    assert(dns_queries == 1);
    set_dns("flaky", NULL, EAI_AGAIN);
    expect_error(dmesh_target_resolve("flaky:80"), EAGAIN);
    expect_error(dmesh_target_resolve("flaky:80"), EAGAIN);
    assert(dns_queries == 3);
    set_dns("broken", NULL, EAI_FAIL);
    expect_error(dmesh_target_resolve("broken:80"), EAGAIN);
    expect_address(dmesh_target_resolve("localhost:9095"), "127.0.0.1", 9095);
}

/* Only listed targets are meshed. A listed target without an answer on the
 * dialed port makes the result unknown, never "not meshed". */
static void test_membership(void)
{
    reset(" echo.shop:9095,\t10.0.0.9:80 ");
    set_dns("echo.shop", "10.96.0.15", 0);
    int member = dmesh_target_member(inet_addr("10.96.0.15"), 9095);
    assert(member >= 0 && member == dmesh_target_resolve("echo.shop:9095"));
    assert(dmesh_target_member(inet_addr("10.0.0.9"), 80) >= 0);
    expect_error(dmesh_target_member(inet_addr("10.96.0.15"), 9096), ENOENT);
    expect_error(dmesh_target_member(inet_addr("10.1.1.1"), 9095), ENOENT);
    now_ns += DMESH_RESOLVE_TTL_NS;
    set_dns("echo.shop", NULL, EAI_AGAIN);
    expect_error(dmesh_target_member(inet_addr("10.1.1.1"), 9095), EAGAIN);
    assert(dmesh_target_member(inet_addr("10.0.0.9"), 80) >= 0);
    expect_error(dmesh_target_member(inet_addr("10.1.1.1"), 7777), ENOENT);
    set_dns(NULL, NULL, 0);
    expect_error(dmesh_target_member(inet_addr("10.1.1.1"), 9095), ENOENT);

    reset("echo.shop:9095,echo");
    expect_error(dmesh_target_member(inet_addr("10.96.0.15"), 9095), EINVAL);
    reset(NULL);
    expect_error(dmesh_target_member(inet_addr("10.96.0.15"), 9095), ENOENT);
}

/* The number of ids is bounded, and none is reused. */
static void test_id_limit(void)
{
    char target[32];

    reset(NULL);
    for (int i = 0; i < DMESH_RESOLVE_IDS; ++i) {
        snprintf(target, sizeof(target), "10.%d.%d.1:80", i / 256, i % 256);
        assert(dmesh_target_resolve(target) == i);
    }
    expect_error(dmesh_target_resolve("10.200.0.1:80"), ENOSPC);
    assert(dmesh_target_resolve("10.0.0.1:80") == 0);
}

int main(void)
{
    test_grammar();
    test_addresses();
    test_names();
    test_dns_errors();
    test_membership();
    test_id_limit();
    puts("service_resolve_test: PASS");
    return 0;
}
