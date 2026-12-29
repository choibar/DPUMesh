/* Longest path prefix over a table of 64 routes, for the request paths of 64 gRPC methods.
 * prefix-match <millions of lookups> prints the lookups per second of this core. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

enum { ROUTES = 64 };
struct route { char prefix[64]; size_t length; };

static int longest(const struct route *routes, const char *path, size_t length)
{
    int best = -1;
    size_t best_length = 0;
    for (int i = 0; i < ROUTES; i++)
        if (routes[i].length > best_length && routes[i].length <= length &&
            memcmp(routes[i].prefix, path, routes[i].length) == 0) {
            best = i;
            best_length = routes[i].length;
        }
    return best;
}

int main(int argc, char **argv)
{
    static struct route routes[ROUTES];
    static char paths[ROUTES][96];
    long lookups = (argc > 1 ? atol(argv[1]) : 20) * 1000000, found = 0;
    struct timespec from, to;

    for (int i = 0; i < ROUTES; i++) {
        routes[i].length = snprintf(routes[i].prefix, sizeof(routes[i].prefix), "/hotel.Service%02d/%s", i, i % 2 ? "Get" : "");
        snprintf(paths[i], sizeof(paths[i]), "/hotel.Service%02d/GetProfiles", i);
    }
    clock_gettime(CLOCK_MONOTONIC, &from);
    for (long i = 0; i < lookups; i++) {
        const char *path = paths[(i * 7) % ROUTES];
        found += longest(routes, path, strlen(path)) >= 0;
    }
    clock_gettime(CLOCK_MONOTONIC, &to);
    double seconds = (to.tv_sec - from.tv_sec) + (to.tv_nsec - from.tv_nsec) / 1e9;
    printf("prefix-match %.0f ops/s\n", lookups / seconds);
    return found != lookups;
}
