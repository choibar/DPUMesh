#ifndef DMESH_SERVICE_RESOLVE_H
#define DMESH_SERVICE_RESOLVE_H

/*
 * Service targets: "<host>:<port>", where host is a DNS name ("name" in the
 * calling Pod's namespace, "name.namespace", a full name) or an IPv4 address
 * and port is the Service port. The cluster's DNS answers for every name, and
 * an answer is kept for DMESH_RESOLVE_TTL_NS.
 *
 * Each address a target resolves to gets a small id in this process, the same
 * id for the same address. Ids are never reused.
 *
 * Addresses are in network byte order, ports in host byte order. Functions that
 * return int give -1 with errno on failure.
 */
#include <stdint.h>

#define DMESH_RESOLVE_TTL_NS  5000000000ull
#define DMESH_RESOLVE_IDS     1024
#define DMESH_RESOLVE_ENTRIES 256 /* cached answers */
#define DMESH_TARGET_HOST_MAX 253
#define DMESH_TARGETS_MAX     64 /* in $DPUMESH_TARGETS */

/* The id of the target's address. EINVAL: malformed; ENOENT: no such name or no
 * IPv4 address; EAGAIN: DNS is unavailable; ENOSPC: out of ids; ENOMEM. */
int dmesh_target_resolve(const char *target);
/* The id of ip:port when a target in $DPUMESH_TARGETS has that address now.
 * ENOENT: none has; EAGAIN: DNS has no answer for a target with this port, so
 * nobody knows; EINVAL: the list is malformed. */
int dmesh_target_member(uint32_t ip, uint16_t port);
/* The address of an id. */
int dmesh_target_addr(int id, uint32_t *ip, uint16_t *port);
/* Drops the cached answers with this address, so that the next lookup asks DNS. */
void dmesh_target_invalidate(uint32_t ip, uint16_t port);

/* $DPUMESH_PORT, the port this process serves on; -1 when unset or invalid. */
int dmesh_served_port(void);

#endif
