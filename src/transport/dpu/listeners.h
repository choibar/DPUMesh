#ifndef DMESH_LISTENERS_H
#define DMESH_LISTENERS_H

/*
 * The addresses that host processes listen on, for every thread of the program:
 * the dispatcher adds and retires them, the proxy and the peer runtime look them
 * up when they route.
 *
 * A retired address stays known for DMESH_LISTENER_GRACE_MS (30,000): a
 * connection to a server that is restarting is refused, not dialled over TCP.
 * Then it is forgotten, since the address may belong to another Pod by now.
 */
#include <stdbool.h>
#include <stdint.h>

bool dmesh_listener_add(uint32_t ip, uint16_t port); /* false: out of memory */
void dmesh_listener_retire(uint32_t ip, uint16_t port);
/* 1 while a process listens there; what peer_node_new asks. (worker_api.h has
 * dmesh_listener_known, which includes the grace period.) */
int dmesh_listener_live(uint32_t ip, uint16_t port);

#endif
