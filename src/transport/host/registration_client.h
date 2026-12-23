#ifndef DMESH_REGISTRATION_CLIENT_H
#define DMESH_REGISTRATION_CLIENT_H

/* Asks the node agent for the sealed identity a DPU's REG_CHALLENGE demands.
 * The agent is a root process on this node; it authenticates the caller from
 * SO_PEERCRED and its Kubernetes cgroup, and the workload gets no key, only a
 * record bound to the challenge's nonce. */
#include <stdint.h>

#include "session_protocol.h"
#include "local_registration_protocol.h"

enum dmesh_registration_state {
    DMESH_REGISTRATION_IDLE = 0,
    DMESH_REGISTRATION_CONNECTED, /* the request is not sent yet */
    DMESH_REGISTRATION_REQUESTED,
    DMESH_REGISTRATION_DONE, /* `assertion` is the agent's answer */
};

struct dmesh_registration_client {
    int fd;
    enum dmesh_registration_state state;
    uint8_t nonce[DMESH_SESSION_NONCE_SIZE];
    struct dmesh_registration_assertion_msg assertion;
};

/* Connects to $DPUMESH_REGISTRATION_SOCKET. Returns 0 or an errno. */
int dmesh_registration_client_begin(struct dmesh_registration_client *client,
                                    const uint8_t nonce[DMESH_SESSION_NONCE_SIZE]);
/* Never blocks. Returns 1 once the assertion is here, 0 before, or a negative
 * errno. */
int dmesh_registration_client_progress(struct dmesh_registration_client *client);
/* Ends the registration: the agent revokes it when the connection closes. */
void dmesh_registration_client_close(struct dmesh_registration_client *client);

#endif
