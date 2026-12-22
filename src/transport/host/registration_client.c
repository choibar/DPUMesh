#include "registration_client.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

/* The agent's request record (control/host/dpumeshd.py). */
struct registration_request {
    uint8_t magic[8];
    uint8_t nonce[DMESH_SESSION_NONCE_SIZE];
    char service[64];
};

static int connect_to_agent(int fd, const char *path)
{
    struct sockaddr_un address = {.sun_family = AF_UNIX};
    struct ucred peer;
    socklen_t length = sizeof(peer);

    if (strlen(path) >= sizeof(address.sun_path))
        return ENAMETOOLONG;
    strcpy(address.sun_path, path);
    if (connect(fd, (struct sockaddr *)&address, sizeof(address)) != 0)
        return errno;
    if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &length) != 0 || peer.uid != 0)
        return EACCES;
    return 0;
}

int dmesh_registration_client_begin(struct dmesh_registration_client *client,
                                    const uint8_t nonce[DMESH_SESSION_NONCE_SIZE])
{
    const char *path = getenv("DPUMESH_REGISTRATION_SOCKET");

    if (path == NULL || *path == '\0')
        return EACCES;
    int fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0)
        return errno;
    int error = connect_to_agent(fd, path);
    if (error != 0) {
        close(fd);
        return error;
    }
    client->fd = fd;
    client->state = DMESH_REGISTRATION_CONNECTED;
    memcpy(client->nonce, nonce, sizeof(client->nonce));
    return 0;
}

/* A socket call's result as progress() reports it. */
static int socket_error(void)
{
    return errno == EAGAIN || errno == EINTR ? 0 : -errno;
}

static int send_request(struct dmesh_registration_client *client)
{
    struct registration_request request = {.magic = {'D', 'M', 'N', 'A', 'T', 'I', 'V', '1'}};
    const char *service = getenv("DPUMESH_SERVICE_NAME");

    if (service != NULL && strlen(service) >= sizeof(request.service))
        return -EINVAL;
    if (service != NULL)
        strcpy(request.service, service);
    memcpy(request.nonce, client->nonce, sizeof(request.nonce));

    ssize_t sent = send(client->fd, &request, sizeof(request), MSG_NOSIGNAL);
    if (sent < 0)
        return socket_error();
    if ((size_t)sent != sizeof(request))
        return -EPROTO;
    client->state = DMESH_REGISTRATION_REQUESTED;
    return 0;
}

static int receive_assertion(struct dmesh_registration_client *client)
{
    struct dmesh_registration_assertion_msg *assertion = &client->assertion;
    ssize_t received = recv(client->fd, assertion, sizeof(*assertion), MSG_TRUNC);

    if (received < 0)
        return socket_error();
    if (received != sizeof(*assertion) || assertion->type != DMESH_MSG_REG_ASSERTION ||
        assertion->version != DMESH_LOCAL_VERSION || assertion->reserved[0] != 0 ||
        assertion->reserved[1] != 0 ||
        memcmp(client->nonce, assertion->identity.nonce, sizeof(client->nonce)) != 0)
        return -EACCES;
    client->state = DMESH_REGISTRATION_DONE;
    return 1;
}

int dmesh_registration_client_progress(struct dmesh_registration_client *client)
{
    if (client->state == DMESH_REGISTRATION_CONNECTED) {
        int error = send_request(client);
        if (error != 0 || client->state == DMESH_REGISTRATION_CONNECTED)
            return error;
    }
    if (client->state == DMESH_REGISTRATION_REQUESTED)
        return receive_assertion(client);
    return client->state == DMESH_REGISTRATION_DONE;
}

void dmesh_registration_client_close(struct dmesh_registration_client *client)
{
    if (client->state != DMESH_REGISTRATION_IDLE)
        close(client->fd);
    memset(client, 0, sizeof(*client));
}
