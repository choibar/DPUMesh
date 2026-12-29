/* The paired host's connection takes the certificate that is in the file at the
 * time it connects: another program renews it while the DPU runs. */
#include <arpa/inet.h>
#include <assert.h>
#include <errno.h>
#include <openssl/ssl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include "src/transport/control/local_control_session.h"
#include "support/signed_topology.h"

static struct topology_signer signer;
static char directory[] = "/tmp/dpumesh-control-session-XXXXXX";
static unsigned short port;

/* One CA, the host's certificate, and the DPU's with serial numbers 1 and 2. Each
 * file holds key and certificate, as the certificate client writes it. */
static const char CREATE_CERTIFICATES[] =
    "set -e\n"
    "openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -subj /CN=ca"
    " -keyout ca.key -out ca.crt\n"
    "leaf() { openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=leaf"
    " -keyout $1 -out request; echo subjectAltName=$2 >names;"
    " openssl x509 -req -in request -CA ca.crt -CAkey ca.key -set_serial $3 -days 1"
    " -extfile names >>$1; }\n"
    "leaf host.pem URI:spiffe://dpumesh.io/node/node-a 7\n"
    "leaf first.pem DNS:dpu 1\n"
    "leaf second.pem DNS:dpu 2";

static const char *path(char out[128], const char *name)
{
    snprintf(out, 128, "%s/%s", directory, name);
    return out;
}

static void run(const char *script)
{
    char command[2048];
    int length = snprintf(command, sizeof(command), "cd %s && { %s; }", directory, script);
    assert(length > 0 && (size_t)length < sizeof(command));
    assert(system(command) == 0);
}

struct host {
    long serial; /* of the certificate the DPU showed; 0 when refused */
    atomic_bool is_done;
};

static void *connect_as_host(void *argument)
{
    struct host *host = argument;
    char file[128], greeting;
    SSL_CTX *tls = SSL_CTX_new(TLS_client_method());
    assert(SSL_CTX_load_verify_locations(tls, path(file, "ca.crt"), NULL));
    assert(SSL_CTX_use_certificate_chain_file(tls, path(file, "host.pem")));
    assert(SSL_CTX_use_PrivateKey_file(tls, file, SSL_FILETYPE_PEM));
    SSL_CTX_set_verify(tls, SSL_VERIFY_PEER, NULL);

    struct sockaddr_in name = {.sin_family = AF_INET, .sin_port = htons(port),
                               .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    assert(!connect(fd, (struct sockaddr *)&name, sizeof(name)));
    SSL *ssl = SSL_new(tls);
    SSL_set_fd(ssl, fd);
    /* The DPU speaks first, and only to a host it accepted. */
    if (SSL_connect(ssl) == 1 && SSL_read(ssl, &greeting, 1) == 1)
        host->serial =
            ASN1_INTEGER_get(X509_get0_serialNumber(SSL_get0_peer_certificate(ssl)));
    SSL_free(ssl);
    close(fd);
    SSL_CTX_free(tls);
    atomic_store(&host->is_done, true);
    return NULL;
}

static long shown_serial(struct local_control_session *control)
{
    struct host host = {0};
    pthread_t thread;
    assert(!pthread_create(&thread, NULL, connect_as_host, &host));
    while (!atomic_load(&host.is_done)) {
        local_control_session_progress(control);
        usleep(200);
    }
    pthread_join(thread, NULL);
    for (int i = 0; i < 20; i++) /* sees the host leave */
        local_control_session_progress(control);
    return host.serial;
}

int main(void)
{
    char file[128];
    assert(mkdtemp(directory));
    run(CREATE_CERTIFICATES);
    topology_signer_open(&signer);

    char document[8192];
    int length = snprintf(document, sizeof(document),
                          "version=1\nnode=node-a,192.0.2.1:4790,"
                          "1111111111111111111111111111111111111111111111111111111111111111\n");
    size_t signed_length = topology_sign(&signer, document, (size_t)length);
    FILE *topology = fopen(path(file, "topology.v1"), "w");
    assert(topology && fwrite(document, 1, signed_length, topology) == signed_length);
    fclose(topology);

    port = (unsigned short)(20000 + getpid() % 20000);
    char port_text[8];
    snprintf(port_text, sizeof(port_text), "%u", port);
    setenv("DMESH_PEER_REGISTRATION", "1", 1);
    setenv("DPUMESH_CLUSTER_ID", "test", 1);
    setenv("DPUMESH_NODE_NAME", "node-a", 1);
    setenv("DPUMESH_TOPOLOGY_FILE", path(file, "topology.v1"), 1);
    setenv("DPUMESH_CONTROLLER_KEY_DIR", signer.keys, 1);
    setenv("DPUMESH_LOCAL_ADDRESS", "127.0.0.1", 1);
    setenv("DPUMESH_LOCAL_PORT", port_text, 1);
    setenv("DPUMESH_LOCAL_CA", path(file, "ca.crt"), 1);
    setenv("DPUMESH_LOCAL_CERT", path(file, "dpu.pem"), 1);
    setenv("DPUMESH_LOCAL_KEY", path(file, "dpu.pem"), 1);
    setenv("DPUMESH_LOCAL_HOST_URI", "spiffe://dpumesh.io/node/node-a", 1);

    struct local_control_session *control;
    assert(local_control_session_new(8, &control) == EIO); /* no certificate yet */

    run("cp first.pem dpu.pem");
    assert(!local_control_session_new(8, &control));
    assert(shown_serial(control) == 1);
    assert(shown_serial(control) == 1);

    run("mv second.pem dpu.pem");
    assert(shown_serial(control) == 2);

    run("echo broken >dpu.pem");
    assert(shown_serial(control) == 0);
    run("cp first.pem dpu.pem");
    assert(shown_serial(control) == 1);

    assert(!local_control_session_free(control));
    topology_signer_close(&signer);
    run("rm -r \"$PWD\"");
    puts("local control session: certificates OK");
    return 0;
}
