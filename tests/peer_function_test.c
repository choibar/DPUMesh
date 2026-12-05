/* Dedicated host functions: function= records, registration by the function a
 * session arrives on, the release latch and the DRA driver's readiness gate. */
#include <assert.h>
#include <errno.h>
#include <openssl/evp.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#include "src/transport/peer/peer_authority.h"

#define A "aaaaaaaa-1234-1234-1234-123456789abc"
#define B "bbbbbbbb-1234-1234-1234-123456789abc"
#define C "cccccccc-1234-1234-1234-123456789abc"

static EVP_PKEY *signer;
static char keys[] = "/tmp/dmesh-function-XXXXXX";

/* records: newline-terminated lines after version= and node=. */
static size_t document(char out[8192], unsigned version, const char *records)
{
    int n = snprintf(out, 8192, "version=%u\nnode=node-a,192.0.2.1:4790,"
        "1111111111111111111111111111111111111111111111111111111111111111\n%s", version, records);
    EVP_MD_CTX *ctx = EVP_MD_CTX_new();
    unsigned char signature[64];
    size_t length = sizeof(signature);
    assert(EVP_DigestSignInit(ctx, NULL, NULL, NULL, signer) == 1);
    assert(EVP_DigestSign(ctx, signature, &length, (unsigned char *)out, n) == 1);
    EVP_MD_CTX_free(ctx);
    n += snprintf(out + n, 8192 - n, "signature=test,");
    for (unsigned i = 0; i < length; ++i)
        n += snprintf(out + n, 8192 - n, "%02x", signature[i]);
    out[n++] = '\n';
    return (size_t)n;
}

static enum dmesh_topology_result parse(const char *records)
{
    char body[4096];
    int n = snprintf(body, sizeof(body), "version=1\n%s", records);
    struct dmesh_topology_tables *tables = NULL;
    enum dmesh_topology_result result = dmesh_topology_parse(body, (size_t)n, NULL, &tables);
    dmesh_topology_tables_free(tables);
    return result;
}

static void parse_cases(void)
{
    assert(parse("function=node-a,305," A ",pod-a,svc-a\n") == DMESH_TOPOLOGY_ADOPTED);
    assert(parse("function=node-a,305," A ",pod-a,-\n") == DMESH_TOPOLOGY_ADOPTED);
    /* One function, one Pod. */
    assert(parse("function=node-a,305," A ",pod-a,-\nfunction=node-a,305," B ",pod-b,-\n") ==
           DMESH_TOPOLOGY_MALFORMED);
    /* The same vhca on two nodes is two functions. */
    assert(parse("function=node-a,305," A ",pod-a,-\nfunction=node-b,305," B ",pod-b,-\n") ==
           DMESH_TOPOLOGY_ADOPTED);
    assert(parse("function=node-a,65536," A ",pod-a,-\n") == DMESH_TOPOLOGY_MALFORMED);
    assert(parse("function=node-a,305,not-a-uid,pod-a,-\n") == DMESH_TOPOLOGY_MALFORMED);
    assert(parse("function=node-a,305," A ",pod-a\n") == DMESH_TOPOLOGY_MALFORMED);
    assert(parse("function=node-a,305," A ",pod-a,Bad_Name\n") == DMESH_TOPOLOGY_MALFORMED);

    char body[] = "version=1\nfunction=node-b,7," B ",pod-b,-\nfunction=node-a,305," A ",pod-a,svc-a\n";
    struct dmesh_topology_tables *tables = NULL;
    assert(dmesh_topology_parse(body, strlen(body), NULL, &tables) == DMESH_TOPOLOGY_ADOPTED);
    const struct dmesh_gen_function *fn = dmesh_topology_function(tables, "node-a", 305);
    assert(fn && !strcmp(fn->pod_uid, A) && !strcmp(fn->pod_name, "pod-a") &&
           !strcmp(fn->service_name, "svc-a"));
    fn = dmesh_topology_function(tables, "node-b", 7);
    assert(fn && !strcmp(fn->pod_uid, B) && fn->service_name[0] == '\0');
    assert(!dmesh_topology_function(tables, "node-a", 7));
    dmesh_topology_tables_free(tables);
}

int main(void)
{
    parse_cases();

    assert(mkdtemp(keys));
    unsigned char seed[32], public_key[32];
    memset(seed, 7, sizeof(seed));
    signer = EVP_PKEY_new_raw_private_key(EVP_PKEY_ED25519, NULL, seed, sizeof(seed));
    assert(signer);
    size_t length = sizeof(public_key);
    assert(EVP_PKEY_get_raw_public_key(signer, public_key, &length) == 1);
    char path[256];
    snprintf(path, sizeof(path), "%s/test.key", keys);
    FILE *file = fopen(path, "wb");
    assert(file && fwrite(public_key, 1, sizeof(public_key), file) == sizeof(public_key));
    assert(!fclose(file) && !chmod(path, 0600));

    struct peer_authority *a;
    assert(!peer_authority_new("cluster-a", "node-a", 8, &a));
    char doc[8192];
    unsigned char nonce[32];
    struct peer_local_registration r;
    unsigned cursor;

    /* Pod A holds SF 305 and is placed: its session registers as A. */
    size_t bytes = document(doc, 1,
        "pod=" A ",node-a,bench,sa-a,10.1.0.2\n"
        "function=node-a,305," A ",pod-a,svc-a\n");
    assert(peer_authority_adopt(a, doc, bytes, keys) == DMESH_TOPOLOGY_ADOPTED);
    memset(nonce, 1, sizeof(nonce));
    assert(peer_authority_function_ready(a, 305, A));
    assert(!peer_authority_function_ready(a, 305, B));
    assert(!peer_authority_register_function(a, 1, 1, 305, nonce));
    assert(!peer_authority_register_function(a, 1, 1, 305, nonce));   /* idempotent */
    assert(peer_authority_session(a, 1, 1, &r));
    assert(r.dedicated_function && r.function_vhca == 305 && !strcmp(r.identity.pod_uid, A));
    assert(!strcmp(r.identity.namespace_name, "bench") && !strcmp(r.identity.service_account, "sa-a"));
    assert(!strcmp(r.identity.service_name, "svc-a") && !strcmp(r.identity.pod_ip, "10.1.0.2"));
    assert(!strcmp(r.identity.workload, "{\"ns\":\"bench\",\"pod\":\"pod-a\"}"));
    assert(r.pod_ip == 0x0a010002 && r.peer.slot == 305 && r.peer.generation == 1);
    /* An unbound function waits; a second live session of the Pod is refused. */
    nonce[0] = 2;
    assert(peer_authority_register_function(a, 2, 1, 306, nonce) == EAGAIN);
    assert(peer_authority_register_function(a, 2, 1, 305, nonce) == EBUSY);

    /* Losing the paired host revokes seals, not function bindings. */
    peer_authority_retire_sealed(a);
    assert(!peer_authority_sealed_retiring(a));
    assert(peer_authority_session(a, 1, 1, &r));

    /* Pod A ends: release retires its session and reports done only after. */
    assert(!peer_authority_release_function(a, 305, A));
    assert(!peer_authority_session(a, 1, 1, &r));
    cursor = 0;
    assert(peer_authority_retiring(a, &cursor, &r) && r.session_id == 1);
    assert(!peer_authority_sealed_retiring(a));   /* the DRA driver may still connect */
    assert(!peer_authority_retired_done(a, 1, 1));
    assert(peer_authority_release_function(a, 305, A));

    /* The topology still binds SF 305 to A: the SF's next Pod never gets
     * A's identity, however late the rebinding arrives. */
    nonce[0] = 3;
    assert(peer_authority_register_function(a, 3, 1, 305, nonce) == EAGAIN);
    assert(!peer_authority_function_ready(a, 305, A));

    /* Rebound to B, whose address arrives a generation later. */
    bytes = document(doc, 2,
        "pod=" A ",node-a,bench,sa-a,10.1.0.2\n"
        "function=node-a,305," B ",pod-b,-\n");
    assert(peer_authority_adopt(a, doc, bytes, keys) == DMESH_TOPOLOGY_ADOPTED);
    assert(peer_authority_function_ready(a, 305, B));
    assert(peer_authority_register_function(a, 3, 1, 305, nonce) == EAGAIN);
    bytes = document(doc, 3,
        "pod=" B ",node-a,other,sa-b,10.1.0.3\n"
        "function=node-a,305," B ",pod-b,-\n");
    assert(peer_authority_adopt(a, doc, bytes, keys) == DMESH_TOPOLOGY_ADOPTED);
    assert(!peer_authority_register_function(a, 3, 1, 305, nonce));
    assert(peer_authority_session(a, 3, 1, &r));
    assert(!strcmp(r.identity.pod_uid, B) && r.identity.service_name[0] == '\0' &&
           r.peer.generation == 2);
    /* While B holds it, A cannot be made ready on it again. */
    assert(!peer_authority_function_ready(a, 305, A));

    /* The binding moving to C ends B's session at adoption. */
    bytes = document(doc, 4,
        "pod=" B ",node-a,other,sa-b,10.1.0.3\n"
        "pod=" C ",node-a,other,sa-c,10.1.0.4\n"
        "function=node-a,305," C ",pod-c,-\n");
    assert(peer_authority_adopt(a, doc, bytes, keys) == DMESH_TOPOLOGY_ADOPTED);
    assert(!peer_authority_session(a, 3, 1, &r));
    /* C waits until B's session has retired. */
    assert(!peer_authority_function_ready(a, 305, C));
    nonce[0] = 4;
    assert(peer_authority_register_function(a, 4, 1, 305, nonce) == EAGAIN);
    assert(!peer_authority_retired_done(a, 3, 1));
    assert(peer_authority_function_ready(a, 305, C));
    assert(!peer_authority_register_function(a, 4, 1, 305, nonce));

    /* A function bound to a Pod placed on another node is refused. */
    bytes = document(doc, 5,
        "pod=" C ",node-a,other,sa-c,10.1.0.4\n"
        "pod=" A ",node-b,bench,sa-a,10.1.0.9\n"
        "function=node-a,305," C ",pod-c,-\n"
        "function=node-a,307," A ",pod-a,-\n");
    assert(peer_authority_adopt(a, doc, bytes, keys) == DMESH_TOPOLOGY_ADOPTED);
    nonce[0] = 5;
    assert(peer_authority_register_function(a, 5, 1, 307, nonce) == EACCES);

    peer_authority_retire_all(a);
    assert(!peer_authority_retired_done(a, 4, 1));
    assert(!peer_authority_free(a));
    EVP_PKEY_free(signer);
    assert(!unlink(path) && !rmdir(keys));
    puts("peer function: records, registration by function, release latch, readiness, rebinding: PASS");
}
