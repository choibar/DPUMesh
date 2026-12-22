/* Signs topology documents as the controller does, and keeps the directory of
 * public keys a DPU checks them with. */
#ifndef DMESH_TEST_SIGNED_TOPOLOGY_H
#define DMESH_TEST_SIGNED_TOPOLOGY_H

#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#include <openssl/evp.h>

struct topology_signer {
    EVP_PKEY *key;
    char keys[32]; /* the directory */
    char path[48]; /* of the key named "test" in it */
};

static inline EVP_PKEY *ed25519_key(const uint8_t seed[32], uint8_t public_key[32])
{
    size_t bytes = 32;
    EVP_PKEY *key = EVP_PKEY_new_raw_private_key(EVP_PKEY_ED25519, NULL, seed, bytes);
    assert(key != NULL && EVP_PKEY_get_raw_public_key(key, public_key, &bytes) == 1);
    return key;
}

static inline void topology_signer_open(struct topology_signer *signer)
{
    const uint8_t seed[32] = {9};
    uint8_t public_key[32];

    signer->key = ed25519_key(seed, public_key);
    strcpy(signer->keys, "/tmp/dmesh-test-XXXXXX");
    assert(mkdtemp(signer->keys) != NULL);
    snprintf(signer->path, sizeof(signer->path), "%s/test.key", signer->keys);
    FILE *file = fopen(signer->path, "wb");
    assert(file != NULL && fwrite(public_key, 1, sizeof(public_key), file) == 32);
    assert(fclose(file) == 0 && chmod(signer->path, 0600) == 0);
}

static inline void topology_signer_close(struct topology_signer *signer)
{
    EVP_PKEY_free(signer->key);
    assert(unlink(signer->path) == 0 && rmdir(signer->keys) == 0);
}

/* Appends the signature line to a document of `bytes` bytes. Returns the new
 * length; the document needs 200 more bytes of room. */
static inline size_t topology_sign(const struct topology_signer *signer, char *document,
                                   size_t bytes)
{
    uint8_t signature[64];
    size_t length = sizeof(signature);
    EVP_MD_CTX *digest = EVP_MD_CTX_new();

    assert(EVP_DigestSignInit(digest, NULL, NULL, NULL, signer->key) == 1);
    assert(EVP_DigestSign(digest, signature, &length, (const uint8_t *)document, bytes) == 1);
    EVP_MD_CTX_free(digest);
    bytes += (size_t)sprintf(document + bytes, "signature=test,");
    for (size_t i = 0; i < length; ++i)
        bytes += (size_t)sprintf(document + bytes, "%02x", signature[i]);
    document[bytes++] = '\n';
    return bytes;
}

#endif
