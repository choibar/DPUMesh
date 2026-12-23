/* Seals an assertion the way dpumeshd does (control/host/dpu_control.py), written out
 * here so that the tests check the format and not one implementation of it. */
#ifndef DMESH_TEST_REGISTRATION_SEAL_H
#define DMESH_TEST_REGISTRATION_SEAL_H

#include <assert.h>
#include <stddef.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include "src/transport/control/local_registration_protocol.h"

static inline void seal_registration(struct dmesh_registration_assertion_msg *assertion,
                                     const uint8_t control_session[16])
{
    static const char label[] = "dpumesh-registration";
    uint8_t key[32];
    unsigned length;
    assert(HMAC(EVP_sha256(), control_session, 16, (const uint8_t *)label, sizeof(label) - 1,
                key, &length) &&
           length == sizeof(key));
    assert(HMAC(EVP_sha256(), key, sizeof(key), (const uint8_t *)assertion,
                offsetof(struct dmesh_registration_assertion_msg, mac), assertion->mac,
                &length) &&
           length == sizeof(assertion->mac));
}

#endif
