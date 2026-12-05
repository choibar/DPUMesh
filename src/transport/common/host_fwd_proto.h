#ifndef DMESH_HOST_FWD_PROTO_H
#define DMESH_HOST_FWD_PROTO_H

#include <stdint.h>

/* DMESH_HOST_FWD / DPUMESH_HOST_FWD (dpu/host_fwd.h): what READY carries to
 * a host that copies its posts to the DPU itself, and the value the host sets
 * the slot's event to after each copy. */

#define DMESH_HOST_FWD_MAGIC 0x48464457u   /* "HFDW" */

/* Wake value: tag << 48 | posts (16 bits) << 32 | bytes (32 bits). */
#define DMESH_HF_VALUE(tag, posts, bytes) \
    ((uint64_t)(uint16_t)(tag) << 48 | (uint64_t)(uint16_t)(posts) << 32 | (uint32_t)(bytes))

struct dmesh_host_fwd_ready {
    uint32_t magic;
    uint16_t tag;                  /* the slot's open count: the wake value's top 16 bits */
    uint16_t reserved;
    uint64_t staging_addr;         /* the flow's staging, a DPU address in the pool export */
    uint64_t release_addr;         /* the word the reader's release is stored in (aux export) */
    uint32_t staging_len;
    uint32_t pool_desc_len, aux_desc_len, se_desc_len;
    uint8_t descs[];               /* pool export, aux export, the slot's sync event export */
};

#endif
