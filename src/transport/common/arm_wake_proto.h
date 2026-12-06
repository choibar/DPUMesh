#ifndef DMESH_ARM_WAKE_PROTO_H
#define DMESH_ARM_WAKE_PROTO_H

#include <stdint.h>

/* DMESH_ARM_SLEEP (dpu/arm_dma.h): the Arm core that polls a session's tails
 * sleeps when they stay still, and says so in a word of the session's tail
 * table page; a host post that finds the word set wakes it by the flow slot's
 * sync event. READY carries where the word is and the event's export. */

#define DMESH_ARM_WAKE_MAGIC 0x4b415741u   /* "AWAK" */

/* The sleep word of worker w in the tail table page: nonzero while that
 * worker's poller of the session sleeps. Between the tails and the slots'
 * sync event words (dpa_common.h). */
#define DMESH_ARM_SLEEP_OFF(w) (512u + 8u * (uint32_t)(w))
#define DMESH_ARM_SLEEP_WORKERS 64u

/* Wake value: tag << 48 | the flow's wakes (48 bits). */
#define DMESH_ARM_WAKE_VALUE(tag, n) ((uint64_t)(uint16_t)(tag) << 48 | ((uint64_t)(n) & 0xffffffffffffull))

struct dmesh_arm_wake_ready {
    uint32_t magic;
    uint16_t tag;                  /* the slot's open count: the wake value's top 16 bits */
    uint16_t reserved;
    uint32_t sleep_off;            /* the flow's worker's sleep word, an offset in the tail table page */
    uint32_t se_desc_len;
    uint8_t descs[];               /* the slot's sync event export */
};

#endif
