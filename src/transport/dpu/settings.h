#ifndef DMESH_SETTINGS_H
#define DMESH_SETTINGS_H

/* Numbers from the environment. */
#include <stdint.h>
#include <stdlib.h>

/* The variable's value, or `fallback` when it is unset or not a number. */
static inline uint64_t dmesh_setting(const char *name, uint64_t fallback)
{
    const char *text = getenv(name);
    char *end;

    if (text == NULL || *text == '\0')
        return fallback;
    const uint64_t value = strtoull(text, &end, 10);
    return *end == '\0' ? value : fallback;
}

#endif
