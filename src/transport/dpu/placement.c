#include "placement.h"

#include <string.h>

static bool has_room(const struct dmesh_worker_load *worker)
{
    return worker->eligible && worker->assigned < worker->capacity;
}

/* The fewest instructions per second of client flows, then the fewest flows:
 * without instruction counting it places as least-flows does. */
static int least_instructions(const struct dmesh_worker_load *workers, size_t count,
                              size_t first)
{
    int chosen = -1;
    uint64_t least = 0;

    for (size_t i = 0; i < count; ++i) {
        const size_t w = (first + i) % count;
        const uint64_t load = workers[w].flow_instr_ps + workers[w].pending_instr_ps;

        if (!has_room(&workers[w]))
            continue;
        if (chosen < 0 || load < least ||
            (load == least && workers[w].assigned < workers[chosen].assigned)) {
            chosen = (int)w;
            least = load;
        }
    }
    return chosen;
}

static int least_flows(const struct dmesh_worker_load *workers, size_t count, size_t first)
{
    int chosen = -1;

    for (size_t i = 0; i < count; ++i) {
        const size_t w = (first + i) % count;

        if (has_room(&workers[w]) &&
            (chosen < 0 || workers[w].assigned < workers[chosen].assigned))
            chosen = (int)w;
    }
    return chosen;
}

static int round_robin(const struct dmesh_worker_load *workers, size_t count, size_t first)
{
    for (size_t i = 0; i < count; ++i)
        if (has_room(&workers[(first + i) % count]))
            return (int)((first + i) % count);
    return -1;
}

/* Packs the flows onto one worker, for tests of what overrides a policy. */
static int first_eligible(const struct dmesh_worker_load *workers, size_t count, size_t first)
{
    (void)first;
    return round_robin(workers, count, 0);
}

dmesh_placement_policy *dmesh_placement_by_name(const char *name)
{
    static const struct {
        const char *name;
        dmesh_placement_policy *policy;
    } policies[] = {
        {"least-instr", least_instructions},
        {"least-flows", least_flows},
        {"round-robin", round_robin},
        {"first-eligible", first_eligible},
    };

    if (name == NULL)
        return least_instructions;
    for (size_t i = 0; i < sizeof(policies) / sizeof(policies[0]); ++i)
        if (strcmp(name, policies[i].name) == 0)
            return policies[i].policy;
    return NULL;
}
