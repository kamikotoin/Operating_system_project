/*
 * sched.c - the waiting queue and the policy: priority with aging.
 * See sched.h for the rules. The queue is a plain array kept in
 * submission order; picking scans it once (O(n)), which is fine for the
 * few hundred jobs a job runner of this size ever holds.
 */
#include <stdlib.h>
#include <string.h>

#include "sched.h"

struct waiting {
    int    number;
    int    priority;
    time_t submitted_at;
};

static struct waiting *queue;         /* oldest first */
static int             count;
static int             capacity;
static enum sched_policy policy = POLICY_PRIORITY_AGING;

void sched_set_policy(enum sched_policy p)
{
    policy = p;
}

const char *sched_policy_name(void)
{
    return policy == POLICY_FIFO ? "FIFO" : "priority with aging";
}

static int waited(const struct waiting *w, time_t now)
{
    long s = (long)(now - w->submitted_at);
    return s < 0 ? 0 : (int)s;        /* clock went back: count as 0 */
}

/* The policy in one line. */
static int score(const struct waiting *w, time_t now)
{
    if (policy == POLICY_FIFO)
        return 0;                     /* everyone equal: the oldest wins */
    return w->priority + waited(w, now) / SCHED_AGING_STEP;
}

int sched_add(int number, int priority, time_t submitted_at)
{
    if (count == capacity) {
        int bigger = capacity ? capacity * 2 : 16;
        struct waiting *q = realloc(queue, bigger * sizeof *q);
        if (q == NULL)
            return -1;
        queue = q;
        capacity = bigger;
    }

    if (priority < 0) priority = 0;
    if (priority > SCHED_MAX_PRIORITY) priority = SCHED_MAX_PRIORITY;

    /* Keep the array sorted by submission time. A job put back after a
     * crash or a lost worker is older than the newest ones, so it is
     * inserted at its place, not at the end. */
    int at = count;
    while (at > 0 && (queue[at - 1].submitted_at > submitted_at ||
                      (queue[at - 1].submitted_at == submitted_at &&
                       queue[at - 1].number > number)))
        at--;
    memmove(&queue[at + 1], &queue[at], (count - at) * sizeof *queue);

    queue[at].number = number;
    queue[at].priority = priority;
    queue[at].submitted_at = submitted_at;
    count++;
    return 0;
}

static void take_out(int i)
{
    memmove(&queue[i], &queue[i + 1], (count - i - 1) * sizeof *queue);
    count--;
}

int sched_next(time_t now, struct sched_pick *pick)
{
    if (count == 0)
        return 0;

    /* Strictly greater, scanning oldest first: on a tie the older job
     * keeps the place, so equal scores run in FIFO order. */
    int best = 0;
    for (int i = 1; i < count; i++)
        if (score(&queue[i], now) > score(&queue[best], now))
            best = i;

    pick->number   = queue[best].number;
    pick->priority = queue[best].priority;
    pick->waited   = waited(&queue[best], now);
    pick->score    = score(&queue[best], now);
    take_out(best);
    return 1;
}

int sched_remove(int number)
{
    for (int i = 0; i < count; i++)
        if (queue[i].number == number) {
            take_out(i);
            return 1;
        }
    return 0;
}

int sched_count(void)
{
    return count;
}
