/*
 * sched.c - Day 1: FIFO. The queue is an array in submission order;
 * the next job is always the first one.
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

const char *sched_policy_name(void)
{
    return "FIFO";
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
    queue[count].number = number;
    queue[count].priority = priority;
    queue[count].submitted_at = submitted_at;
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
    long waited = (long)(now - queue[0].submitted_at);
    pick->number   = queue[0].number;
    pick->priority = queue[0].priority;
    pick->waited   = waited < 0 ? 0 : (int)waited;
    pick->score    = 0;
    take_out(0);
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
