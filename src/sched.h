/*
 * sched.h - the waiting queue and the scheduling policy (Team 12).
 *
 * The scheduler knows only job numbers and the two facts the policy needs:
 * the priority (0-9, 9 is the highest) and the time the job was submitted.
 * Everything else about a job (command, state, output) lives in the job
 * table (store.h).
 *
 * Policy: priority with aging.
 *     score = priority + seconds_waited / SCHED_AGING_STEP
 * When a worker slot is free, the job with the highest score runs next.
 * Equal scores: the job submitted first wins (FIFO among equals).
 *
 * Without aging, a priority 0 job waits forever while priority 9 jobs keep
 * arriving (starvation). With aging it gains 1 point every SCHED_AGING_STEP
 * seconds, so after at most 9 * 5 = 45 s it is level with a fresh 9 and,
 * being older, goes first.
 *
 * Not thread-safe: the server calls every function with its own lock held,
 * the same lock that protects the worker table, so "pick a job" and
 * "give it to a free slot" are one step.
 */
#ifndef SCHED_H
#define SCHED_H

#include <time.h>

#define SCHED_MAX_PRIORITY 9
#define SCHED_AGING_STEP   5          /* seconds of waiting = +1 priority */

enum sched_policy {
    POLICY_FIFO,                       /* oldest job first, priority ignored */
    POLICY_PRIORITY_AGING              /* the default */
};

/* What sched_next() chose and why, so the server can log the decision. */
struct sched_pick {
    int number;                       /* job number: 7 for T12-7 */
    int priority;
    int waited;                       /* seconds in the queue */
    int score;                        /* priority + waited / step (FIFO: 0) */
};

void        sched_set_policy(enum sched_policy policy);
const char *sched_policy_name(void);

/* Put a job in the queue. Returns 0, or -1 if out of memory. */
int  sched_add(int number, int priority, time_t submitted_at);

/* Take the best job out of the queue. Returns 1 and fills *pick,
 * or 0 when the queue is empty. */
int  sched_next(time_t now, struct sched_pick *pick);

/* Remove a job that will not run (a cancel of a queued job).
 * Returns 1 if it was in the queue, 0 if not. */
int  sched_remove(int number);

/* Number of jobs waiting. */
int  sched_count(void);

#endif
