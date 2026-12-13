/*
 * sched.h - the waiting queue and the scheduling policy (Team 2).
 *
 * Day 1: the interface and FIFO (the oldest job first). The interface is
 * already the final one, so on Day 2 only sched.c changes when the policy
 * becomes priority with aging; server.c does not.
 *
 * The scheduler knows only job numbers, their priority (0-9) and when they
 * were submitted. Everything else about a job lives in the job table
 * (jobs.c, Ali).
 *
 * Not thread-safe: the server calls every function with its own lock held.
 */
#ifndef SCHED_H
#define SCHED_H

#include <time.h>

#define SCHED_MAX_PRIORITY 9

/* What sched_next() chose and why, so the server can log the decision. */
struct sched_pick {
    int number;                       /* job number: 7 for T2-7 */
    int priority;
    int waited;                       /* seconds in the queue */
    int score;                        /* FIFO: always 0 */
};

const char *sched_policy_name(void);

/* Put a job in the queue. Returns 0, or -1 if out of memory. */
int  sched_add(int number, int priority, time_t submitted_at);

/* Take the next job out of the queue. Returns 1 and fills *pick,
 * or 0 when the queue is empty. */
int  sched_next(time_t now, struct sched_pick *pick);

/* Remove a job that will not run (a cancel of a queued job).
 * Returns 1 if it was in the queue, 0 if not. */
int  sched_remove(int number);

/* Number of jobs waiting. */
int  sched_count(void);

#endif
