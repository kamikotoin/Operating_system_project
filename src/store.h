/*
 * store.h -- DURABILITY & RECOVERY (Component 4).   Owner: Turakulov Murodillo
 *
 * Header-only module: job table, journal, out/ files, crash recovery.
 * Needs journal.h (unchanged) and -pthread.
 *
 * COMMIT 2 (complete): adds scheduler helpers, cancel, out/<id> files + fetch,
 *                      worker report, worker-lost handling.
 *
 *   store_init()                                  startup, BEFORE listen()
 *   store_submit / store_status                   SUBMIT, STATUS
 *   store_cancel / store_load_output              CANCEL, FETCH
 *   store_mark_running_locked / store_requeue_locked   scheduler (inside store_lock)
 *   store_finish                                  worker report
 *   store_worker_lost                             worker disconnected
 *
 *   RULES:
 *     1. job->state is written ONLY by set_state_mem(); set_state() is the only
 *        caller besides journal replay.
 *     2. Write-ahead: journal_append (fsync) first, memory only if it returned 0.
 *     3. out/<id> is saved before DONE/KILLED is journalled.
 *     4. Replay never writes to the journal.
 *
 *   Journal line format (matches PROTOCOL.md):
 *       SUBMIT <id> <timeout> <priority> <command...>
 *       STATE  <id> <state>   state = QUEUED | RUNNING | DONE <code> |
 *                                     KILLED TIMEOUT | KILLED SIGNAL <n> | CANCELLED
 */
#ifndef STORE_H
#define STORE_H

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <ctype.h>
#include <time.h>
#include <fcntl.h>
#include <pthread.h>
#include <sys/types.h>
#include <sys/stat.h>
#include "journal.h"

#ifndef TEAM
#define TEAM "T12"
#endif
#define STORE_JOURNAL  "jobs.log"
#define STORE_OUT_DIR  "out"
#define STORE_MAX_CMD  3900               /* keeps the SUBMIT journal line under 4095 */

typedef enum {
    ST_QUEUED, ST_RUNNING,
    ST_DONE,                              /* val = exit code */
    ST_KILLED_TIMEOUT,
    ST_KILLED_SIGNAL,                     /* val = signal number */
    ST_CANCELLED
} JobState;
#define ST_IS_FINAL(s) ((s) >= ST_DONE)

typedef struct Job {
    long      num;                        /* 7 in "T12-7"; also the table index */
    char      id[32];                     /* "T12-7" */
    JobState  state;
    int       val;
    int       timeout;
    int       prio;
    time_t    submitted;                  /* after a restart = replay time (journal has no timestamp) */
    char     *cmd;
    int       worker_id;                  /* 0 = none */
} Job;

/* one lock protects the whole table */
static pthread_mutex_t store_mu = PTHREAD_MUTEX_INITIALIZER;
static Job   **store_jobs = NULL;         /* store_jobs[num]; jobs are never freed */
static size_t  store_cap = 0;
static long    store_next = 1;
static int     store_jfd = -1;

static inline void store_lock(void)   { pthread_mutex_lock(&store_mu); }
static inline void store_unlock(void) { pthread_mutex_unlock(&store_mu); }

static inline int store_parse_id(const char *s, long *num)
{
    size_t pl = strlen(TEAM);
    if (strncmp(s, TEAM "-", pl + 1) != 0) return -1;
    const char *p = s + pl + 1;
    if (!*p || strlen(p) > 12) return -1;
    for (const char *q = p; *q; q++)
        if (!isdigit((unsigned char)*q)) return -1;
    *num = atol(p);
    return *num >= 1 ? 0 : -1;
}

/* state text, used in the journal and in "STATE <id> <state>" answers */
static inline void store_state_text(const Job *j, char *buf, size_t n)
{
    switch (j->state) {
    case ST_QUEUED:         snprintf(buf, n, "QUEUED"); break;
    case ST_RUNNING:        snprintf(buf, n, "RUNNING"); break;
    case ST_DONE:           snprintf(buf, n, "DONE %d", j->val); break;
    case ST_KILLED_TIMEOUT: snprintf(buf, n, "KILLED TIMEOUT"); break;
    case ST_KILLED_SIGNAL:  snprintf(buf, n, "KILLED SIGNAL %d", j->val); break;
    case ST_CANCELLED:      snprintf(buf, n, "CANCELLED"); break;
    }
}

static inline void store_text_of(JobState s, int val, char *buf, size_t n)
{
    Job tmp;
    memset(&tmp, 0, sizeof tmp);
    tmp.state = s;
    tmp.val = val;
    store_state_text(&tmp, buf, n);
}

static inline int store_parse_state(const char *t, JobState *s, int *val)
{
    *val = 0;
    if (!strcmp(t, "QUEUED"))         { *s = ST_QUEUED;         return 0; }
    if (!strcmp(t, "RUNNING"))        { *s = ST_RUNNING;        return 0; }
    if (!strcmp(t, "CANCELLED"))      { *s = ST_CANCELLED;      return 0; }
    if (!strcmp(t, "KILLED TIMEOUT")) { *s = ST_KILLED_TIMEOUT; return 0; }
    if (!strncmp(t, "DONE ", 5) && sscanf(t + 5, "%d", val) == 1)
        { *s = ST_DONE; return 0; }
    if (!strncmp(t, "KILLED SIGNAL ", 14) && sscanf(t + 14, "%d", val) == 1)
        { *s = ST_KILLED_SIGNAL; return 0; }
    return -1;
}

static inline int store_grow(long num)
{
    if ((size_t)num < store_cap) return 0;
    size_t nc = store_cap ? store_cap : 256;
    while (nc <= (size_t)num) nc *= 2;
    Job **p = realloc(store_jobs, nc * sizeof *p);
    if (!p) return -1;
    memset(p + store_cap, 0, (nc - store_cap) * sizeof *p);
    store_jobs = p;
    store_cap = nc;
    return 0;
}

/* lookups: lock must be held */
static inline Job *store_job_locked(long num)
{
    return (num >= 1 && (size_t)num < store_cap) ? store_jobs[num] : NULL;
}
static inline long store_max_num_locked(void) { return store_next - 1; }

static inline Job *store_find_locked(const char *id)
{
    long num;
    return store_parse_id(id, &num) == 0 ? store_job_locked(num) : NULL;
}

/* in-memory only, no journaling; keeps store_next ahead of every id */
static inline Job *store_job_new(long num, int timeout, int prio, const char *cmd)
{
    if (store_grow(num) != 0) return NULL;
    Job *j = calloc(1, sizeof *j);
    if (!j) return NULL;
    j->num = num;
    snprintf(j->id, sizeof j->id, TEAM "-%ld", num);
    j->state = ST_QUEUED;
    j->timeout = timeout;
    j->prio = prio;
    j->submitted = time(NULL);
    j->cmd = strdup(cmd);
    store_jobs[num] = j;
    if (num >= store_next) store_next = num + 1;
    return j;
}

/* the ONLY function that assigns job->state */
static inline void set_state_mem(Job *j, JobState s, int val)
{
    j->state = s;
    j->val = val;
}

/* replay: memory only, never writes the journal */
static inline void store_apply(const char *line)
{
    char id[32];
    int off = 0;
    long num;

    if (!strncmp(line, "SUBMIT ", 7)) {
        int to, pr;
        if (sscanf(line + 7, "%31s %d %d %n", id, &to, &pr, &off) == 3 &&
            store_parse_id(id, &num) == 0 && line[7 + off] != '\0')
            store_job_new(num, to, pr, line + 7 + off);
    } else if (!strncmp(line, "STATE ", 6)) {
        JobState s;
        int val;
        if (sscanf(line + 6, "%31s %n", id, &off) == 1 &&
            store_parse_id(id, &num) == 0 &&
            store_parse_state(line + 6 + off, &s, &val) == 0) {
            Job *j = store_job_locked(num);
            if (j) set_state_mem(j, s, val);
        }
    }
}

/*
 * RESTART SEQUENCE, call once before listen():
 *   1. open jobs.log for reading (none yet = first start)
 *   2. replay every line through store_apply()
 *   3. close the reader
 *   4. every job still RUNNING -> QUEUED (it re-runs from scratch)
 *   5. store_next is already past the highest id seen
 *   6. journal_open() for appending (cuts a torn last line)
 */
static inline int store_init(void)
{
    char line[JOURNAL_LINE];
    long lines = 0, requeued = 0;

    mkdir(STORE_OUT_DIR, 0755);

    store_lock();
    int rfd = journal_read_open(STORE_JOURNAL);
    while (journal_next(rfd, line, sizeof line) == 1) {
        if (line[0] == '\0') continue;
        store_apply(line);
        lines++;
    }
    journal_read_close(rfd);
    for (long n = 1; n < store_next; n++) {
        Job *j = store_jobs[n];
        if (j && j->state == ST_RUNNING) {
            printf("store: recovery: %s was RUNNING -> QUEUED\n", j->id);
            set_state_mem(j, ST_QUEUED, 0);
            j->worker_id = 0;
            requeued++;
        }
    }
    store_jfd = journal_open(STORE_JOURNAL);
    printf("store: replayed %ld journal lines, %ld job(s) requeued, next id %s-%ld\n",
           lines, requeued, TEAM, store_next);
    fflush(stdout);
    store_unlock();
    return store_jfd < 0 ? -1 : 0;
}

/*
 * THE choke point (lock must be held). Write-ahead: journal first, memory only
 * if journal_append returned 0. Returns -1 = state NOT changed, do not answer "ok".
 */
static inline int set_state(Job *j, JobState s, int val)
{
    char text[48], line[128];
    store_text_of(s, val, text, sizeof text);
    snprintf(line, sizeof line, "STATE %s %s", j->id, text);
    if (journal_append(store_jfd, line) != 0) {
        fprintf(stderr, "store: ERROR journal_append failed for %s, state not changed\n", j->id);
        return -1;
    }
    set_state_mem(j, s, val);
    return 0;
}

/* journals SUBMIT first, then creates the job. NULL on bad input or journal failure. */
static inline Job *store_submit(const char *cmd, int timeout, int prio)
{
    if (!cmd || !*cmd || strlen(cmd) > STORE_MAX_CMD || strchr(cmd, '\n')) return NULL;
    char *line = malloc(strlen(cmd) + 96);
    if (!line) return NULL;

    store_lock();
    long num = store_next;
    snprintf(line, strlen(cmd) + 96, "SUBMIT " TEAM "-%ld %d %d %s", num, timeout, prio, cmd);
    Job *j = NULL;
    if (journal_append(store_jfd, line) == 0)
        j = store_job_new(num, timeout, prio, cmd);
    store_unlock();
    free(line);
    return j;
}

/* text = part after the id ("QUEUED", "DONE 0", ...). 0 ok, -1 unknown id. */
static inline int store_status(const char *id, char *text, size_t n)
{
    store_lock();
    Job *j = store_find_locked(id);
    if (j) store_state_text(j, text, n);
    store_unlock();
    return j ? 0 : -1;
}

/* scheduler helpers (lock must be held) */
static inline int store_mark_running_locked(Job *j, int worker_id)
{
    if (j->state != ST_QUEUED) return -1;
    if (set_state(j, ST_RUNNING, 0) != 0) return -1;
    j->worker_id = worker_id;
    return 0;
}

static inline int store_requeue_locked(Job *j)
{
    if (j->state != ST_RUNNING) return -1;
    int rc = set_state(j, ST_QUEUED, 0);
    if (rc != 0) set_state_mem(j, ST_QUEUED, 0);   /* journal still says RUNNING; recovery requeues it anyway */
    j->worker_id = 0;
    return rc;
}

/*
 * QUEUED or RUNNING -> CANCELLED (journalled first). Returns:
 *    0  cancelled; *prev = old state, *worker_id = its worker.
 *       If *prev == ST_RUNNING the CALLER must send KILL to that worker.
 *    1  already finished
 *    2  unknown id
 *   -1  journal failure
 */
static inline int store_cancel(const char *id, JobState *prev, int *worker_id)
{
    store_lock();
    Job *j = store_find_locked(id);
    int rc;
    if (!j)                          rc = 2;
    else if (ST_IS_FINAL(j->state))  rc = 1;
    else {
        if (prev) *prev = j->state;
        if (worker_id) *worker_id = j->worker_id;
        rc = set_state(j, ST_CANCELLED, 0) == 0 ? 0 : -1;
        if (rc == 0) j->worker_id = 0;
    }
    store_unlock();
    return rc;
}

/* temp file + fsync + rename + directory fsync: out/<id> is whole or absent */
static inline int store_save_output(const char *id, const char *data, size_t len)
{
    char path[96], tmp[112];
    snprintf(path, sizeof path, STORE_OUT_DIR "/%s", id);
    snprintf(tmp, sizeof tmp, STORE_OUT_DIR "/%s.tmp", id);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    size_t off = 0;
    while (off < len) {
        ssize_t w = write(fd, data + off, len - off);
        if (w < 0) { if (errno == EINTR) continue; close(fd); return -1; }
        off += (size_t)w;
    }
    if (fsync(fd) != 0) { close(fd); return -1; }
    close(fd);
    if (rename(tmp, path) != 0) return -1;
    int dfd = open(STORE_OUT_DIR, O_RDONLY | O_DIRECTORY);
    if (dfd >= 0) { fsync(dfd); close(dfd); }
    return 0;
}

/*
 * FETCH: 0 = ok, malloc'd *buf (caller frees, *len may be 0); -2 = not finished;
 * -1 = unknown id. Caller sends "DATA <len>\n" + the bytes.
 */
static inline int store_load_output(const char *id, char **buf, size_t *len)
{
    store_lock();
    Job *j = store_find_locked(id);
    int fin = j && ST_IS_FINAL(j->state);
    store_unlock();
    if (!j)   return -1;
    if (!fin) return -2;

    char path[96];
    snprintf(path, sizeof path, STORE_OUT_DIR "/%s", id);
    *buf = NULL;
    *len = 0;
    int fd = open(path, O_RDONLY);
    if (fd >= 0) {
        struct stat sb;
        if (fstat(fd, &sb) == 0 && sb.st_size > 0) {
            *buf = malloc((size_t)sb.st_size);
            size_t got = 0;
            while (*buf && got < (size_t)sb.st_size) {
                ssize_t r = read(fd, *buf + got, (size_t)sb.st_size - got);
                if (r <= 0) break;
                got += (size_t)r;
            }
            *len = got;
        }
        close(fd);
    }
    if (!*buf) *buf = malloc(1);
    return 0;
}

/*
 * Worker report: out/<id> saved FIRST, then the final state journalled.
 * state must be final (DONE / KILLED_* / CANCELLED). Returns 0 updated,
 * 1 ignored (job no longer RUNNING, e.g. cancelled; output still kept),
 * -1 unknown id, -2 disk/journal failure.
 */
static inline int store_finish(const char *id, JobState state, int val, const char *out, size_t len)
{
    store_lock();
    Job *j = store_find_locked(id);
    store_unlock();
    if (!j) return -1;

    if (store_save_output(id, out, len) != 0) return -2;

    store_lock();
    int rc;
    if (j->state != ST_RUNNING) rc = 1;
    else {
        rc = set_state(j, state, val) == 0 ? 0 : -2;
        if (rc == 0) j->worker_id = 0;
    }
    store_unlock();
    return rc;
}

/* worker vanished: every job RUNNING on it -> KILLED SIGNAL 9. Returns how many. */
static inline int store_worker_lost(int worker_id)
{
    int n = 0;
    store_lock();
    for (long k = 1; k < store_next; k++) {
        Job *j = store_jobs[k];
        if (j && j->state == ST_RUNNING && j->worker_id == worker_id) {
            if (set_state(j, ST_KILLED_SIGNAL, 9) == 0) n++;
            j->worker_id = 0;
        }
    }
    store_unlock();
    return n;
}

#endif /* STORE_H */
