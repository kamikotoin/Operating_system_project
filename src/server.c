/*
 * server.c - the job runner's server (Team 2).
 *
 *     ./server <port>
 *
 * One process, one thread per TCP connection:
 *   - a client connection carries one request (SUBMIT, STATUS, CANCEL,
 *     FETCH), gets one answer and is closed;
 *   - a worker connection starts with "HELLO <K>" and stays open: the
 *     server sends RUN and CANCEL on it, the worker sends RESULT back.
 *
 * Who owns what inside the server:
 *   - the job table and the journal: jobs.c (every state change goes
 *     through it, and it writes the journal line first);
 *   - the waiting queue and the policy: sched.c;
 *   - this file: the network, the worker table, and dispatch(), the one
 *     place where a waiting job meets a free worker slot.
 *
 * Locking. One mutex, `lock`, protects the worker table and the scheduler
 * queue together, so "pick the next job" and "take a slot" happen as one
 * step. Every message to a worker is sent with `lock` held, so a worker
 * cannot be removed (and its socket closed) halfway through a send.
 * Lock order: `lock` first, then the job table's own mutex inside jobs.c.
 * jobs.c never calls back into this file, so the order is never reversed.
 */
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#include "journal.h"
#include "net.h"
#include "jobs.h"
#include "proto.h"
#include "sched.h"

#define TEAM            2
#define JOURNAL_PATH    "jobs.log"
#define MAX_WORKERS     64
#define MAX_K           64
#define MAX_OUTPUT      (256u * 1024 * 1024)   /* refuse a bigger RESULT body */
#define CANCEL_WAIT_S   3                       /* wait for the worker's RESULT */
#define SILENT_CLIENT_S 30                      /* a client that never speaks */

struct worker {
    int used;
    int id;          /* 1, 2, 3, ... never reused */
    int fd;
    int slots;       /* K from its HELLO */
    int busy;        /* jobs we gave it that have not come back */
};

static struct worker   workers[MAX_WORKERS];
static int             next_worker_id = 1;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
/* Broadcast whenever a job leaves RUNNING (a RESULT, or a worker that
 * left). A cancel waits on it for its job. */
static pthread_cond_t  job_left_running = PTHREAD_COND_INITIALIZER;

static int      listen_fd = -1;
static sigset_t term_set;

/* ------------------------------------------------------------------ log */

/* One whole line per event, never mixed with another thread's line. */
static void say(const char *format, ...)
{
    va_list ap;
    flockfile(stdout);
    fputs("server: ", stdout);
    va_start(ap, format);
    vfprintf(stdout, format, ap);
    va_end(ap);
    fputc('\n', stdout);          /* stdout is line buffered: this flushes */
    funlockfile(stdout);
}

/* ------------------------------------------------------------------ ids */

/* An id token from a client: 1..PROTO_MAX_ID bytes, no space. */
static int id_is_well_formed(const char *id)
{
    size_t n = strlen(id);
    return n > 0 && n <= PROTO_MAX_ID && strchr(id, ' ') == NULL;
}

/* "T2-17" -> 17, if this server ever issued it; otherwise -1. */
static int issued_number(const char *id)
{
    if (strncmp(id, "T2-", 3) != 0)
        return -1;
    const char *p = id + 3;
    if (*p < '1' || *p > '9')                 /* no "T2-0", no "T2-07" */
        return -1;
    long n = 0;
    for (; *p; p++) {
        if (*p < '0' || *p > '9')
            return -1;
        n = n * 10 + (*p - '0');
        if (n > INT_MAX)
            return -1;
    }
    struct job job;
    return job_find((int)n, &job) ? (int)n : -1;
}

/* --------------------------------------------------------- worker table */
/* All of these: call with `lock` held. */

static struct worker *find_worker(int id)
{
    for (int i = 0; i < MAX_WORKERS; i++)
        if (workers[i].used && workers[i].id == id)
            return &workers[i];
    return NULL;
}

/* The worker with the most free slots, or NULL if every slot is busy. */
static struct worker *free_worker(void)
{
    struct worker *best = NULL;
    for (int i = 0; i < MAX_WORKERS; i++) {
        struct worker *w = &workers[i];
        if (!w->used || w->busy >= w->slots)
            continue;
        if (best == NULL || w->slots - w->busy > best->slots - best->busy)
            best = w;
    }
    return best;
}

static struct worker *add_worker(int fd, int slots)
{
    for (int i = 0; i < MAX_WORKERS; i++)
        if (!workers[i].used) {
            workers[i] = (struct worker){ 1, next_worker_id++, fd, slots, 0 };
            return &workers[i];
        }
    return NULL;
}

/* ------------------------------------------------------------- dispatch */

/*
 * The scheduling decision. Called after anything that can make a job
 * runnable or a slot free: a SUBMIT, a worker's HELLO, a RESULT, a worker
 * that left. While there is both a free slot and a waiting job, the policy
 * picks the job and it goes to the worker with the most free slots.
 */
static void dispatch(void)
{
    pthread_mutex_lock(&lock);
    for (;;) {
        struct worker *w = free_worker();
        if (w == NULL)
            break;

        struct sched_pick pick;
        if (!sched_next(time(NULL), &pick))
            break;

        struct job job;
        if (!job_find(pick.number, &job) || job.state != JOB_QUEUED)
            continue;                          /* cancelled meanwhile */

        /* Journal first (jobs.c writes "STATE T2-n RUNNING"), then send. */
        if (!job_change(pick.number, JOB_QUEUED, JOB_RUNNING, 0, w->id)) {
            say("T2-%d: cannot journal RUNNING, left in the queue", pick.number);
            sched_add(pick.number, job.priority, job.submitted_at);
            break;
        }
        w->busy++;
        say("pick T2-%d -> worker %d (priority %d, waited %d s, score %d)",
            pick.number, w->id, pick.priority, pick.waited, pick.score);

        char line[PROTO_MAX_LINE];
        snprintf(line, sizeof line, "RUN T%d-%d %d %s",
                 TEAM, pick.number, job.timeout, job.command);
        if (send_line(w->fd, line) == -1)
            /* The worker's own thread sees the broken connection and puts
             * its RUNNING jobs, this one included, back in the queue. */
            say("worker %d: could not send RUN T2-%d", w->id, pick.number);
    }
    pthread_mutex_unlock(&lock);
}

/* --------------------------------------------------------- client side */

static void reply(int fd, const char *format, ...)
{
    char line[PROTO_MAX_LINE];
    va_list ap;
    va_start(ap, format);
    vsnprintf(line, sizeof line, format, ap);
    va_end(ap);
    send_line(fd, line);          /* a client that left: nothing to do */
}

/* Reads "<digits> " from *p into *value; lo..hi. Returns 0 or -1. */
static int take_field(const char **p, long lo, long hi, int *value)
{
    const char *s = *p;
    long n = 0;
    if (*s < '0' || *s > '9')
        return -1;
    while (*s >= '0' && *s <= '9') {
        n = n * 10 + (*s++ - '0');
        if (n > hi)
            return -1;
    }
    if (n < lo || *s != ' ')
        return -1;
    *value = (int)n;
    *p = s + 1;
    return 0;
}

/* SUBMIT <timeout> <priority> <command...> */
static void handle_submit(int fd, const char *args)
{
    int timeout, priority;
    if (take_field(&args, 1, 1000000, &timeout) == -1 ||
        take_field(&args, 0, SCHED_MAX_PRIORITY, &priority) == -1) {
        reply(fd, "ERROR 400 bad SUBMIT fields");
        return;
    }
    size_t length = strlen(args);
    if (length < 1 || length > PROTO_MAX_COMMAND) {
        reply(fd, "ERROR 400 command must be 1-4000 bytes");
        return;
    }

    /* job_new() writes "SUBMIT T2-n ..." to the journal (with fsync)
     * before it returns the number, so the id below is never lost. */
    int number = job_new(args, timeout, priority);
    if (number < 0) {
        reply(fd, "ERROR 500 could not save the job");
        return;
    }
    struct job job;
    job_find(number, &job);

    pthread_mutex_lock(&lock);
    int queued = sched_add(number, priority, job.submitted_at);
    pthread_mutex_unlock(&lock);
    if (queued == -1)
        say("T2-%d: out of memory, it runs after the next restart", number);

    reply(fd, "T%d-%d", TEAM, number);
    say("job T2-%d accepted (timeout %d, priority %d): %s",
        number, timeout, priority, args);
    dispatch();
}

static void handle_status(int fd, const char *id)
{
    int number = issued_number(id);
    char line[128];
    if (number < 0)
        reply(fd, "%s UNKNOWN", id);
    else if (job_status_line(number, line, sizeof line))
        reply(fd, "%s", line);
    else
        reply(fd, "ERROR 500 status failed");
}

/* FETCH ends by length: "OUTPUT <nbytes>\n", then exactly nbytes bytes. */
static void handle_fetch(int fd, const char *id)
{
    int number = issued_number(id);
    if (number < 0) {
        reply(fd, "%s UNKNOWN", id);
        return;
    }

    int file;
    switch (job_open_output(number, &file)) {
    case JOB_FETCH_UNKNOWN:      reply(fd, "%s UNKNOWN", id);       return;
    case JOB_FETCH_NOT_FINISHED: reply(fd, "%s NOT FINISHED", id);  return;
    case JOB_FETCH_IO_ERROR:     reply(fd, "ERROR 500 cannot read the output"); return;
    case JOB_FETCH_OK:           break;
    }

    struct stat st;
    if (fstat(file, &st) == -1) {
        close(file);
        reply(fd, "ERROR 500 cannot read the output");
        return;
    }

    char header[64];
    snprintf(header, sizeof header, "OUTPUT %lld\n", (long long)st.st_size);
    if (proto_send_all(fd, header, strlen(header)) == 0) {
        char buf[64 * 1024];
        long long left = st.st_size;
        while (left > 0) {
            ssize_t n = read(file, buf, left < (long long)sizeof buf
                                            ? (size_t)left : sizeof buf);
            if (n <= 0 || proto_send_all(fd, buf, (size_t)n) == -1)
                break;                 /* the client sees a short body */
            left -= n;
        }
    }
    close(file);
}

/*
 * CANCEL. A queued job: jobs.c marks it CANCELLED (journal first) and we
 * take it out of the queue. A running job: only its worker can kill it,
 * so we send CANCEL and wait, at most CANCEL_WAIT_S, for the worker's
 * RESULT ... CANCELLED to come back through handle_result().
 */
static void handle_cancel(int fd, const char *id)
{
    int number = issued_number(id);
    if (number < 0) {
        reply(fd, "%s UNKNOWN", id);
        return;
    }

    /* Twice at most: if the worker leaves while we wait, the job is
     * QUEUED again and the second round cancels it there. */
    for (int round = 0; round < 2; round++) {
        int worker_id;
        switch (job_request_cancel(number, &worker_id)) {
        case JOB_CANCEL_OK:
            pthread_mutex_lock(&lock);
            sched_remove(number);
            pthread_mutex_unlock(&lock);
            reply(fd, "%s CANCELLED", id);
            say("T2-%d cancelled while queued", number);
            return;
        case JOB_CANCEL_ALREADY_FINISHED:
            reply(fd, "%s ALREADY FINISHED", id);
            return;
        case JOB_CANCEL_UNKNOWN:
            reply(fd, "%s UNKNOWN", id);
            return;
        case JOB_CANCEL_IO_ERROR:
            reply(fd, "ERROR 500 could not save the cancel");
            return;
        case JOB_CANCEL_NEEDS_WORKER:
            break;
        }

        pthread_mutex_lock(&lock);
        struct worker *w = find_worker(worker_id);
        char line[64];
        snprintf(line, sizeof line, "CANCEL T%d-%d", TEAM, number);
        if (w == NULL || send_line(w->fd, line) == -1) {
            pthread_mutex_unlock(&lock);
            reply(fd, "ERROR 503 the job's worker is not reachable");
            return;
        }
        say("T2-%d: CANCEL sent to worker %d", number, worker_id);

        struct timespec until;
        clock_gettime(CLOCK_REALTIME, &until);
        until.tv_sec += CANCEL_WAIT_S;
        struct job job = { .state = JOB_RUNNING };
        while (job_find(number, &job) && job.state == JOB_RUNNING)
            if (pthread_cond_timedwait(&job_left_running, &lock, &until) == ETIMEDOUT)
                break;
        pthread_mutex_unlock(&lock);

        if (job.state == JOB_CANCELLED) {
            reply(fd, "%s CANCELLED", id);
            return;
        }
        if (job.state == JOB_RUNNING) {
            reply(fd, "ERROR 504 worker did not confirm the cancel");
            return;
        }
        if (job.state != JOB_QUEUED) {         /* it ended on its own first */
            reply(fd, "%s ALREADY FINISHED", id);
            return;
        }
        /* QUEUED: its worker left; go round and cancel it in the queue. */
    }
    reply(fd, "ERROR 504 worker did not confirm the cancel");
}

static void handle_request(int fd, char *line)
{
    if (strncmp(line, "SUBMIT ", 7) == 0) {
        handle_submit(fd, line + 7);
        return;
    }

    void (*handler)(int, const char *) = NULL;
    const char *id = NULL;
    if (strncmp(line, "STATUS ", 7) == 0)      handler = handle_status, id = line + 7;
    else if (strncmp(line, "CANCEL ", 7) == 0) handler = handle_cancel, id = line + 7;
    else if (strncmp(line, "FETCH ", 6) == 0)  handler = handle_fetch,  id = line + 6;

    if (handler == NULL)
        reply(fd, "ERROR 400 unknown request");
    else if (!id_is_well_formed(id))
        reply(fd, "ERROR 400 bad id");
    else
        handler(fd, id);
}

/* --------------------------------------------------------- worker side */

static enum job_state parse_state(const char **p)
{
    static const struct { const char *word; enum job_state state; } names[] = {
        { "DONE ",           JOB_DONE           },
        { "KILLED TIMEOUT ", JOB_KILLED_TIMEOUT },
        { "KILLED SIGNAL ",  JOB_KILLED_SIGNAL  },
        { "CANCELLED ",      JOB_CANCELLED      },
    };
    for (size_t i = 0; i < sizeof names / sizeof names[0]; i++) {
        size_t n = strlen(names[i].word);
        if (strncmp(*p, names[i].word, n) == 0) {
            *p += n;
            return names[i].state;
        }
    }
    return JOB_QUEUED;                         /* "not a final state" */
}

/*
 * "RESULT <id> <state> <result> <nbytes>" was read; the output body of
 * exactly nbytes follows on the same socket. Returns -1 if the stream is
 * broken (the caller then drops the worker), 0 otherwise.
 */
static int handle_result(int fd, int worker_id, const char *args)
{
    char id[PROTO_MAX_ID + 1];
    const char *space = strchr(args, ' ');
    if (space == NULL || space - args > PROTO_MAX_ID)
        return -1;
    memcpy(id, args, space - args);
    id[space - args] = '\0';

    const char *p = space + 1;
    enum job_state state = parse_state(&p);
    int result;
    unsigned long long nbytes;
    char end;
    if (state == JOB_QUEUED ||
        sscanf(p, "%d %llu%c", &result, &nbytes, &end) != 2 ||
        nbytes > MAX_OUTPUT)
        return -1;

    char *output = malloc(nbytes ? nbytes : 1);
    if (output == NULL)
        return -1;
    if (nbytes > 0 && proto_recv_exact(fd, output, nbytes) == -1) {
        free(output);
        return -1;
    }

    int number = issued_number(id);
    /* jobs.c writes the output file, then journals the final state. */
    int saved = number > 0 &&
                job_finish_from_worker(number, worker_id, state, result,
                                       output, nbytes);
    free(output);

    pthread_mutex_lock(&lock);
    struct worker *w = find_worker(worker_id);
    if (w != NULL && w->busy > 0)
        w->busy--;                             /* that slot is free again */
    pthread_cond_broadcast(&job_left_running);
    pthread_mutex_unlock(&lock);

    char line[128] = "";
    if (saved && job_status_line(number, line, sizeof line))
        say("%s on worker %d, %llu bytes of output", line, worker_id, nbytes);
    else
        say("worker %d: RESULT for %s not recorded (not running there)",
            worker_id, id);

    dispatch();
    return 0;
}

/* The worker is gone: forget it and put its RUNNING jobs back in the queue. */
static void drop_worker(int fd, int worker_id)
{
    pthread_mutex_lock(&lock);
    struct worker *w = find_worker(worker_id);
    if (w != NULL)
        w->used = 0;
    close(fd);           /* under the lock: nobody can be sending to it */
    pthread_mutex_unlock(&lock);
    say("worker %d left", worker_id);

    /* Every job dispatch() gave this worker was marked RUNNING while the
     * worker was still in the table, so it is caught here. */
    int *numbers;
    size_t n = jobs_worker_gone(worker_id, &numbers);   /* journals QUEUED */

    pthread_mutex_lock(&lock);
    for (size_t i = 0; i < n; i++) {
        struct job job;
        if (job_find(numbers[i], &job)) {
            sched_add(numbers[i], job.priority, job.submitted_at);
            say("T2-%d requeued, its worker left", numbers[i]);
        }
    }
    pthread_cond_broadcast(&job_left_running);
    pthread_mutex_unlock(&lock);
    free(numbers);

    dispatch();
}

static void serve_worker(int fd, const char *hello)
{
    char *end;
    long k = strtol(hello + 6, &end, 10);      /* after "HELLO " */
    if (*end != '\0' || k < 1 || k > MAX_K) {
        reply(fd, "ERROR 400 bad HELLO");
        close(fd);
        return;
    }

    pthread_mutex_lock(&lock);
    struct worker *w = add_worker(fd, (int)k);
    int worker_id = w ? w->id : -1;
    pthread_mutex_unlock(&lock);
    if (w == NULL) {
        reply(fd, "ERROR 503 too many workers");
        close(fd);
        return;
    }
    say("worker %d connected, K=%ld", worker_id, k);
    dispatch();

    char line[PROTO_MAX_LINE];
    while (proto_read_line(fd, line, sizeof line) == 1) {
        if (strncmp(line, "RESULT ", 7) != 0 ||
            handle_result(fd, worker_id, line + 7) == -1) {
            say("worker %d: bad message, dropping it", worker_id);
            break;
        }
    }
    drop_worker(fd, worker_id);
}

/* ---------------------------------------------------------- connections */

static void *connection(void *arg)
{
    int fd = (int)(intptr_t)arg;

    /* A client that connects and never speaks must not hold a thread
     * forever. A worker says HELLO at once; after that, no time limit. */
    struct timeval limit = { SILENT_CLIENT_S, 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof limit);

    char line[PROTO_MAX_LINE];
    if (proto_read_line(fd, line, sizeof line) == 1) {
        if (strncmp(line, "HELLO ", 6) == 0) {
            struct timeval none = { 0, 0 };
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &none, sizeof none);
            serve_worker(fd, line);            /* closes fd */
            return NULL;
        }
        handle_request(fd, line);
    }
    close(fd);
    return NULL;
}

/* SIGTERM is blocked in every thread; this one waits for it. */
static void *sigterm_waiter(void *arg)
{
    (void)arg;
    int sig;
    sigwait(&term_set, &sig);
    say("SIGTERM, shutting down");
    shutdown(listen_fd, SHUT_RDWR);  /* wakes the accept() in main */
    close(listen_fd);                /* the port is free for a new server */
    exit(0);                         /* the journal is already on disk */
}

/* Part 2: rebuild the table from jobs.log, then open it for new lines,
 * then hand the waiting jobs to the scheduler. Returns the number queued. */
static size_t recover(void)
{
    if (!jobs_restore(JOURNAL_PATH)) {     /* reads only, never writes */
        fprintf(stderr, "server: cannot read %s\n", JOURNAL_PATH);
        exit(1);
    }
    int journal = journal_open(JOURNAL_PATH);
    if (journal == -1) {
        perror("server: " JOURNAL_PATH);
        exit(1);
    }
    jobs_attach_journal(journal);

    int *numbers;
    size_t n = 0;
    if (jobs_list_queued(&numbers, &n)) {  /* RUNNING ones are QUEUED now */
        for (size_t i = 0; i < n; i++) {
            struct job job;
            if (job_find(numbers[i], &job))
                sched_add(numbers[i], job.priority, job.submitted_at);
        }
        free(numbers);
    }
    return n;
}

int main(int argc, char **argv)
{
    char *end;
    long port = argc == 2 ? strtol(argv[1], &end, 10) : 0;
    if (argc != 2 || *end != '\0' || port < 1 || port > 65535) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 2;
    }

    setvbuf(stdout, NULL, _IOLBF, 0);   /* one line at a time, even into a file */
    signal(SIGPIPE, SIG_IGN);           /* a client that left: send fails, no death */
    if (getenv("SCHED_POLICY") && strcmp(getenv("SCHED_POLICY"), "fifo") == 0)
        sched_set_policy(POLICY_FIFO);

    size_t waiting = recover();

    /* Block SIGTERM before any thread exists: every thread inherits it. */
    sigemptyset(&term_set);
    sigaddset(&term_set, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &term_set, NULL);

    listen_fd = server_listen((int)port);   /* SO_REUSEADDR: restart at once */
    say("listening on port %ld", port);
    say("policy: %s; %zu job(s) waiting from %s",
        sched_policy_name(), waiting, JOURNAL_PATH);

    pthread_t t;
    pthread_create(&t, NULL, sigterm_waiter, NULL);

    pthread_attr_t detached;
    pthread_attr_init(&detached);
    pthread_attr_setdetachstate(&detached, PTHREAD_CREATE_DETACHED);

    for (;;) {
        int fd = accept(listen_fd, NULL, NULL);
        if (fd == -1) {
            if (errno == EINTR || errno == ECONNABORTED)
                continue;
            pause();                     /* shutting down: exit() is coming */
        }
        if (pthread_create(&t, &detached, connection, (void *)(intptr_t)fd) != 0)
            close(fd);
    }
}
