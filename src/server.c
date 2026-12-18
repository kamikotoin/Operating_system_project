/*
 * server.c - the job runner's server (Team 12).
 *
 *     ./server <port>
 *
 * One process, one thread per TCP connection:
 *   - a client connection carries one request (SUBMIT, STATUS, CANCEL,
 *     FETCH), gets one answer and is closed;
 *   - a worker connection starts with "HELLO <K>" and stays open: the
 *     server sends RUN and KILL on it, the worker sends REPORT back.
 *
 * Who owns what inside the server:
 *   - the job table and the journal: store.h (every state change goes
 *     through it, and it writes the journal line first);
 *   - the waiting queue and the policy: sched.c;
 *   - this file: the network, the worker table, and dispatch(), the one
 *     place where a waiting job meets a free worker slot.
 *
 * Locking. One mutex, `lock`, protects the worker table and the scheduler
 * queue together, so "pick the next job" and "take a slot" happen as one
 * step. Every message to a worker is sent with `lock` held, so a worker
 * cannot be removed (and its socket closed) halfway through a send.
 * Lock order: `lock` first, then the job table's own mutex inside store.h.
 * store.h never calls back into this file, so the order is never reversed.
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

#include "net.h"
#include "store.h"
#include "sched.h"
#include "worker_job.h"

#define MAX_WORKERS     64
#define MAX_K           64
#define SILENT_CLIENT_S 30

struct worker {
    int used;
    int id;          /* 1, 2, 3, ... never reused */
    int fd;
    int slots;       /* K from its HELLO */
    int busy;
    Job *active[MAX_K];  /* includes cancelled jobs until their REPORT arrives */
};

static struct worker   workers[MAX_WORKERS];
static int             next_worker_id = 1;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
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
            workers[i] = (struct worker){ .used = 1, .id = next_worker_id++, .fd = fd, .slots = slots };
            return &workers[i];
        }
    return NULL;
}

/* ------------------------------------------------------------- dispatch */

/*
 * The scheduling decision. Called after anything that can make a job
 * runnable or a slot free: a SUBMIT, a worker's HELLO, a REPORT, a worker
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

        store_lock();
        Job *job = store_job_locked(pick.number);
        if (!job || job->state != ST_QUEUED) {
            store_unlock();
            continue;
        }
        if (store_mark_running_locked(job, w->id) < 0) {
            store_unlock();
            say("%s: cannot journal RUNNING, left in the queue", job->id);
            sched_add(pick.number, job->prio, job->submitted);
            break;
        }
        store_unlock();
        w->active[w->busy++] = job;
        say("pick %s -> worker %d (priority %d, waited %d s, score %d)",
            job->id, w->id, pick.priority, pick.waited, pick.score);

        char line[PROTO_MAX_LINE];
        snprintf(line, sizeof line, "RUN %s %d %s", job->id, job->timeout, job->cmd);
        if (send_line(w->fd, line) < 0) {
            shutdown(w->fd, SHUT_RDWR); /* the connection thread requeues the job */
            break;
        }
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
        reply(fd, "ERR bad SUBMIT fields");
        return;
    }
    size_t length = strlen(args);
    if (length < 1 || length > STORE_MAX_CMD) {
        reply(fd, "ERR bad command length");
        return;
    }

    pthread_mutex_lock(&lock);
    Job *job = store_submit(args, timeout, priority);
    if (job && sched_add(job->num, job->prio, job->submitted) < 0)
        say("%s: out of memory, it runs after the next restart", job->id);
    pthread_mutex_unlock(&lock);
    if (!job) {
        reply(fd, "ERR could not save the job");
        return;
    }
    reply(fd, "ID %s", job->id);
    say("job %s accepted (timeout %d, priority %d): %s", job->id, timeout, priority, args);
    dispatch();
}

static void handle_status(int fd, const char *id)
{
    char state[48];
    if (store_status(id, state, sizeof state) < 0)
        reply(fd, "UNKNOWN %s", id);
    else
        reply(fd, "STATE %s %s", id, state);
}

static void handle_fetch(int fd, const char *id)
{
    char *data = NULL;
    size_t len = 0;
    int rc = store_load_output(id, &data, &len);
    if (rc == -1) reply(fd, "UNKNOWN %s", id);
    else if (rc == -2) reply(fd, "NOTFINISHED %s", id);
    else {
        char header[64];
        snprintf(header, sizeof header, "DATA %zu", len);
        if (send_line(fd, header) == 0) send_all(fd, data, len);
        free(data);
    }
}

static void handle_cancel(int fd, const char *id)
{
    JobState previous;
    int worker_id;
    long number;
    pthread_mutex_lock(&lock);
    int rc = store_cancel(id, &previous, &worker_id);
    if (rc == 0 && previous == ST_QUEUED && store_parse_id(id, &number) == 0)
        sched_remove(number);
    if (rc == 0 && previous == ST_RUNNING) {
        struct worker *w = find_worker(worker_id);
        char line[80];
        snprintf(line, sizeof line, "KILL %s", id);
        if (w && send_line(w->fd, line) < 0) shutdown(w->fd, SHUT_RDWR);
        /* The slot stays busy until the worker reports its final output. */
    }
    pthread_mutex_unlock(&lock);

    if (rc == 0) reply(fd, "CANCELLED %s", id);
    else if (rc == 1) reply(fd, "FINISHED %s", id);
    else if (rc == 2) reply(fd, "UNKNOWN %s", id);
    else reply(fd, "ERR cannot save cancellation");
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
        reply(fd, "ERR unknown request");
    else if (!id_is_well_formed(id))
        reply(fd, "ERR bad id");
    else if (strncmp(id, TEAM "-", sizeof TEAM) == 0 && id[sizeof TEAM] == '0')
        reply(fd, "UNKNOWN %s", id);
    else
        handler(fd, id);
}

/* --------------------------------------------------------- worker side */

/* REPORT <id> <state> <bytes> followed by exactly <bytes> of output.
 * Split from the right because the state may contain spaces. */
static int handle_report(int fd, int worker_id, char *id)
{
    char *state = strchr(id, ' ');
    if (!state) return -1;
    *state++ = '\0';
    char *size = strrchr(state, ' ');
    if (!size || !isdigit((unsigned char)size[1])) return -1;
    *size++ = '\0';
    char *end;
    unsigned long len = strtoul(size, &end, 10);
    if (*end || len > OUTPUT_LIMIT) return -1;

    JobState final;
    int value;
    char canonical[48];
    if (store_parse_state(state, &final, &value) < 0 || !ST_IS_FINAL(final))
        return -1;
    store_text_of(final, value, canonical, sizeof canonical);
    if (strcmp(state, canonical)) return -1;

    char output[OUTPUT_LIMIT];
    if (recv_exact(fd, output, len) < 0) return -1;

    pthread_mutex_lock(&lock);
    struct worker *w = find_worker(worker_id);
    int i = 0;
    while (w && i < w->busy && strcmp(w->active[i]->id, id)) i++;
    if (!w || i == w->busy || store_finish(id, final, value, output, len) < 0) {
        pthread_mutex_unlock(&lock);
        return -1;
    }
    w->active[i] = w->active[--w->busy];
    pthread_mutex_unlock(&lock);
    say("%s %s on worker %d, %lu bytes of output", id, state, worker_id, len);
    dispatch();
    return 0;
}

static void drop_worker(int fd, int worker_id)
{
    pthread_mutex_lock(&lock);
    struct worker *w = find_worker(worker_id);
    if (w) {
        w->used = 0;
        store_lock();
        for (int i = 0; i < w->busy; i++) {
            Job *job = w->active[i];
            if (job->state != ST_RUNNING) continue;
            store_requeue_locked(job);
            sched_add(job->num, job->prio, job->submitted);
            say("%s requeued, its worker left", job->id);
        }
        store_unlock();
    }
    close(fd);
    pthread_mutex_unlock(&lock);
    say("worker %d left", worker_id);
    dispatch();
}

static void serve_worker(int fd, const char *hello)
{
    char *end;
    long k = strtol(hello + 6, &end, 10);      /* after "HELLO " */
    if (*end != '\0' || k < 1 || k > MAX_K) {
        reply(fd, "ERR bad HELLO");
        close(fd);
        return;
    }

    pthread_mutex_lock(&lock);
    struct worker *w = add_worker(fd, (int)k);
    int worker_id = w ? w->id : -1;
    pthread_mutex_unlock(&lock);
    if (w == NULL) {
        reply(fd, "ERR too many workers");
        close(fd);
        return;
    }
    say("worker %d connected, K=%ld", worker_id, k);
    dispatch();

    char line[PROTO_MAX_LINE];
    while (proto_read_line(fd, line, sizeof line) == 1) {
        if (strncmp(line, "REPORT ", 7) != 0 ||
            handle_report(fd, worker_id, line + 7) == -1) {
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
        say("client connected");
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
    if (store_init() < 0) {
        perror("server: " STORE_JOURNAL);
        exit(1);
    }
    /* No threads exist yet, so the table cannot change during replay. */
    for (long n = 1; n <= store_max_num_locked(); n++) {
        Job *job = store_job_locked(n);
        if (job && job->state == ST_QUEUED && sched_add(n, job->prio, job->submitted) < 0) {
            perror("server: rebuild queue");
            exit(1);
        }
    }
    return sched_count();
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
    if (listen_fd < 0) {
        perror("server: listen");
        return 1;
    }
    say("listening on port %ld", port);
    say("policy: %s; %zu job(s) waiting from %s",
        sched_policy_name(), waiting, STORE_JOURNAL);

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
