/*
 * server.c - the job runner's server (Team 2). Day 1: the skeleton.
 *
 *     ./server <port>
 *
 * Today:
 *   - listen, print "server: listening on port <port>";
 *   - our own accept loop (net.h's server_accept() exits the whole program
 *     on any error; ours retries on EINTR);
 *   - one thread per connection, so a silent client never blocks others;
 *   - first line "HELLO <K>": a worker; we remember its K free slots;
 *   - SUBMIT: a new job in Ali's job table (it journals the SUBMIT line
 *     first), into the queue, answer the id;
 *   - STATUS: the job's state line, or "<id> UNKNOWN".
 * Day 2 adds dispatch (RUN to a free slot), RESULT, FETCH and CANCEL.
 *
 * Locking. One mutex, `lock`, protects the worker table and the scheduler
 * queue together. Lock order: `lock` first, then jobs.c's own mutex.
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
#define SILENT_CLIENT_S 30                      /* a client that never speaks */

struct worker {
    int used;
    int id;          /* 1, 2, 3, ... never reused */
    int fd;
    int slots;       /* K from its HELLO */
    int busy;        /* jobs we gave it (from Day 2 on) */
};

static struct worker   workers[MAX_WORKERS];
static int             next_worker_id = 1;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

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
/* Call with `lock` held. */

static struct worker *find_worker(int id)
{
    for (int i = 0; i < MAX_WORKERS; i++)
        if (workers[i].used && workers[i].id == id)
            return &workers[i];
    return NULL;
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
    sched_add(number, priority, job.submitted_at);
    pthread_mutex_unlock(&lock);

    reply(fd, "T%d-%d", TEAM, number);
    say("job T2-%d accepted (timeout %d, priority %d): %s",
        number, timeout, priority, args);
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

static void handle_request(int fd, char *line)
{
    if (strncmp(line, "SUBMIT ", 7) == 0)
        handle_submit(fd, line + 7);
    else if (strncmp(line, "STATUS ", 7) != 0)
        reply(fd, "ERROR 400 unknown request");    /* FETCH, CANCEL: Day 2 */
    else if (!id_is_well_formed(line + 7))
        reply(fd, "ERROR 400 bad id");
    else
        handle_status(fd, line + 7);
}

/* --------------------------------------------------------- worker side */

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

    /* Day 1: nothing is sent to workers yet; just read until it leaves. */
    char line[PROTO_MAX_LINE];
    while (proto_read_line(fd, line, sizeof line) == 1)
        say("worker %d: %s", worker_id, line);

    pthread_mutex_lock(&lock);
    w = find_worker(worker_id);
    if (w != NULL)
        w->used = 0;
    close(fd);
    pthread_mutex_unlock(&lock);
    say("worker %d left", worker_id);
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

/* Part 2 order: rebuild the table from jobs.log, then open it for new
 * lines, then put the waiting jobs in the queue. Returns the number queued. */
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
    if (jobs_list_queued(&numbers, &n)) {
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

    size_t waiting = recover();

    int listen_fd = server_listen((int)port);   /* SO_REUSEADDR: restart at once */
    say("listening on port %ld", port);
    say("policy: %s; %zu job(s) waiting from %s",
        sched_policy_name(), waiting, JOURNAL_PATH);

    pthread_attr_t detached;
    pthread_attr_init(&detached);
    pthread_attr_setdetachstate(&detached, PTHREAD_CREATE_DETACHED);

    for (;;) {
        /* Not server_accept(): that one exits the program on any error. */
        int fd = accept(listen_fd, NULL, NULL);
        if (fd == -1) {
            if (errno != EINTR && errno != ECONNABORTED)
                perror("server: accept");
            continue;
        }
        pthread_t t;
        if (pthread_create(&t, &detached, connection, (void *)(intptr_t)fd) != 0)
            close(fd);
    }
}
