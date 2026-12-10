/* ./worker <server-host> <server-port> [K] */
#include "worker_job.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif

#define ID_SIZE 64

struct slot {
    struct slot *next;
    struct worker_job job;
    char id[ID_SIZE];
    char header[128];
    size_t header_len, sent;
};

struct worker {
    int fd, capacity, occupied;
    struct slot *slots, *sending;
    struct pollfd *pollfds;
    char line[4097];
    size_t used;
};

static volatile sig_atomic_t stopping;

/* A service may start with stdout closed. Reserve 0, 1 and 2 before socket()
   or pipe() can take those numbers and receive a log line or an unintended dup2. */
static int prepare_stdio(void)
{
    for (int fd = STDIN_FILENO; fd <= STDERR_FILENO; fd++) {
        if (fcntl(fd, F_GETFD) >= 0) continue;
        if (errno != EBADF ||
            open("/dev/null", fd == STDIN_FILENO ? O_RDONLY : O_WRONLY) < 0)
            return -1;
    }
    return 0;
}

static void on_term(int sig)
{
    (void)sig;
    stopping = 1;
}

static int positive_int(const char *s)
{
    if (*s < '0' || *s > '9') return 0;
    char *end;
    errno = 0;
    long n = strtol(s, &end, 10);
    return !errno && !*end && n > 0 && n <= INT_MAX ? (int)n : 0;
}

static int connect_server(const char *host, const char *port)
{
    struct addrinfo hints = {.ai_socktype = SOCK_STREAM}, *list;
    int err = getaddrinfo(host, port, &hints, &list);
    if (err) {
        fprintf(stderr, "worker: %s\n", gai_strerror(err));
        return -1;
    }
    int fd = -1;
    for (struct addrinfo *a = list; a && !stopping; a = a->ai_next) {
        fd = socket(a->ai_family, a->ai_socktype, a->ai_protocol);
        if (fd < 0) continue;
        if (fcntl(fd, F_SETFD, FD_CLOEXEC) == 0 &&
            connect(fd, a->ai_addr, a->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(list);
    return fd;
}

static void release_slot(struct worker *w, struct slot *slot)
{
    struct slot **link = &w->slots;
    while (*link != slot) link = &(*link)->next;
    *link = slot->next;
    if (w->sending == slot) w->sending = NULL;
    if (slot->job.output_fd >= 0) close(slot->job.output_fd);
    free(slot);
    w->occupied--;
}

/* Observe the dead leader before reaping: its PID still reserves the group ID.
   Stop leftover background commands, then take the actual waitpid status. */
static int collect_children(struct worker *w)
{
    for (;;) {
        siginfo_t info = {0};
        if (waitid(P_ALL, 0, &info, WEXITED | WNOHANG | WNOWAIT) < 0) {
            if (errno == EINTR) continue;
            return errno == ECHILD ? 0 : -1;
        }
        if (!info.si_pid) return 0;

        struct slot *s = w->slots;
        while (s && s->job.pid != info.si_pid) s = s->next;
        if (s) kill(-info.si_pid, SIGKILL);
        int st;
        pid_t pid;
        do { pid = waitpid(info.si_pid, &st, 0); } while (pid < 0 && errno == EINTR);
        if (pid < 0) return -1;
        if (!s) continue;             /* adopted grandchild, no separate REPORT */

        job_finished(&s->job, st);
        if (s->job.output_fd >= 0) {
            if (job_drain(&s->job) < 0) return -1;
            if (s->job.output_fd >= 0) {
                close(s->job.output_fd);
                s->job.output_fd = -1;
            }
        }
        s->header_len = (size_t)snprintf(s->header, sizeof s->header,
            "REPORT %s %s %zu\n", s->id, s->job.state, s->job.length);
    }
}

/* A report occupies its slot through the last output byte. A single writer
   keeps another job's header from landing in the middle of its binary body. */
static int send_report(struct worker *w)
{
    struct slot *s = w->sending;
    const void *data;
    size_t len;
    if (s->sent < s->header_len) {
        data = s->header + s->sent;
        len = s->header_len - s->sent;
    } else {
        size_t off = s->sent - s->header_len;
        data = s->job.output + off;
        len = s->job.length - off;
    }
    ssize_t n = send(w->fd, data, len, 0);
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) return 0;
    if (n <= 0) return -1;
    s->sent += (size_t)n;
    if (s->sent == s->header_len + s->job.length) release_slot(w, s);
    return 0;
}

static int dispatch(struct worker *w, char *line)
{
    /* Consume due exits first. A late KILL for an already reported ID is OK. */
    if (collect_children(w) < 0) return -1;
    int run = strncmp(line, "RUN ", 4) == 0;
    if (!run && strncmp(line, "KILL ", 5) != 0) goto bad;
    char *id = line + (run ? 4 : 5);
    char *seconds = strchr(id, ' ');
    if (run && seconds) *seconds++ = '\0';
    if (!*id || strlen(id) >= ID_SIZE || strpbrk(id, " \t\r"))
        goto bad;

    struct slot **link = &w->slots;
    while (*link && strcmp((*link)->id, id)) link = &(*link)->next;
    struct slot *s = *link;
    if (!run) return s ? job_stop(&s->job, CANCEL) : 0;
    if (!seconds || s || w->occupied >= w->capacity) goto bad;
    char *command = strchr(seconds, ' ');
    if (!command || !command[1]) goto bad;
    *command++ = '\0';
    int timeout = positive_int(seconds);
    if (!timeout) goto bad;

    s = calloc(1, sizeof *s);
    if (!s) return -1;
    if (job_start(&s->job, command, timeout) < 0) {
        free(s);
        return -1;
    }
    strcpy(s->id, id);
    *link = s;
    w->occupied++;
    return 0;

bad:
    errno = EPROTO;
    return -1;
}

/* Returns 1 for orderly EOF, -1 on error, or 0 for more input. */
static int receive_commands(struct worker *w)
{
    char buf[4096];
    ssize_t n = recv(w->fd, buf, sizeof buf, 0);
    if (!n) return 1;
    if (n < 0)
        return errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK ? 0 : -1;
    for (ssize_t i = 0; i < n && !stopping; i++) {
        if (buf[i] == '\n') {
            w->line[w->used] = '\0';
            w->used = 0;
            if (dispatch(w, w->line) < 0) return -1;
        } else if (!buf[i] || w->used == sizeof w->line - 1) {
            errno = EPROTO;
            return -1;
        } else {
            w->line[w->used++] = buf[i];
        }
    }
    return 0;
}

static int run_worker(struct worker *w)
{
    int64_t shutdown_end = 0;
    for (;;) {
        if (collect_children(w) < 0) return -1;
        int64_t now = monotonic_ms();
        if (stopping && !shutdown_end) shutdown_end = now + 1400;
        if (shutdown_end && (!w->slots || now >= shutdown_end)) return 0;

        /* Recheck even with a silent socket: a child can close its pipes before
           it exits. The bounded poll also covers signals just before poll(). */
        int delay = 50;
        nfds_t count = 1;
        for (struct slot *s = w->slots; s; s = s->next) {
            struct worker_job *j = &s->job;
            if (j->pid && (stopping || now >= j->deadline_ms)) {
                if (job_stop(j, stopping ? SHUTDOWN : TIMEOUT) < 0) return -1;
            } else if (j->pid && j->deadline_ms - now < delay) {
                delay = (int)(j->deadline_ms - now);
            }
            if (j->output_fd >= 0)
                w->pollfds[count++] = (struct pollfd){.fd = j->output_fd, .events = POLLIN};
            if (s->header_len && !w->sending) w->sending = s;
        }
        w->pollfds[0] = (struct pollfd){.fd = w->fd,
            .events = (stopping ? 0 : POLLIN) | (w->sending ? POLLOUT : 0)};
        int ready = poll(w->pollfds, count, delay);
        if (ready < 0 && errno == EINTR) continue;
        if (ready < 0) return -1;
        if (!ready) continue;

        /* Consume the pipe events before RUN or REPORT can change the list. */
        nfds_t i = 1;
        for (struct slot *s = w->slots; s; s = s->next) {
            if (s->job.output_fd >= 0 && w->pollfds[i++].revents &&
                job_drain(&s->job) < 0) return -1;
        }
        short events = w->pollfds[0].revents;
        if ((events & POLLOUT) && send_report(w) < 0) return -1;
        if ((events & POLLIN) && !stopping) {
            int rc = receive_commands(w);
            if (rc != 0) return rc < 0 ? -1 : 0;
        }
        if (events & (POLLHUP | POLLERR | POLLNVAL)) return 0;
    }
}

/* Also runs on EOF/protocol errors, when no final report can be delivered. */
static void cleanup_jobs(struct worker *w)
{
    for (struct slot *s = w->slots; s; s = s->next)
        if (s->job.pid) kill(-s->job.pid, SIGKILL);
    while (w->slots) {
        pid_t pid = w->slots->job.pid;
        if (pid)
            while (waitpid(pid, NULL, 0) < 0 && errno == EINTR) {}
        release_slot(w, w->slots);
    }
#ifdef __linux__
    /* Adopted group members can become waitable just after their leader. */
    int64_t until = monotonic_ms() + 150;
    while (monotonic_ms() < until) {
        pid_t pid = waitpid(-1, NULL, WNOHANG);
        if (pid < 0 && errno == ECHILD) break;
        if (!pid) poll(NULL, 0, 1);
    }
#endif
}

int main(int argc, char **argv)
{
    struct worker w = {0};
    int port = argc >= 3 ? positive_int(argv[2]) : 0;
    w.capacity = argc == 4 ? positive_int(argv[3]) : 1;
    if (argc > 4 || !port || port > 65535 || !w.capacity) {
        fprintf(stderr, "usage: worker <server-host> <server-port> [K]\n");
        return 1;
    }
    if (prepare_stdio() < 0) { perror("worker: standard streams"); return 1; }
    struct sigaction action = {.sa_handler = on_term};
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGTERM, &action, NULL) < 0 || sigaction(SIGINT, &action, NULL) < 0 ||
        signal(SIGPIPE, SIG_IGN) == SIG_ERR || signal(SIGCHLD, SIG_DFL) == SIG_ERR) {
        perror("worker: signal setup");
        return 1;
    }
#ifdef __linux__
    /* Reap grandchildren orphaned when their shell and its group are killed. */
    if (prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) < 0) {
        perror("worker: subreaper");
        return 1;
    }
#endif
    w.pollfds = calloc((size_t)w.capacity + 1, sizeof *w.pollfds);
    if (!w.pollfds) { perror("worker: slots"); return 1; }
    w.fd = connect_server(argv[1], argv[2]);
    if (w.fd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        free(w.pollfds);
        return stopping ? 0 : 1;
    }
    int rc = -1;
    if (dprintf(w.fd, "HELLO %d\n", w.capacity) > 0 &&
        fcntl(w.fd, F_SETFL, O_NONBLOCK) == 0) {
        printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], w.capacity);
        fflush(stdout);
        rc = run_worker(&w);
    }
    if (rc < 0) perror("worker: session");
    close(w.fd);
    cleanup_jobs(&w);
    free(w.pollfds);
    return rc < 0 && !stopping ? 1 : 0;
}
