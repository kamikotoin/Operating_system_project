/* client.c - SOC 3010 Term Project. One request, one answer, exit.
 *
 *   ./client <host> <port> submit "<command>" <timeout> [priority]
 *   ./client <host> <port> status <id>
 *   ./client <host> <port> cancel <id>
 *   ./client <host> <port> fetch  <id>
 *
 * Protocol: see PROTOCOL.md.
 * Exit codes: 0 ok | 1 already finished / not finished | 2 unknown id
 *             3 cannot connect | 4 usage error or broken connection
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <signal.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netdb.h>

#define MAX_CMD   3900          /* journal line limit is 4095 incl. "SUBMIT Txx-n t p " */
#define LINE_MAX_ 4096

/* ---------- robust I/O: one write/read is not one message ---------- */

static int write_all(int fd, const char *buf, size_t n)
{
    while (n > 0) {
        ssize_t w = write(fd, buf, n);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        buf += w;
        n -= (size_t)w;
    }
    return 0;
}

/* buffered reader on the socket */
struct rd {
    int fd;
    char buf[8192];
    size_t pos, len;
};

static int rd_fill(struct rd *r)
{
    ssize_t n;
    do {
        n = read(r->fd, r->buf, sizeof r->buf);
    } while (n < 0 && errno == EINTR);
    if (n <= 0)
        return -1;                      /* error or EOF */
    r->pos = 0;
    r->len = (size_t)n;
    return 0;
}

/* read one line (without '\n'). 0 = ok, -1 = EOF/error before '\n'
 * (the server died half way through the answer). */
static int read_line(struct rd *r, char *out, size_t size)
{
    size_t n = 0;
    for (;;) {
        if (r->pos == r->len && rd_fill(r) < 0)
            return -1;
        char c = r->buf[r->pos++];
        if (c == '\n') {
            out[n] = '\0';
            return 0;
        }
        if (n < size - 1)
            out[n++] = c;
    }
}

/* copy exactly len bytes of the answer to stdout. 0 ok, -1 truncated. */
static int copy_exact(struct rd *r, unsigned long len)
{
    while (len > 0) {
        if (r->pos == r->len && rd_fill(r) < 0)
            return -1;
        size_t avail = r->len - r->pos;
        size_t take = avail < len ? avail : (size_t)len;
        if (write_all(STDOUT_FILENO, r->buf + r->pos, take) < 0)
            return -1;
        r->pos += take;
        len -= take;
    }
    return 0;
}

/* ---------- connection ---------- */

static int connect_to(const char *host, const char *port)
{
    struct addrinfo hints, *res, *p;
    int fd = -1;

    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port, &hints, &res) != 0)
        return -1;
    for (p = res; p; p = p->ai_next) {
        fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd < 0)
            continue;
        if (connect(fd, p->ai_addr, p->ai_addrlen) == 0)
            break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;
}

static int usage(void)
{
    fprintf(stderr,
        "usage: client <host> <port> submit \"<command>\" <timeout> [priority]\n"
        "       client <host> <port> status|cancel|fetch <id>\n");
    return 4;
}

static int is_number(const char *s, long lo, long hi, long *out)
{
    char *end;
    long v;
    if (*s == '\0')
        return 0;
    errno = 0;
    v = strtol(s, &end, 10);
    if (errno || *end != '\0' || v < lo || v > hi)
        return 0;
    *out = v;
    return 1;
}

/* an id is a single word: no spaces, no newline */
static int valid_id(const char *s)
{
    return *s != '\0' && strlen(s) < 64 && strpbrk(s, " \t\r\n") == NULL;
}

int main(int argc, char **argv)
{
    char req[LINE_MAX_ + 64];
    char line[LINE_MAX_];
    const char *verb;
    int fd, reqlen;
    struct rd r;

    signal(SIGPIPE, SIG_IGN);           /* a dead server must not kill us silently */

    if (argc < 4)
        return usage();
    verb = argv[3];

    /* ---- build the request, validate before connecting ---- */
    if (strcmp(verb, "submit") == 0) {
        long timeout, prio = 0;
        if (argc < 6 || argc > 7)
            return usage();
        if (!is_number(argv[5], 1, 1000000, &timeout)) {
            fprintf(stderr, "client: timeout must be a whole number of seconds >= 1\n");
            return 4;
        }
        if (argc == 7 && !is_number(argv[6], 0, 9, &prio)) {
            fprintf(stderr, "client: priority must be 0..9\n");
            return 4;
        }
        if (argv[4][0] == '\0' || strlen(argv[4]) > MAX_CMD ||
            strchr(argv[4], '\n') != NULL) {
            fprintf(stderr, "client: command is empty, too long or has a newline\n");
            return 4;
        }
        reqlen = snprintf(req, sizeof req, "SUBMIT %ld %ld %s\n",
                          timeout, prio, argv[4]);
    } else if (strcmp(verb, "status") == 0 || strcmp(verb, "cancel") == 0 ||
               strcmp(verb, "fetch") == 0) {
        if (argc != 5)
            return usage();
        if (!valid_id(argv[4])) {
            fprintf(stderr, "client: bad id\n");
            return 4;
        }
        reqlen = snprintf(req, sizeof req, "%s %s\n",
                          strcmp(verb, "status") == 0 ? "STATUS" :
                          strcmp(verb, "cancel") == 0 ? "CANCEL" : "FETCH",
                          argv[4]);
    } else {
        return usage();
    }

    /* ---- connect ---- */
    fd = connect_to(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }

    /* ---- send, receive ---- */
    if (write_all(fd, req, (size_t)reqlen) < 0) {
        fprintf(stderr, "client: connection lost while sending\n");
        return 4;
    }
    memset(&r, 0, sizeof r);
    r.fd = fd;
    if (read_line(&r, line, sizeof line) < 0) {
        fprintf(stderr, "client: server closed the connection without a full answer\n");
        return 4;
    }

    /* ---- interpret the first word of the answer ---- */
    {
        char *arg = strchr(line, ' ');
        if (arg) *arg++ = '\0'; else arg = line + strlen(line);

        if (strcmp(line, "ID") == 0) {                 /* submit */
            printf("%s\n", arg);
            return 0;
        }
        if (strcmp(line, "STATE") == 0) {              /* status: "<id> <state...>" */
            printf("%s\n", arg);
            return 0;
        }
        if (strcmp(line, "CANCELLED") == 0) {          /* cancel ok */
            printf("%s CANCELLED\n", arg);
            return 0;
        }
        if (strcmp(line, "FINISHED") == 0) {           /* cancel too late */
            printf("%s ALREADY FINISHED\n", arg);
            return 1;
        }
        if (strcmp(line, "DATA") == 0) {               /* fetch: DATA <len>\n<bytes> */
            long len;
            if (!is_number(arg, 0, 2000000000L, &len)) {
                fprintf(stderr, "client: bad DATA length from server\n");
                return 4;
            }
            if (copy_exact(&r, (unsigned long)len) < 0) {
                fprintf(stderr, "client: output truncated, connection lost\n");
                return 4;
            }
            return 0;
        }
        if (strcmp(line, "NOTFINISHED") == 0) {        /* fetch too early */
            fprintf(stderr, "%s NOT FINISHED\n", arg);
            return 1;
        }
        if (strcmp(line, "UNKNOWN") == 0) {
            printf("%s UNKNOWN\n", arg);
            return 2;
        }
        if (strcmp(line, "ERR") == 0) {
            fprintf(stderr, "client: server error: %s\n", arg);
            return 4;
        }
        fprintf(stderr, "client: unexpected answer: %s\n", line);
        return 4;
    }
}
