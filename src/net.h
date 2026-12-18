#ifndef TEAM12_NET_H
#define TEAM12_NET_H

#include <arpa/inet.h>
#include <errno.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define PROTO_MAX_LINE 4096
#define PROTO_MAX_ID 63

static int server_listen(int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int one = 1;
    struct sockaddr_in addr = {
        .sin_family = AF_INET, .sin_port = htons(port),
        .sin_addr.s_addr = htonl(INADDR_ANY)
    };
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one) == 0 &&
        bind(fd, (struct sockaddr *)&addr, sizeof addr) == 0 && listen(fd, 128) == 0)
        return fd;
    int saved = errno;
    close(fd);
    errno = saved;
    return -1;
}

static int send_all(int fd, const char *data, size_t len)
{
    while (len) {
        ssize_t n = send(fd, data, len, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        data += n;
        len -= (size_t)n;
    }
    return 0;
}

static int send_line(int fd, const char *line)
{
    size_t len = strlen(line);
    char frame[PROTO_MAX_LINE + 1];
    if (len >= sizeof frame) return -1;
    memcpy(frame, line, len);
    frame[len] = '\n';
    return send_all(fd, frame, len + 1);
}

static int recv_exact(int fd, char *data, size_t len)
{
    while (len) {
        ssize_t n = recv(fd, data, len, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        data += n;
        len -= (size_t)n;
    }
    return 0;
}

/* Stop exactly at the newline. A binary REPORT body can follow in the same packet. */
static int proto_read_line(int fd, char *line, size_t size)
{
    for (size_t i = 0; i < size; i++) {
        if (recv_exact(fd, line + i, 1) < 0 || !line[i]) return -1;
        if (line[i] == '\n') {
            line[i] = '\0';
            return 1;
        }
    }
    return -1;
}

#endif
