/* A loopback scheduler for the worker component. Run from the project root. */
#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <glob.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static int peer = -1;
static FILE *reports;
static pid_t worker, descendant;
static char tempdir[] = "/tmp/test-worker-XXXXXX";
static char pidfile[128];

static void fail(const char *what)
{
    fprintf(stderr, "FAIL: %s\n", what);
    exit(1);
}

static double now(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

static void close_peer(void)
{
    if (reports) { fclose(reports); reports = NULL; }
    if (peer >= 0) { close(peer); peer = -1; }
}

static void cleanup(void)
{
    close_peer();
    if (descendant > 0) kill(descendant, SIGKILL);
    if (worker > 0) {
        kill(worker, SIGTERM);
        usleep(100000);
        kill(worker, SIGKILL);
        waitpid(worker, NULL, 0);
    }
    unlink(pidfile);
    rmdir(tempdir);
}

static void start_worker(const char *slots, int supervised)
{
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in addr = {.sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    socklen_t len = sizeof addr;
    if (listener < 0 || bind(listener, (struct sockaddr *)&addr, len) < 0 ||
        listen(listener, 1) < 0 || getsockname(listener, (struct sockaddr *)&addr, &len) < 0)
        fail("listen on loopback");
    char port[16];
    snprintf(port, sizeof port, "%u", ntohs(addr.sin_port));
    worker = fork();
    if (worker < 0) fail("fork worker");
    if (worker == 0) {
        close(listener);
        signal(SIGPIPE, SIG_DFL);
        if (supervised) {
            close(STDOUT_FILENO);
            signal(SIGCHLD, SIG_IGN);
        }
        execl("./worker", "worker", "127.0.0.1", port, slots, (char *)NULL);
        _exit(127);
    }
    struct pollfd p = {.fd = listener, .events = POLLIN};
    if (poll(&p, 1, 4000) <= 0) fail("worker did not connect");
    peer = accept(listener, NULL, NULL);
    close(listener);
    if (peer < 0) fail("accept worker");
    struct timeval timeout = {.tv_sec = 5};
    if (setsockopt(peer, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout) < 0)
        fail("set report timeout");
    int reader = dup(peer);
    if (reader < 0 || !(reports = fdopen(reader, "r"))) fail("open report stream");
    char line[128], expected[64];
    snprintf(expected, sizeof expected, "HELLO %s\n", slots ? slots : "1");
    if (!fgets(line, sizeof line, reports) || strcmp(line, expected))
        fail("slot advertisement");
}

/* Verify the entire frame, including NUL bytes and an absent final newline. */
static void expect_report(const char *id, const char *state, const void *data, size_t len)
{
    char line[128] = "", expected[128];
    snprintf(expected, sizeof expected, "REPORT %s %s %zu\n", id, state, len);
    if (!fgets(line, sizeof line, reports) || strcmp(line, expected)) {
        fprintf(stderr, "expected %sgot %s\n", expected, line);
        fail("REPORT header");
    }
    unsigned char buf[65536];
    if (len && (len > sizeof buf || fread(buf, 1, len, reports) != len ||
                memcmp(buf, data, len))) fail("REPORT body");
}

static void start_tree(const char *id, int timeout)
{
    unlink(pidfile);
    /* The PID file is written only after the shell has emitted its output
       and forked a long-lived grandchild of the worker. */
    if (dprintf(peer, "RUN %s %d printf started; sleep 20 & echo $! > %s; wait\n",
                id, timeout, pidfile) < 0) fail("send RUN");
    double deadline = now() + 3;
    while (now() < deadline) {
        FILE *f = fopen(pidfile, "r");
        if (f) {
            long pid = 0;
            int ok = fscanf(f, "%ld", &pid);
            fclose(f);
            if (ok == 1 && pid > 1) { descendant = (pid_t)pid; return; }
        }
        usleep(10000);
    }
    fail("job did not start its descendant");
}

static void expect_tree_gone(void)
{
    double deadline = now() + 1;
    while (kill(descendant, 0) == 0 && now() < deadline) usleep(10000);
    if (kill(descendant, 0) == 0 || errno != ESRCH) fail("job left a descendant behind");
    descendant = 0;
}

static void terminate_worker(int connected)
{
    if (kill(worker, SIGTERM) < 0 && (connected || errno != ESRCH)) fail("send SIGTERM");
    double deadline = now() + 2;
    int status;
    pid_t got;
    while ((got = waitpid(worker, &status, WNOHANG)) == 0 && now() < deadline)
        usleep(10000);
    if (got != worker) fail("worker did not exit within two seconds");
    worker = 0;
    if (!WIFEXITED(status) || (connected && WEXITSTATUS(status) != 0))
        fail("unclean SIGTERM exit");
}

#ifdef __linux__
static int fd_count(void)
{
    char path[64];
    snprintf(path, sizeof path, "/proc/%ld/fd", (long)worker);
    DIR *d = opendir(path);
    if (!d) fail("read worker fd directory");
    int count = 0;
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL)
        if (ent->d_name[0] != '.') count++;
    closedir(d);
    return count;
}

static void expect_no_children(void)
{
    char pattern[80];
    snprintf(pattern, sizeof pattern, "/proc/%ld/task/*/children", (long)worker);
    glob_t files;
    if (glob(pattern, 0, NULL, &files) != 0) fail("inspect worker threads");
    for (size_t i = 0; i < files.gl_pathc; i++) {
        FILE *f = fopen(files.gl_pathv[i], "r");
        if (!f && errno == ENOENT) continue;   /* thread just exited */
        if (!f) fail("read worker children");
        long child;
        if (fscanf(f, "%ld", &child) == 1) fail("idle worker has unreaped children");
        fclose(f);
    }
    globfree(&files);
}
#endif

int main(void)
{
    if (!mkdtemp(tempdir)) fail("create fixture directory");
    snprintf(pidfile, sizeof pidfile, "%s/child", tempdir);
    atexit(cleanup);
    signal(SIGPIPE, SIG_IGN);
    start_worker(NULL, 0);
    dprintf(peer, "RU");
    usleep(30000);
    dprintf(peer, "N T12-1 5 printf 'A\\000B'; printf last >&2; exit 3\n");
    expect_report("T12-1", "DONE 3", "A\0Blast", 7);
    dprintf(peer, "RUN T12-2 5 kill -TERM $$\n");
    expect_report("T12-2", "KILLED SIGNAL 15", NULL, 0);
    static const unsigned char prefix[65536] = {'X'};
    dprintf(peer, "RUN T12-3 5 printf X && dd if=/dev/zero bs=1024 count=512 2>/dev/null\n");
    expect_report("T12-3", "DONE 0", prefix, sizeof prefix);
    puts("PASS shell exit, signal, merged binary output, 64 KiB capture limit");

    double before = now();
    start_tree("T12-4", 1);
    expect_report("T12-4", "KILLED TIMEOUT", "started", 7);
    if (now() - before < 0.9 || now() - before > 3) fail("one-second wall clock limit");
    expect_tree_gone();
    puts("PASS timeout stops the process group and preserves partial output");
    dprintf(peer, "RUN T12-5 5 exit 137\n");
    expect_report("T12-5", "DONE 137", NULL, 0);

#ifdef __linux__
    int baseline = fd_count();
#endif
    for (int n = 10; n < 110; n++) {
        char id[16];
        snprintf(id, sizeof id, "T12-%d", n);
        dprintf(peer, "RUN %s 5 echo hi\n", id);
        expect_report(id, "DONE 0", "hi\n", 3);
    }
#ifdef __linux__
    expect_no_children();
    if (fd_count() != baseline) fail("descriptor count changed after 100 jobs");
    printf("PASS 100 jobs, no children, %d descriptors before and after\n", baseline);
#else
    puts("PASS 100 jobs (descriptor and idle-child counts require Linux /proc)");
#endif
    terminate_worker(1);
    close_peer();

    start_worker("2", 0);
    start_tree("T12-110", 10);
    dprintf(peer, "RUN T12-111 5 printf quick\n");
    expect_report("T12-111", "DONE 0", "quick", 5);
    dprintf(peer, "KILL T12-110\n");
    expect_report("T12-110", "CANCELLED", "started", 7);
    expect_tree_gone();
    puts("PASS second slot finishes while first runs; KILL cancels the first group");

    start_tree("T12-112", 10);
    terminate_worker(1);
    expect_report("T12-112", "KILLED SIGNAL 9", "started", 7);
    expect_tree_gone();
    close_peer();

    start_worker(NULL, 1);
    dprintf(peer, "RUN T12-113 5 printf supervised\n");
    expect_report("T12-113", "DONE 0", "supervised", 10);
    puts("PASS closed stdout and inherited SIGCHLD ignore");
    start_tree("T12-114", 10);
    close_peer();
    terminate_worker(0);
    expect_tree_gone();
    puts("PASS SIGTERM with a connected or disconnected server");
    return 0;
}
