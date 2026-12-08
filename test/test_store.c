/*
 * tests/test_store.c -- tests Durability & Recovery without server/worker/client.
 * A "crash" phase ends with kill -9 on itself; a "verify" phase is a new process
 * that must rebuild everything from jobs.log.
 *
 *
 * TODO ; cancel, output files, worker lost, timeout.
 *
 *   gcc -Wall -Wextra -pthread -Isrc -o test_store tests/test_store.c && ./test_store
 */
#include <stdio.h>
#include <signal.h>
#include <sys/wait.h>
#include "store.h"

#define CHECK(c) do { if (!(c)) { fprintf(stderr, "    FAIL line %d: %s\n", __LINE__, #c); _exit(1); } } while (0)

static void expect_status(const char *id, const char *want)
{
    char t[64] = "";
    CHECK(store_status(id, t, sizeof t) == 0);
    if (strcmp(t, want) != 0) fprintf(stderr, "    %s is '%s', wanted '%s'\n", id, t, want);
    CHECK(strcmp(t, want) == 0);
}

/* grading row 13: A done, B running, C queued, then kill -9
 * (no scheduler yet, so states are driven by hand with set_state) */
static void crash1(void)
{
    CHECK(store_init() == 0);
    Job *a = store_submit("echo a", 10, 0);
    Job *b = store_submit("sleep 4", 20, 0);
    Job *c = store_submit("echo c", 10, 0);
    CHECK(a && b && c && !strcmp(a->id, "T12-1") && !strcmp(c->id, "T12-3"));
    store_lock();
    CHECK(set_state(a, ST_RUNNING, 0) == 0);
    CHECK(set_state(a, ST_DONE, 0) == 0);
    CHECK(set_state(b, ST_RUNNING, 0) == 0);
    store_unlock();
    expect_status("T12-1", "DONE 0");
    expect_status("T12-2", "RUNNING");
    expect_status("T12-3", "QUEUED");
    raise(SIGKILL);
}
static void verify1(void)
{
    CHECK(store_init() == 0);
    expect_status("T12-1", "DONE 0");
    expect_status("T12-2", "QUEUED");
    expect_status("T12-3", "QUEUED");
    Job *d = store_submit("echo d", 10, 0);
    CHECK(d && !strcmp(d->id, "T12-4"));
    char t[32];
    CHECK(store_status("T12-99999", t, sizeof t) == -1);
    CHECK(store_status("garbage", t, sizeof t) == -1);
    raise(SIGKILL);
}

/* the server died in the middle of writing a line */
static void torn(void)
{
    int fd = open(STORE_JOURNAL, O_WRONLY | O_APPEND);
    CHECK(fd >= 0);
    CHECK(write(fd, "STATE T12-2 DO", 14) == 14);
    close(fd);
    _exit(0);
}
static void verify_torn(void)
{
    CHECK(store_init() == 0);
    expect_status("T12-2", "QUEUED");
    Job *e = store_submit("echo e", 10, 0);
    CHECK(e && !strcmp(e->id, "T12-5"));
    FILE *f = fopen(STORE_JOURNAL, "r");
    char line[JOURNAL_LINE];
    int bad = 0;
    while (fgets(line, sizeof line, f)) if (strstr(line, "DOSUBMIT") || strstr(line, "DOSTATE")) bad = 1;
    fclose(f);
    CHECK(!bad);
    raise(SIGKILL);
}

/* 8 threads submitting at once */
static void *hammer(void *arg)
{
    (void)arg;
    for (int i = 0; i < 50; i++) store_submit("echo hi", 10, 0);
    return NULL;
}
static void threads(void)
{
    CHECK(store_init() == 0);
    long before = store_next;
    pthread_t t[8];
    for (int i = 0; i < 8; i++) pthread_create(&t[i], NULL, hammer, NULL);
    for (int i = 0; i < 8; i++) pthread_join(t[i], NULL);
    CHECK(store_next == before + 400);
    for (long n = before; n < before + 400; n++) CHECK(store_jobs[n] != NULL);
    _exit(0);
}
static void verify_threads(void)
{
    CHECK(store_init() == 0);
    CHECK(store_next == 6 + 400);
    _exit(0);
}

static int failures = 0;
static void run(const char *name, void (*fn)(void), int expect_kill)
{
    pid_t p = fork();
    if (p == 0) { fn(); _exit(0); }
    int st;
    waitpid(p, &st, 0);
    int ok = expect_kill ? (WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL)
                         : (WIFEXITED(st) && WEXITSTATUS(st) == 0);
    printf("%s  %s\n", ok ? "PASS" : "FAIL", name);
    if (!ok) failures++;
}

int main(void)
{
    setvbuf(stdout, NULL, _IOLBF, 0);
    system("rm -rf " STORE_JOURNAL " " STORE_OUT_DIR);
    run("crash: A done, B running, C queued, kill -9",      crash1,        1);
    run("recovery: states, ids, unknown ids",                verify1,       1);
    run("crash: torn half-written last line",                torn,          0);
    run("recovery: torn line ignored, journal not glued",    verify_torn,   1);
    run("8 threads x 50 submits at once",                    threads,       0);
    run("recovery: 400 threaded submits all present",        verify_threads,0);
    printf("\n%s\n", failures ? "SOME TESTS FAILED" : "ALL STORE TESTS PASSED");
    return failures != 0;
}
