/*
 * tests/test_store.c -- tests Durability & Recovery without server/worker/client.
 * A "crash" phase ends with kill -9 on itself; a "verify" phase is a new process
 * that must rebuild everything from jobs.log.
 *
 * COMMIT 2 (complete): adds output files, cancel, timeout, worker lost.
 *
 *   make test_store && ./test_store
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

static void expect_output(const char *id, const char *want)
{
    char *b; size_t n;
    CHECK(store_load_output(id, &b, &n) == 0);
    CHECK(n == strlen(want) && memcmp(b, want, n) == 0);
    free(b);
}

/* grading row 13: A done, B running, C queued, then kill -9 */
static void crash1(void)
{
    CHECK(store_init() == 0);
    Job *a = store_submit("echo a", 10, 0);
    Job *b = store_submit("sleep 4", 20, 0);
    Job *c = store_submit("echo c", 10, 0);
    CHECK(a && b && c && !strcmp(a->id, "T12-1") && !strcmp(c->id, "T12-3"));
    store_lock();
    CHECK(store_mark_running_locked(a, 1) == 0);
    store_unlock();
    CHECK(store_finish(a->id, ST_DONE, 0, "a", 1) == 0);
    store_lock();
    CHECK(store_mark_running_locked(b, 1) == 0);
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
    expect_output("T12-1", "a");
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

static void crash2(void)
{
    CHECK(store_init() == 0);
    Job *x = store_submit("sleep 9", 20, 0);
    Job *y = store_submit("sleep 9", 20, 0);
    Job *z = store_submit("sleep 9", 20, 0);
    Job *t = store_submit("sleep 100", 2, 0);
    Job *r = store_submit("sleep 9", 20, 0);
    CHECK(x && y && z && t && r);
    store_lock();
    CHECK(store_mark_running_locked(y, 7) == 0);
    CHECK(store_mark_running_locked(z, 8) == 0);
    CHECK(store_mark_running_locked(t, 8) == 0);
    CHECK(store_mark_running_locked(r, 8) == 0);
    store_unlock();

    JobState prev; int w;
    CHECK(store_cancel(x->id, &prev, &w) == 0 && prev == ST_QUEUED);
    CHECK(store_cancel(r->id, &prev, &w) == 0 && prev == ST_RUNNING && w == 8);
    CHECK(store_cancel(x->id, &prev, &w) == 1);
    CHECK(store_cancel("T12-424242", &prev, &w) == 2);
    CHECK(store_worker_lost(7) == 1);
    CHECK(store_finish(t->id, ST_KILLED_TIMEOUT, 0, "partial", 7) == 0);

    CHECK(store_finish(r->id, ST_CANCELLED, 0, "x", 1) == 1);
    char *b; size_t n;
    CHECK(store_load_output(z->id, &b, &n) == -2);
    raise(SIGKILL);
}
static void verify2(void)
{
    CHECK(store_init() == 0);
    expect_status("T12-6", "CANCELLED");
    expect_status("T12-7", "KILLED SIGNAL 9");
    expect_status("T12-8", "QUEUED");
    expect_status("T12-9", "KILLED TIMEOUT");
    expect_status("T12-10", "CANCELLED");
    expect_output("T12-9", "partial");
    char *b; size_t n;
    CHECK(store_load_output("T12-6", &b, &n) == 0 && n == 0);
    free(b);
    _exit(0);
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
    CHECK(store_next == 11 + 400);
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
    run("recovery: states, ids, output, unknown ids",        verify1,       1);
    run("crash: torn half-written last line",                torn,          0);
    run("recovery: torn line ignored, journal not glued",    verify_torn,   1);
    run("crash: cancel / timeout / worker lost, kill -9",    crash2,        1);
    run("recovery: all final states + RUNNING->QUEUED",      verify2,       0);
    run("8 threads x 50 submits at once",                    threads,       0);
    run("recovery: 400 threaded submits all present",        verify_threads,0);
    printf("\n%s\n", failures ? "SOME TESTS FAILED" : "ALL STORE TESTS PASSED");
    return failures != 0;
}
