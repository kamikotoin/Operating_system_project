#include "worker_job.h"

#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

int64_t monotonic_ms(void)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

static void exec_job(int pipefd[2], const char *command)
{
    close(pipefd[0]);
    if (setpgid(0, 0) < 0 ||
        dup2(pipefd[1], STDOUT_FILENO) < 0 ||
        dup2(pipefd[1], STDERR_FILENO) < 0)
        _exit(126);
    close(pipefd[1]);
    int input = open("/dev/null", O_RDONLY);
    if (input < 0 || dup2(input, STDIN_FILENO) < 0)
        _exit(126);
    if (input != STDIN_FILENO) close(input);

    /* Jobs should see normal shell signal behaviour, including broken pipes. */
    signal(SIGPIPE, SIG_DFL);
    signal(SIGTERM, SIG_DFL);
    signal(SIGINT, SIG_DFL);
    execl("/bin/sh", "sh", "-c", command, (char *)NULL);
    perror("worker: exec /bin/sh");
    _exit(127);
}

int job_start(struct worker_job *job, const char *command, int timeout)
{
    int pipefd[2];
    if (pipe(pipefd) < 0) return -1;
    /* Only the worker's read end is nonblocking. Other jobs must not inherit it. */
    if (fcntl(pipefd[0], F_SETFD, FD_CLOEXEC) < 0 ||
        fcntl(pipefd[0], F_SETFL, O_NONBLOCK) < 0)
        goto fail;
    job->deadline_ms = monotonic_ms() + (int64_t)timeout * 1000;
    pid_t pid = fork();
    if (pid < 0) goto fail;
    if (pid == 0) exec_job(pipefd, command);

    /* Set the group on both sides of fork so even an immediate KILL reaches it.
       EACCES means the child already set its group and entered exec. */
    if (setpgid(pid, pid) < 0 && errno != EACCES && errno != ESRCH) {
        int saved = errno;
        kill(pid, SIGKILL);
        while (waitpid(pid, NULL, 0) < 0 && errno == EINTR) {}
        errno = saved;
        goto fail;
    }
    close(pipefd[1]);
    job->pid = pid;
    job->output_fd = pipefd[0];
    job->reason = NATURAL;
    job->length = 0;
    job->state[0] = '\0';
    return 0;

fail: {
        int saved = errno;
        close(pipefd[0]);
        close(pipefd[1]);
        errno = saved;
        return -1;
    }
}

/* Read at most one output limit per turn, even if a noisy job never stops
   writing. Discard overflow so the child never blocks on a full pipe. */
int job_drain(struct worker_job *job)
{
    unsigned char buf[8192];
    for (size_t read_this_turn = 0; read_this_turn < OUTPUT_LIMIT;) {
        ssize_t n = read(job->output_fd, buf, sizeof buf);
        if (n == 0) {
            close(job->output_fd);
            job->output_fd = -1;
            break;
        }
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            return -1;
        }
        size_t keep = OUTPUT_LIMIT - job->length;
        if (keep > (size_t)n) keep = (size_t)n;
        memcpy(job->output + job->length, buf, keep);
        job->length += keep;
        read_this_turn += (size_t)n;
    }
    return 0;
}

int job_stop(struct worker_job *job, enum stop_reason reason)
{
    if (!job->pid || job->reason != NATURAL) return 0;
    if (kill(-job->pid, SIGKILL) < 0)
        return errno == ESRCH ? 0 : -1;
    job->reason = reason;
    return 0;
}

void job_finished(struct worker_job *job, int status)
{
    if (WIFEXITED(status)) {
        snprintf(job->state, sizeof job->state, "DONE %d", WEXITSTATUS(status));
    } else {
        int sig = WTERMSIG(status);
        if (sig == SIGKILL && job->reason == TIMEOUT)
            strcpy(job->state, "KILLED TIMEOUT");
        else if (sig == SIGKILL && job->reason == CANCEL)
            strcpy(job->state, "CANCELLED");
        else
            snprintf(job->state, sizeof job->state, "KILLED SIGNAL %d", sig);
    }
    job->pid = 0;
}
