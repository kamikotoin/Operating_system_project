#ifndef WORKER_JOB_H
#define WORKER_JOB_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#define OUTPUT_LIMIT (64 * 1024)

enum stop_reason { NATURAL, TIMEOUT, CANCEL, SHUTDOWN };

struct worker_job {
    pid_t pid;                 /* also the process group ID until reaped */
    int output_fd;
    int64_t deadline_ms;
    enum stop_reason reason;
    unsigned char output[OUTPUT_LIMIT];
    size_t length;
    char state[32];            /* set when waitpid returns a terminal status */
};

int64_t monotonic_ms(void);
int job_start(struct worker_job *job, const char *command, int timeout);
int job_drain(struct worker_job *job);
int job_stop(struct worker_job *job, enum stop_reason reason);
void job_finished(struct worker_job *job, int status);

#endif
