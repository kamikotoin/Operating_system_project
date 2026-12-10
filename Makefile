CC = gcc
CFLAGS = -Wall -Wextra -pthread

.PHONY: all clean check-worker

all: server worker client

server: src/server.c
	$(CC) $(CFLAGS) -o server src/server.c

worker: src/worker.c src/worker_job.c src/worker_job.h
	$(CC) $(CFLAGS) -o worker src/worker.c src/worker_job.c

client: src/client.c
	$(CC) $(CFLAGS) -o client src/client.c

clean:
	rm -f server worker client test_worker test_store

test_store: tests/test_store.c src/store.h src/journal.h
	$(CC) $(CFLAGS) -Isrc -o test_store tests/test_store.c

test_worker: tests/test_worker.c worker
	$(CC) $(CFLAGS) -o test_worker tests/test_worker.c

check-worker: test_worker
	./test_worker
