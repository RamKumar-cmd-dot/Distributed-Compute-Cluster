CC ?= gcc
CFLAGS ?= -Wall -Wextra -pthread -Iinclude -Isrc/scheduler -Isrc/worker -Isrc/client -O2 -g
LDFLAGS ?= -pthread

COMMON_SRCS = src/common/socket_helper.c src/common/log.c src/common/discovery.c src/common/sha1.c
COMMON_OBJS = $(COMMON_SRCS:.c=.o)

CLIENT_SRCS = src/client/main.c src/client/submit.c src/client/commands.c src/client/events.c
CLIENT_OBJS = $(CLIENT_SRCS:.c=.o)

SCHED_CORE_SRCS = src/scheduler/lifecycle.c src/scheduler/workers.c src/scheduler/clients.c \
                  src/scheduler/logs.c src/scheduler/cache_index.c src/scheduler/checkpoints.c \
                  src/scheduler/dependencies.c src/scheduler/preemption.c src/scheduler/cron.c \
                  src/scheduler/queue.c src/scheduler/job_control.c src/scheduler/schedule.c \
                  src/scheduler/worker_session.c src/scheduler/client_session.c src/scheduler/server.c
SCHED_CORE_OBJS = $(SCHED_CORE_SRCS:.c=.o)
SCHEDULER_SRCS = src/scheduler/main.c $(SCHED_CORE_SRCS)
SCHEDULER_OBJS = $(SCHEDULER_SRCS:.c=.o)

WORKER_SRCS = src/worker/main.c src/worker/discovery.c src/worker/clamping.c src/worker/sandbox.c src/worker/job_runner.c src/worker/job_output.c src/worker/checkpoint.c src/worker/telemetry.c src/worker/cache.c
WORKER_OBJS = $(WORKER_SRCS:.c=.o)

ALL_TARGETS = scheduler worker client
TEST_TARGETS = tests/hello tests/infinite_loop tests/sleeper tests/memory_leak tests/segfault tests/divide_by_zero tests/checkpoint_counter tests/stream_printer tests/sigterm_ignorer

.PHONY: all tests clean test

all: $(ALL_TARGETS) tests

test: client scheduler worker tests $(COMMON_OBJS)
	$(CC) $(CFLAGS) tests/test_common_discovery_and_login.c $(COMMON_OBJS) -o tests/test_common_discovery_and_login $(LDFLAGS)
	./tests/test_common_discovery_and_login
	$(CC) $(CFLAGS) tests/test_scheduler_registration.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_registration $(LDFLAGS)
	./tests/test_scheduler_registration
	$(CC) $(CFLAGS) tests/test_scheduler_queues.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_queues $(LDFLAGS)
	./tests/test_scheduler_queues
	$(CC) $(CFLAGS) tests/test_scheduler_tiebreak_and_logs.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_tiebreak_and_logs $(LDFLAGS)
	./tests/test_scheduler_tiebreak_and_logs
	$(CC) $(CFLAGS) tests/test_scheduler_heartbeats.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_heartbeats $(LDFLAGS)
	./tests/test_scheduler_heartbeats
	$(CC) $(CFLAGS) tests/test_scheduler_fault_tolerance.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_fault_tolerance $(LDFLAGS)
	./tests/test_scheduler_fault_tolerance
	$(CC) $(CFLAGS) tests/test_scheduler_fair_share.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_fair_share $(LDFLAGS)
	./tests/test_scheduler_fair_share
	$(CC) $(CFLAGS) tests/test_scheduler_cache_aware.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_cache_aware $(LDFLAGS)
	./tests/test_scheduler_cache_aware
	$(CC) $(CFLAGS) tests/test_scheduler_checkpoints.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_checkpoints $(LDFLAGS)
	./tests/test_scheduler_checkpoints
	$(CC) $(CFLAGS) tests/test_scheduler_migration.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_migration $(LDFLAGS)
	./tests/test_scheduler_migration
	$(CC) $(CFLAGS) tests/test_scheduler_preemption.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_preemption $(LDFLAGS)
	./tests/test_scheduler_preemption
	$(CC) $(CFLAGS) tests/test_scheduler_cron.c $(SCHED_CORE_OBJS) $(COMMON_OBJS) -o tests/test_scheduler_cron $(LDFLAGS)
	./tests/test_scheduler_cron
	$(CC) $(CFLAGS) tests/test_worker_sandbox.c src/worker/sandbox.o $(COMMON_OBJS) -o tests/test_worker_sandbox $(LDFLAGS)
	./tests/test_worker_sandbox
	$(CC) $(CFLAGS) tests/test_worker_output_tail.c $(COMMON_OBJS) -o tests/test_worker_output_tail $(LDFLAGS)
	./tests/test_worker_output_tail
	$(CC) $(CFLAGS) tests/test_worker_heartbeat_telemetry.c $(COMMON_OBJS) -o tests/test_worker_heartbeat_telemetry $(LDFLAGS)
	./tests/test_worker_heartbeat_telemetry
	$(CC) $(CFLAGS) tests/test_worker_crash_and_cancel.c $(COMMON_OBJS) -o tests/test_worker_crash_and_cancel $(LDFLAGS)
	./tests/test_worker_crash_and_cancel
	$(CC) $(CFLAGS) tests/test_worker_drain.c $(COMMON_OBJS) -o tests/test_worker_drain $(LDFLAGS)
	./tests/test_worker_drain
	$(CC) $(CFLAGS) tests/test_worker_cache.c src/worker/cache.o src/worker/sandbox.o $(COMMON_OBJS) -o tests/test_worker_cache $(LDFLAGS)
	./tests/test_worker_cache
	$(CC) $(CFLAGS) tests/test_worker_lru_cache.c src/worker/cache.o src/worker/sandbox.o $(COMMON_OBJS) -o tests/test_worker_lru_cache $(LDFLAGS)
	./tests/test_worker_lru_cache
	$(CC) $(CFLAGS) tests/test_worker_checkpoints.c src/worker/sandbox.o $(COMMON_OBJS) -o tests/test_worker_checkpoints $(LDFLAGS)
	./tests/test_worker_checkpoints
	$(CC) $(CFLAGS) tests/test_worker_migration_timing.c src/worker/sandbox.o $(COMMON_OBJS) -o tests/test_worker_migration_timing $(LDFLAGS)
	./tests/test_worker_migration_timing
	python3 tests/test_client_interactive.py
	python3 tests/test_client_prompt_login.py
	python3 tests/test_client_commands.py
	python3 tests/test_client_logs_and_reconnect.py
	python3 tests/test_client_log_streaming.py
	python3 tests/test_client_telemetry_and_cancel.py
	python3 tests/test_client_output_formats.py
	python3 tests/test_e2e_basic_submission.py
	python3 tests/test_e2e_job_lifecycle.py
	python3 tests/test_e2e_cancel_and_drain.py
	python3 tests/test_e2e_dependencies.py
	python3 tests/test_e2e_caching.py
	python3 tests/test_e2e_preemption.py
	python3 tests/test_e2e_cron.py

src/common/%.o: src/common/%.c
	$(CC) $(CFLAGS) -c $< -o $@

src/worker/%.o: src/worker/%.c
	$(CC) $(CFLAGS) -c $< -o $@

src/scheduler/%.o: src/scheduler/%.c
	$(CC) $(CFLAGS) -c $< -o $@

src/client/%.o: src/client/%.c
	$(CC) $(CFLAGS) -c $< -o $@

scheduler: $(SCHEDULER_OBJS) $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

worker: $(WORKER_OBJS) $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

client: $(CLIENT_OBJS) $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

tests/%: tests/%.c
	$(CC) $(CFLAGS) $< -o $@ $(LDFLAGS)

tests: $(TEST_TARGETS)

clean:
	rm -f $(COMMON_OBJS) $(WORKER_OBJS) $(SCHEDULER_OBJS) $(ALL_TARGETS) $(TEST_TARGETS) *.exe src/scheduler/*.o src/worker/*.o src/client/*.o tests/test_common_discovery_and_login tests/test_scheduler_registration tests/test_scheduler_queues tests/test_scheduler_tiebreak_and_logs tests/test_scheduler_heartbeats tests/test_scheduler_fault_tolerance tests/test_scheduler_fair_share tests/test_scheduler_cache_aware tests/test_scheduler_checkpoints tests/test_scheduler_migration tests/test_scheduler_preemption tests/test_scheduler_cron tests/test_worker_sandbox tests/test_worker_output_tail tests/test_worker_heartbeat_telemetry tests/test_worker_crash_and_cancel tests/test_worker_drain tests/test_worker_cache tests/test_worker_lru_cache tests/test_worker_checkpoints tests/test_worker_migration_timing
