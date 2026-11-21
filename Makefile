CC ?= gcc
CFLAGS ?= -Wall -Wextra -pthread -Iinclude -Isrc/scheduler -Isrc/worker -O2 -g
LDFLAGS ?= -pthread

COMMON_SRCS = src/common/socket_helper.c src/common/log.c src/common/discovery.c
COMMON_OBJS = $(COMMON_SRCS:.c=.o)

SCHEDULER_SRCS = src/scheduler/main.c src/scheduler/scheduler.c
SCHEDULER_OBJS = $(SCHEDULER_SRCS:.c=.o)

WORKER_SRCS = src/worker/main.c src/worker/discovery.c src/worker/clamping.c src/worker/sandbox.c src/worker/job_runner.c src/worker/telemetry.c src/worker/cache.c
WORKER_OBJS = $(WORKER_SRCS:.c=.o)

ALL_TARGETS = scheduler worker client
TEST_TARGETS = tests/hello tests/infinite_loop tests/sleeper tests/memory_leak tests/segfault tests/divide_by_zero tests/checkpoint_counter tests/stream_printer tests/sigterm_ignorer

.PHONY: all tests clean test

all: $(ALL_TARGETS) tests

test: client scheduler worker tests $(COMMON_OBJS)
	$(CC) $(CFLAGS) tests/test_member_c_day1.c src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_c_day1 $(LDFLAGS)
	./tests/test_member_c_day1
	$(CC) $(CFLAGS) tests/test_member_a_day2.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_a_day2 $(LDFLAGS)
	./tests/test_member_a_day2
	$(CC) $(CFLAGS) tests/test_member_a_day3.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_a_day3 $(LDFLAGS)
	./tests/test_member_a_day3
	$(CC) $(CFLAGS) tests/test_member_a_day4.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_a_day4 $(LDFLAGS)
	./tests/test_member_a_day4
	$(CC) $(CFLAGS) tests/test_member_a_day5.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_a_day5 $(LDFLAGS)
	./tests/test_member_a_day5
	$(CC) $(CFLAGS) tests/test_member_a_day6.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_a_day6 $(LDFLAGS)
	./tests/test_member_a_day6
	$(CC) $(CFLAGS) tests/test_member_a_day8.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_a_day8 $(LDFLAGS)
	./tests/test_member_a_day8
	$(CC) $(CFLAGS) tests/test_member_a_day9.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_a_day9 $(LDFLAGS)
	./tests/test_member_a_day9
	$(CC) $(CFLAGS) tests/test_member_a_day10.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_a_day10 $(LDFLAGS)
	./tests/test_member_a_day10
	$(CC) $(CFLAGS) tests/test_member_a_day11.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_a_day11 $(LDFLAGS)
	./tests/test_member_a_day11
	$(CC) $(CFLAGS) tests/test_member_c_day10.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_c_day10 $(LDFLAGS)
	./tests/test_member_c_day10
	$(CC) $(CFLAGS) tests/test_member_c_day11.c src/scheduler/scheduler.o src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_c_day11 $(LDFLAGS)
	./tests/test_member_c_day11
	$(CC) $(CFLAGS) tests/test_worker_sandbox.c src/worker/sandbox.o src/common/socket_helper.o src/common/log.o -o tests/test_worker_sandbox $(LDFLAGS)
	./tests/test_worker_sandbox
	$(CC) $(CFLAGS) tests/test_worker_output_tail.c src/common/socket_helper.o src/common/log.o -o tests/test_worker_output_tail $(LDFLAGS)
	./tests/test_worker_output_tail
	$(CC) $(CFLAGS) tests/test_worker_heartbeat_telemetry.c src/common/socket_helper.o src/common/log.o -o tests/test_worker_heartbeat_telemetry $(LDFLAGS)
	./tests/test_worker_heartbeat_telemetry
	$(CC) $(CFLAGS) tests/test_worker_crash_and_cancel.c src/common/socket_helper.o src/common/log.o -o tests/test_worker_crash_and_cancel $(LDFLAGS)
	./tests/test_worker_crash_and_cancel
	$(CC) $(CFLAGS) tests/test_worker_drain.c src/common/socket_helper.o src/common/log.o -o tests/test_worker_drain $(LDFLAGS)
	./tests/test_worker_drain
	$(CC) $(CFLAGS) tests/test_worker_cache.c src/worker/cache.o src/worker/sandbox.o src/common/socket_helper.o src/common/log.o -o tests/test_worker_cache $(LDFLAGS)
	./tests/test_worker_cache
	$(CC) $(CFLAGS) tests/test_worker_lru_cache.c src/worker/cache.o src/worker/sandbox.o src/common/socket_helper.o src/common/log.o -o tests/test_worker_lru_cache $(LDFLAGS)
	./tests/test_worker_lru_cache
	$(CC) $(CFLAGS) tests/test_worker_checkpoints.c src/worker/sandbox.o src/common/socket_helper.o src/common/log.o -o tests/test_worker_checkpoints $(LDFLAGS)
	./tests/test_worker_checkpoints
	$(CC) $(CFLAGS) tests/test_worker_migration_timing.c src/worker/sandbox.o src/common/socket_helper.o src/common/log.o -o tests/test_worker_migration_timing $(LDFLAGS)
	./tests/test_worker_migration_timing
	python3 tests/test_client_interactive.py
	python3 tests/test_client_prompt_login.py
	python3 tests/test_client_commands.py
	python3 tests/test_end_to_end_day3.py
	python3 tests/test_end_to_end_day4.py
	python3 tests/test_client_day4.py
	python3 tests/test_client_day5.py
	python3 tests/test_client_day6.py
	python3 tests/test_client_day7.py
	python3 tests/test_end_to_end_day7.py
	python3 tests/test_client_day8.py
	python3 tests/test_client_day9.py
	python3 tests/test_client_day10.py
	python3 tests/test_client_day11.py

src/common/%.o: src/common/%.c
	$(CC) $(CFLAGS) -c $< -o $@

src/worker/%.o: src/worker/%.c
	$(CC) $(CFLAGS) -c $< -o $@

src/scheduler/%.o: src/scheduler/%.c
	$(CC) $(CFLAGS) -c $< -o $@

scheduler: $(SCHEDULER_OBJS) $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

worker: $(WORKER_OBJS) $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

client: src/client/main.c $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

tests/%: tests/%.c
	$(CC) $(CFLAGS) $< -o $@ $(LDFLAGS)

tests: $(TEST_TARGETS)

clean:
	rm -f $(COMMON_OBJS) $(WORKER_OBJS) $(SCHEDULER_OBJS) $(ALL_TARGETS) $(TEST_TARGETS) *.exe src/scheduler/*.o src/worker/*.o src/client/*.o tests/test_member_c_day1 tests/test_member_a_day2 tests/test_member_a_day3 tests/test_member_a_day4 tests/test_member_a_day5 tests/test_member_a_day6 tests/test_member_a_day8 tests/test_member_a_day9 tests/test_member_a_day10 tests/test_member_a_day11 tests/test_member_c_day10 tests/test_member_c_day11 tests/test_worker_sandbox tests/test_worker_output_tail tests/test_worker_heartbeat_telemetry tests/test_worker_crash_and_cancel tests/test_worker_drain tests/test_worker_cache tests/test_worker_lru_cache tests/test_worker_checkpoints tests/test_worker_migration_timing
