CC ?= gcc
CFLAGS ?= -Wall -Wextra -pthread -Iinclude -O2 -g
LDFLAGS ?= -pthread

COMMON_SRCS = src/common/socket_helper.c src/common/log.c src/common/discovery.c
COMMON_OBJS = $(COMMON_SRCS:.c=.o)

WORKER_SRCS = src/worker/main.c src/worker/discovery.c src/worker/clamping.c
WORKER_OBJS = $(WORKER_SRCS:.c=.o)

ALL_TARGETS = scheduler worker client
TEST_TARGETS = tests/hello tests/infinite_loop tests/sleeper tests/memory_leak tests/segfault tests/divide_by_zero tests/checkpoint_counter

.PHONY: all tests clean test

all: $(ALL_TARGETS) tests

test: client $(COMMON_OBJS)
	$(CC) $(CFLAGS) tests/test_member_c_day1.c src/common/socket_helper.o src/common/log.o src/common/discovery.o -o tests/test_member_c_day1 $(LDFLAGS)
	./tests/test_member_c_day1
	python3 tests/test_client_interactive.py
	python3 tests/test_client_prompt_login.py

src/common/%.o: src/common/%.c
	$(CC) $(CFLAGS) -c $< -o $@

src/worker/%.o: src/worker/%.c
	$(CC) $(CFLAGS) -c $< -o $@

scheduler: src/scheduler/main.c $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

worker: $(WORKER_OBJS) $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

client: src/client/main.c $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

tests/%: tests/%.c
	$(CC) -Wall -Wextra -O2 -g $< -o $@

tests: $(TEST_TARGETS)

clean:
	rm -f $(COMMON_OBJS) $(WORKER_OBJS) $(ALL_TARGETS) $(TEST_TARGETS) *.exe src/scheduler/*.o src/worker/*.o src/client/*.o tests/test_member_c_day1
