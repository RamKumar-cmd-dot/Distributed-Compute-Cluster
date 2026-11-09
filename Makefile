CC ?= gcc
CFLAGS ?= -Wall -Wextra -pthread -Iinclude -O2 -g
LDFLAGS ?= -pthread

COMMON_SRCS = src/common/socket_helper.c src/common/log.c
COMMON_OBJS = $(COMMON_SRCS:.c=.o)

ALL_TARGETS = scheduler worker client

.PHONY: all clean

all: $(ALL_TARGETS)

src/common/%.o: src/common/%.c
	$(CC) $(CFLAGS) -c $< -o $@

scheduler: src/scheduler/main.c $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

worker: src/worker/main.c $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

client: src/client/main.c $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

clean:
	rm -f $(COMMON_OBJS) $(ALL_TARGETS) *.exe src/scheduler/*.o src/worker/*.o src/client/*.o
