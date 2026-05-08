CC      ?= gcc
CFLAGS  ?= -O2 -g -Wall -Wextra -Wpedantic -std=c11 -D_GNU_SOURCE
LDFLAGS ?=

BROKER_SRCS := src/broker.c src/frame.c src/shm.c
BROKER_HDRS := src/frame.h src/log.h src/shm.h

.PHONY: all broker tools bench clean help test-smoke

all: broker tools

help:
	@echo "Targets:"
	@echo "  make all          # build broker + tools"
	@echo "  make broker       # build src/broker"
	@echo "  make tools        # build tools/broker-tail"
	@echo "  make test-smoke   # build and run integration smoke test"
	@echo "  make clean"

broker: src/broker

src/broker: $(BROKER_SRCS) $(BROKER_HDRS)
	$(CC) $(CFLAGS) $(BROKER_SRCS) -o $@ $(LDFLAGS)

tools: tools/broker-tail

tools/broker-tail: tools/broker-tail.c src/frame.c src/frame.h
	$(CC) $(CFLAGS) tools/broker-tail.c src/frame.c -o $@ $(LDFLAGS)

bench:
	@echo "[Phase 5] bench targets land later. See README.md."
	@false

clean:
	rm -f src/*.o src/broker tools/broker-tail

test-smoke: all
	@python3 test/smoke.py

test-client: all
	@python3 test/test_client.py

test-relay: all
	@python3 test/test_relay.py

test-shm: all
	@python3 test/test_shm.py

test: test-smoke test-client test-relay test-shm
