# broker — top-level Makefile (Phase 0 stub)
#
# Real targets land in Phase 1. For now this just declares intent
# and gives `make` something polite to say.

CC      ?= gcc
CFLAGS  ?= -O2 -g -Wall -Wextra -Wpedantic -std=c11 -D_GNU_SOURCE
LDFLAGS ?=

.PHONY: all broker tools bench clean help

all: help

help:
	@echo "broker — Phase 0 (skeleton). Real build targets land in Phase 1."
	@echo ""
	@echo "Planned targets:"
	@echo "  make broker    # build src/broker"
	@echo "  make tools     # build tools/broker-tail (C); broker-relay is Python, no build"
	@echo "  make bench     # build bench/bench-producer + bench/bench-consumer"
	@echo "  make all       # everything"
	@echo "  make clean     # remove build artifacts"

broker tools bench:
	@echo "[Phase 0] target '$@' is not implemented yet. See README.md."
	@false

clean:
	@echo "[Phase 0] nothing to clean yet."
