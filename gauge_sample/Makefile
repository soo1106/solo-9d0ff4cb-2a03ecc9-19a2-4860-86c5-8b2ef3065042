# Makefile for the Linux ELF gauge sample and the trigger companion.
# Requires gcc (glibc, Linux x86_64 / arm64).

# 直接赋值以覆盖 make 内建默认的 cc（命令行 `make CC=clang` 仍可覆盖）。
CC      = gcc
CFLAGS  ?= -O2 -Wall -Wextra -std=c11
LDFLAGS ?=

BINS := gauge_receiver trigger_send

.PHONY: all clean check

all: $(BINS)

gauge_receiver: gauge_receiver.c
	$(CC) $(CFLAGS) $(LDFLAGS) -o $@ $<

trigger_send: trigger_send.c
	$(CC) $(CFLAGS) $(LDFLAGS) -o $@ $<

check: all
	@file $(BINS)
	@echo "--- ELF headers ---"
	readelf -h gauge_receiver | grep -E 'Class|Machine|Type' || true
	readelf -h trigger_send | grep -E 'Class|Machine|Type' || true

clean:
	rm -f $(BINS)
