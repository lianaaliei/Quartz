CC       ?= gcc
CFLAGS   ?= -std=c11 -O2 -g -Wall -Wextra -Wpedantic -Wshadow
CPPFLAGS += -D_GNU_SOURCE
SRC      := src/server.c src/dict.c src/util.c
HDR      := src/dict.h src/util.h

quartz: $(SRC) $(HDR)
	$(CC) $(CFLAGS) $(CPPFLAGS) $(SRC) -o $@

# Same server, built with AddressSanitizer + UndefinedBehaviorSanitizer.
quartz-asan: $(SRC) $(HDR)
	$(CC) -std=c11 -O1 -g -fno-omit-frame-pointer -fsanitize=address,undefined \
	      -Wall -Wextra $(CPPFLAGS) $(SRC) -o $@

test: quartz
	python3 tests/test_quartz.py

test-asan: quartz-asan
	QUARTZ_BIN=./quartz-asan python3 tests/test_quartz.py

bench: quartz
	python3 tests/bench.py

clean:
	rm -f quartz quartz-asan *.dump *.tmp

.PHONY: test test-asan bench clean
