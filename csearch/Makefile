CC ?= cc
CFLAGS ?= -O3 -march=native -Wall -Wextra -Wno-unused-parameter -pthread
ZSTD_CFLAGS := $(shell pkg-config --cflags libzstd 2>/dev/null || echo -I/opt/homebrew/include)
ZSTD_LIBS   := $(shell pkg-config --libs libzstd 2>/dev/null || echo -L/opt/homebrew/lib -lzstd)
CURL_CFLAGS := $(shell curl-config --cflags 2>/dev/null || pkg-config --cflags libcurl 2>/dev/null)
CURL_LIBS   := $(shell curl-config --libs 2>/dev/null || pkg-config --libs libcurl 2>/dev/null || echo -lcurl)

all: csearch_load csearch_query

csearch_load: load.c format.h
	$(CC) $(CFLAGS) $(ZSTD_CFLAGS) -o $@ load.c $(ZSTD_LIBS) -lm

csearch_query: query.c format.h
	$(CC) $(CFLAGS) $(ZSTD_CFLAGS) $(CURL_CFLAGS) -o $@ query.c $(ZSTD_LIBS) $(CURL_LIBS) -lm

clean:
	rm -f csearch_load csearch_query

.PHONY: all clean
