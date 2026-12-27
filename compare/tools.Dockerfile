# Every tool loadpump is compared with, in one image.
FROM rust:1.100.1 AS oha
RUN apt-get update -qq && apt-get install -yqq cmake >/dev/null
RUN cargo install oha --version 1.17.0 --locked --root /out

FROM golang:1.27.5 AS go
RUN CGO_ENABLED=0 go install github.com/tsenart/vegeta/v12@v12.13.0
RUN CGO_ENABLED=0 go install github.com/codesenberg/bombardier@v1.2.6

FROM debian:stable-slim AS wrk2
RUN apt-get update -qq && apt-get install -yqq build-essential git libssl-dev zlib1g-dev \
    libluajit-5.1-dev luajit ca-certificates >/dev/null
RUN git clone -q https://github.com/giltene/wrk2 /w
# wrk2's own build only works on x86: use the system LuaJIT, a portable
# count-leading-zeros, and signed chars, which its option parsing relies on.
RUN cd /w && mkdir -p obj && luajit -b src/wrk.lua obj/bytecode.o \
 && sed -i 's/#include <x86intrin.h>//; s/__lzcnt64/__builtin_clzll/g; s/_lzcnt_u64/__builtin_clzll/g' src/hdr_histogram.c \
 && cd src && gcc -std=gnu99 -O3 -w -fsigned-char -D_REENTRANT -D_DEFAULT_SOURCE -DluaL_reg=luaL_Reg \
    -I/usr/include/luajit-2.1 -o /usr/local/bin/wrk2 $(ls *.c | grep -v "^ae_") ../obj/bytecode.o \
    -Wl,-E -lluajit-5.1 -lpthread -lm -lssl -lcrypto -ldl

FROM debian:stable-slim
RUN apt-get update -qq && apt-get install -yqq wrk nghttp2-client libluajit-5.1-2 >/dev/null
COPY --from=oha /out/bin/oha /usr/local/bin/
COPY --from=go /go/bin/vegeta /go/bin/bombardier /usr/local/bin/
COPY --from=wrk2 /usr/local/bin/wrk2 /usr/local/bin/
