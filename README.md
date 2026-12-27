# loadpump

A fast HTTP load generator for Linux. It sends requests at a fixed rate, or as
fast as the server answers, and stays out of the way of what you are measuring.

| | Most requests/s | p99 it reports at 50,000/s | Fixed rate | Mixed GET/POST list |
|---|--:|--:|:-:|:-:|
| **loadpump** | **574,000** | **0.18 ms** | yes | yes |
| [wrk](https://github.com/wg/wrk) | 529,000 | – | no | Lua script |
| [h2load](https://nghttp2.org/documentation/h2load-howto.html) | 509,000 | – | yes | no |
| [oha](https://github.com/hatoo/oha) | 482,000 | 2.35 ms | yes | no |
| [bombardier](https://github.com/codesenberg/bombardier) | 369,000 | 2.15 ms | yes | no |
| [vegeta](https://github.com/tsenart/vegeta) | 88,000 | 2.69 ms | yes | yes |
| [wrk2](https://github.com/giltene/wrk2) | – | 3.21 ms | yes | Lua script |

Same nginx, same 4 cores for each tool, median of 5 runs
([details](#check-the-numbers)). The server is the same in every row, so a
higher p99 is delay the tool added.

## Use it

```bash
go install github.com/abdelaziz-mahdy/loadpump@latest

loadpump -rate 50000 -duration 10s http://localhost:8000/   # fixed rate
loadpump -conns 256 -duration 10s http://localhost:8000/    # as fast as it answers
```

```
requests    500000 in 10.0 s, 50000 a second
failed      0
latency ms  p50 0.09  p90 0.15  p99 0.17  p99.9 0.22  max 7.81
status      map[200:500000]
```

To mix requests, list them one per line and pass `-targets file`. The format is
vegeta's JSON, with the body in base64:

```json
{"method":"GET","url":"http://localhost:8000/notes/1"}
{"method":"POST","url":"http://localhost:8000/notes/","header":{"Content-Type":["application/json"]},"body":"eyJ0aXRsZSI6ImhpIn0="}
```

Add `-json` for the full result, with a per-second breakdown. On a Mac or
Windows, run it in Docker: `docker build -t loadpump .`

## Why it exists

[backend-benchmark](https://github.com/abdelaziz-mahdy/backend-benchmark)
compares web frameworks. In its simplest test, half of them bunched together at
the top: they had reached the load tool's limit, not their own.

The faster tools each missed something we needed: a fixed request rate, reads
and writes in one run, or latency precise enough to tell fast servers apart.

## Three things worth knowing

- **Latency counts from when a request was due**, not from when it was sent. If
  the server stalls, the requests that had to wait show it. (Tools that skip
  this hide the worst delays, known as coordinated omission.)
- **Use `-spin` when the server runs on the same machine.** Otherwise the server
  spends processor time waking loadpump up for every reply. In our test that
  cost Express on Node about 20% of its speed. It keeps the tool's cores fully
  busy.
- **Check `failed` and `unsent`** before trusting a latency. `unsent` means the
  server was too slow for the rate, and every connection was in use.

## When to use something else

- **HTTPS, HTTP/2 or HTTP/3:** oha or h2load. loadpump speaks plain HTTP/1.1
  over IPv4 only, on Linux 5.11 or later.
- **Logins, steps and checks per user:** [k6](https://github.com/grafana/k6).
- **Live charts in the terminal:** oha.
- **Lowest processor use at a fixed rate:** h2load (13.7 µs a request against
  loadpump's 18.1), if you do not need percentiles.

## Check the numbers

```bash
compare/compare.py max     # the most each tool can send
compare/compare.py rate    # 50,000 requests a second from each
compare/compare.py known   # a server with known delays that counts its requests
```

The last one checks that loadpump is right, not only fast. The server takes
5 ms, or 50 ms for 2% of requests. loadpump reported a p50 of 5.41 ms and a p99
of 50.59 ms, and the server counted every request it said it sent.

Measured on 2026-12-27 on an Apple M2 Pro in Docker, with 128 connections, 4
cores for the tool and 5 for the server. loadpump and wrk are close enough at
the top that another machine could swap them.

## License

[MIT](LICENSE)
