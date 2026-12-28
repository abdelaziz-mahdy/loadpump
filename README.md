# loadpump

A fast HTTP load generator for Linux. It sends requests at a fixed rate, or as
fast as the server answers, and stays out of the way of what you are measuring.

| | Most requests/s | p99 it reports at 50,000/s | Server time per request | Fixed rate | Mixed GET/POST list |
|---|--:|--:|--:|:-:|:-:|
| **loadpump** | **620,000** | **0.10 ms** | **14.3 µs** | yes | yes |
| [wrk](https://github.com/wg/wrk) | 562,000 | – | – | no | Lua script |
| [h2load](https://nghttp2.org/documentation/h2load-howto.html) | 557,000 | – | 17.2 µs | yes | no |
| [oha](https://github.com/hatoo/oha) | 519,000 | 3.04 ms | 24.6 µs | yes | no |
| [bombardier](https://github.com/codesenberg/bombardier) | 384,000 | 2.40 ms | 21.0 µs | yes | no |
| [vegeta](https://github.com/tsenart/vegeta) | 92,000 | 1.48 ms | 15.6 µs | yes | yes |
| [wrk2](https://github.com/giltene/wrk2) | – | 4.74 ms | 22.9 µs | yes | Lua script |

Same nginx, same 4 cores for each tool, median of 5 runs
([details](#check-the-numbers)). The server is the same in every row, so a
higher p99 is delay the tool added, and extra server time is work the tool
caused. Both are measured at 50,000 requests a second.

## Use it

```bash
go install github.com/abdelaziz-mahdy/loadpump@latest

loadpump -rate 50000 -duration 10s http://localhost:8000/   # fixed rate
loadpump -conns 256 -duration 10s http://localhost:8000/    # as fast as it answers
```

```
requests    500000 in 10.0 s, 50000 a second
failed      0
latency ms  p50 0.06  p90 0.08  p99 0.09  p99.9 0.42  max 12.47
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
- **The server does not pay to wake it.** Most tools sleep until a reply
  arrives. When both run on one machine, waking them is work for the server's
  core, and the server looks slower than it is. loadpump takes naps of 20
  microseconds on its own timer instead.
- **Check `failed` and `unsent`** before trusting a latency. `unsent` means the
  server was too slow for the rate, and every connection was in use.

## When to use something else

- **HTTPS, HTTP/2 or HTTP/3:** oha or h2load. loadpump speaks plain HTTP/1.1
  over IPv4 only, on Linux.
- **Logins, steps and checks per user:** [k6](https://github.com/grafana/k6).
- **Live charts in the terminal:** oha.
- **Lowest processor use by the tool at a fixed rate:** h2load (14.2 µs a
  request against loadpump's 20.8), if you do not need percentiles. The naps
  cost more at low rates: about a third of a core at 2,000 requests a second.

## Check the numbers

```bash
compare/compare.py max     # the most each tool can send
compare/compare.py rate    # 50,000 requests a second from each
compare/compare.py known   # a server with known delays that counts its requests
```

The last one checks that loadpump is right, not only fast. The server takes
5 ms, or 50 ms for 2% of requests. loadpump reported a p50 of 5.11 ms and a p99
of 50.33 ms, and the server counted every request it said it sent.

Measured on 2026-12-28 on an Apple M2 Pro in Docker, with 128 connections, 4
cores for the tool and 5 for the server. loadpump and wrk are close enough at
the top that another machine could swap them.

## License

[MIT](LICENSE)
