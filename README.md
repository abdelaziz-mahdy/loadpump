# loadpump

A fast HTTP load generator for Linux, macOS and Windows. It sends requests at a
fixed rate, or as fast as the server answers, and stays out of the way of what
you are measuring.

Most requests a second each tool can send:

| | HTTP | HTTPS | HTTP/2 | Memory |
|---|--:|--:|--:|--:|
| **loadpump** | **633,000** | **540,000** | **477,000** | 10 to 18 MB |
| [wrk](https://github.com/wg/wrk) | 585,000 | 468,000 | – | 7 to 19 MB |
| [h2load](https://nghttp2.org/documentation/h2load-howto.html) | 579,000 | 439,000 | 393,000 | 88 to 96 MB |
| [oha](https://github.com/hatoo/oha) | 532,000 | 448,000 | 358,000 | 298 to 464 MB |
| [bombardier](https://github.com/codesenberg/bombardier) | 401,000 | 368,000 | 37,000 | 12 to 42 MB |
| [vegeta](https://github.com/tsenart/vegeta) | 93,000 | 107,000 | 57,000 | 37 to 43 MB |

At a fixed 50,000 requests a second:

| | p99 over HTTP | p99 over HTTPS | Its own CPU per request | Server CPU per request | Memory |
|---|--:|--:|--:|--:|--:|
| **loadpump** | **0.10 ms** | **0.11 ms** | **9.2 µs** | **13.3 µs** | 8 MB |
| h2load | – | – | 13.5 µs | 16.3 µs | 49 MB |
| [wrk2](https://github.com/giltene/wrk2) | 2.91 ms | 43.74 ms | 21.1 µs | 21.2 µs | 8 MB |
| bombardier | 2.02 ms | 1.94 ms | 24.0 µs | 20.6 µs | 13 MB |
| oha | 2.32 ms | 21.06 ms | 31.8 µs | 23.8 µs | 62 MB |
| vegeta | 0.85 ms | 1,582 ms | 52.1 µs | 16.3 µs | 34 MB |

wrk2 and vegeta did not reach the rate over HTTPS. CPU and memory are over HTTP.
Same nginx and same 4 cores for each tool, median of 3 runs
([details](#check-the-numbers)). The server is the same in every row, so a
higher p99 is delay the tool added, and extra server time is work the tool
caused.

## Use it

```bash
go install github.com/abdelaziz-mahdy/loadpump@latest

loadpump -rate 50000 -duration 10s http://localhost:8000/   # fixed rate
loadpump -conns 256 -duration 10s http://localhost:8000/    # as fast as it answers
loadpump -n 1000 -body '{"title":"hi"}' -H 'X-Key: abc' http://localhost:8000/notes/
```

```
requests    500000 in 10.0 s, 50000 a second
failed      0
latency ms  p50 0.06  p90 0.08  p99 0.09  p99.9 0.42  max 12.47
status      map[200:500000]
engine      fast
```

To mix requests, list them one per line and pass `-targets file`. The format is
vegeta's JSON, with the body in base64:

```json
{"method":"GET","url":"http://localhost:8000/notes/1"}
{"method":"POST","url":"http://localhost:8000/notes/","header":{"Content-Type":["application/json"]},"body":"eyJ0aXRsZSI6ImhpIn0="}
```

The rest, by what you want to do (`-help` lists every flag):

| | |
|---|---|
| **Shape the load** | |
| `-stages 30s:1000,1m:1000,10s:0` | climb to 1,000 a second, stay there, go back down |
| `-n 1000` | send this many, in place of `-duration` |
| `-warm-up 5s` | run this long before, without counting it |
| `-give-up-over 100ms` | stop as soon as the p99 is sure to end above 100 ms |
| **Read the result** | |
| `-live` | a line a second while it runs, with a bar for the rate |
| `-json` | the full result, with a per-second breakdown |
| `-expect 'p99<100ms,failed<1%'` | exit with 1 if it is not met, for CI |
| **Set the request** | |
| `-method`, `-body` (text or `@file`), `-H`, `-user name:password` | as in curl; `-H` and `-user` also work with a file of requests |
| `-redirects 5` | follow up to 5 |
| `-body-must-contain ok` | count other replies as failed |
| **Set the connection** | |
| `-http2 -streams 10` | HTTP/2, with 10 requests at once on each connection |
| `-no-keep-alive` | a new connection for each request |
| `-connect-to 10.0.0.5:8000` | go there whatever the URL says; or `unix:/path` |
| `-proxy http://host:port` | go through a proxy |
| `-insecure`, `-cacert`, `-cert`, `-key` | trust any certificate, trust yours, show one |

### Users who log in

`-flow file` sends each user through the steps in order, one step a line. `save`
keeps a value from the reply, and `{{name}}` puts it in a later step:

```json
{"name":"login","method":"POST","url":"http://localhost:8000/login","json":{"name":"user{{user}}"},"save":{"token":"data.token"},"once":true}
{"name":"create","method":"POST","url":"http://localhost:8000/items","header":{"Authorization":["Bearer {{token}}"]},"json":{"title":"turn {{turn}}"},"status":201,"save":{"id":"id"}}
{"name":"read","url":"http://localhost:8000/items/{{id}}","contains":"title","wait":"1s"}
```

- `once` runs a step on each user's first turn only. Cookies are kept.
- `status` and `contains` check the reply. A failed step ends that turn.
- `json` or `form` is the body. `save` can also read `header:Name`.
- `-conns` is the number of users, and `-rate` counts flows, not requests.
- `-data users.jsonl` gives each user a line of a file. A line such as
  `{"name":"ann","password":"x"}` makes `{{name}}` and `{{password}}` work.

## Why it exists

[backend-benchmark](https://github.com/abdelaziz-mahdy/backend-benchmark)
compares web frameworks. In its simplest test, half of them bunched together at
the top: they had reached the load tool's limit, not their own.

The faster tools each missed something we needed: a fixed request rate, reads
and writes in one run, or latency precise enough to tell fast servers apart.

## Five things worth knowing

- **It has two engines**, and picks the faster one that can do the job. The fast
  one sends to one host, on Linux and macOS: the numbers here are its. The
  general one, Go's own HTTP client, does the rest at about a third of the
  speed: flows, several hosts, redirects, proxies and Windows. The result says
  which one ran.
- **Latency counts from when a request was due**, not from when it was sent. If
  the server stalls, the requests that had to wait show it. (Tools that skip
  this hide the worst delays, known as coordinated omission.)
- **The server does not pay to wake it.** Most tools sleep until a reply
  arrives. When both run on one machine, waking them is work for the server's
  core, and the server looks slower than it is. loadpump takes naps of 20
  microseconds on its own timer instead.
- **Connections open before the clock starts**, so a slow handshake is not
  counted as latency. More open during the run if the rate needs them, at most
  100 at a time. (The fast engine only.)
- **Check `failed` and `unsent`** before trusting a latency. `unsent` means the
  server was too slow for the rate, and every connection was in use.

## When to use something else

- **HTTP/3:** h2load or oha, built with it.
- **WebSockets, gRPC, or flows with branches and loops:**
  [k6](https://github.com/grafana/k6), which runs JavaScript. For plain flows
  loadpump sends about 1.5 times as many requests.

## Check the numbers

```bash
compare/compare.py max     # the most each tool can send
compare/compare.py rate    # 50,000 requests a second from each
compare/compare.py max --proto https    # or http2
compare/compare.py flow    # log in, create, read: against k6
compare/compare.py known   # a server with known delays that counts its requests
```

`known` checks that loadpump is right, not only fast. The server takes
5 ms, or 50 ms for 2% of requests. loadpump reported a p50 of 5.11 ms and a p99
of 50.33 ms, and the server counted every request it said it sent.

Measured on 2026-12-28 on an Apple M2 Pro in Docker, with 128 connections, 4
cores for the tool and 5 for the server. loadpump, h2load and wrk are close
enough on plain HTTP that another machine could swap them.

## License

[MIT](LICENSE)
