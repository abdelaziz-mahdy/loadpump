#!/usr/bin/env python3
"""Runs loadpump and other load tools against the same server, one at a time,
on the same processor cores, and prints the median of each. Needs Docker and
an otherwise idle machine; the README's numbers came from

    ./compare.py max        the most each tool can send to nginx
    ./compare.py rate       the same 50,000 requests a second to nginx
    ./compare.py max --proto https     the same over HTTPS, or http2
    ./compare.py known      a server that takes 5 ms, and 50 ms for 2% of
                            requests, and counts them itself
    ./compare.py flow       log in, then make an item and read it back, against k6
"""
import argparse
import json
import re
import statistics
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
UNIT = {"us": 1e-3, "ms": 1.0, "s": 1e3, "m": 6e4}


def sh(*args):
    return subprocess.run(args, capture_output=True, text=True)


def cores(cpuset):
    first, _, last = cpuset.partition("-")
    return int(last or first) - int(first) + 1


# Each reads a tool's output: (successful requests, p50 ms, p99 ms).
def read_json(out):
    d = json.loads(out)
    return d["success"], d["latency_ms"]["p50"], d["latency_ms"]["p99"]


def read_vegeta(out):
    d = json.loads(out)
    return round(d["requests"] * d["success"]), d["latencies"]["50th"] / 1e6, d["latencies"]["99th"] / 1e6


def read_wrk(out):
    def at(p):
        m = re.search(rf"^\s+{p}(?:\.0+)?%\s+([\d.]+)(us|ms|s|m)", out, re.M)
        return float(m[1]) * UNIT[m[2]]
    return int(re.search(r"(\d+) requests in", out)[1]), at(50), at(99)


def read_oha(out):
    d = json.loads(out)
    return d["statusCodeDistribution"]["200"], d["latencyPercentiles"]["p50"] * 1e3, d["latencyPercentiles"]["p99"] * 1e3


def read_bombardier(out):
    r = json.loads(out)["result"]
    p = r["latency"]["percentiles"]
    return r["req2xx"], p["50"] / 1e3, p["99"] / 1e3


def read_h2load(out):
    return int(re.search(r"(\d+) succeeded", out)[1]), None, None  # it reports no percentiles


def read_k6(out):
    m = json.loads(out)["metrics"]
    d = m["http_req_duration"]
    return m["http_reqs"]["count"] - m["http_req_failed"]["passes"], d["p(50)"], d["p(99)"]


# The image each runs in, if not the one with all the others.
IMAGES = {"loadpump": "loadpump", "k6": "grafana/k6:2.4.0"}


def flows(conns, seconds):
    k6 = f"k6 run -q --vus {conns} --duration {seconds}s --summary-trend-stats 'p(50),p(99)' --summary-export /tmp/o.json"
    return {"loadpump": (f"loadpump -json -conns {conns} -duration {seconds}s -flow /compare/flow.jsonl", read_json),
            "k6": (f"{k6} /compare/flow.js >&2; cat /tmp/o.json", read_k6)}


def commands(url, rate, conns, seconds, threads, proto, streams):
    c, s, t = conns, seconds, threads
    tls, h2 = proto != "http", proto == "http2"
    on = lambda yes, flag: f"{flag} " if yes else ""
    at = lambda flag: f"{flag} " if rate else ""
    out = {
        "loadpump": (f"loadpump {on(tls, '-insecure')}{on(h2, f'-http2 -streams {streams}')}-json -conns {c} -duration {s}s {at(f'-rate {rate}')}{url}", read_json),
        "vegeta": (f"echo 'GET {url}' | vegeta attack {on(tls, '-insecure')}-http2={str(h2).lower()} -duration={s}s "
                   + (f"-rate={rate}/s" if rate else f"-rate=0 -workers={c} -max-workers={c}")
                   + " | vegeta report -type=json", read_vegeta),
        "oha": (f"oha {on(tls, '--insecure')}{on(h2, f'--http2 -p {streams}')}--no-tui --output-format json -w -z {s}s -c {c} {at(f'-q {rate} --latency-correction')}{url}", read_oha),
        "bombardier": (f"bombardier {on(tls, '-k')}{on(h2, '--http2')}-l -o json -p r -c {c} -d {s}s {at(f'-r {rate}')}{url}", read_bombardier),
        "h2load": (f"h2load {on(not h2, '--h1')}{on(h2, f'-m {streams}')}-t {t} -c {c} -D {s} {at(f'--rps {rate / c}')}{url}", read_h2load),
    }
    if h2 and streams > 1:
        del out["vegeta"], out["bombardier"]  # they cannot
    if h2:
        pass  # neither wrk speaks it
    elif rate:
        out["wrk2"] = (f"wrk2 -t {t} -c {c} -d {s}s -R {rate} -L {url}", read_wrk)
    else:
        out["wrk"] = (f"wrk -t {t} -c {c} -d {s}s --latency {url}", read_wrk)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("test", choices=["max", "rate", "known", "flow"])
    ap.add_argument("--proto", choices=["http", "https", "http2"], default="http", help="not for known")
    ap.add_argument("--streams", type=int, default=1, help="with http2: requests at once on each connection")
    ap.add_argument("--rate", type=int, help="default 50000, or 2000 for known")
    ap.add_argument("--conns", type=int, default=128)
    ap.add_argument("--seconds", type=int, default=5)
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--server-cpus", default="0-4")
    ap.add_argument("--tool-cpus", default="5-8")
    a = ap.parse_args()
    rate = 0 if a.test in ("max", "flow") else a.rate or (2000 if a.test == "known" else 50000)

    for tag, args in {"loadpump": [str(HERE.parent)],
                      "loadpump-compare": ["-f", str(HERE / "tools.Dockerfile"), str(HERE)],
                      "loadpump-reference": [str(HERE / "reference")]}.items():
        r = sh("docker", "build", "-q", "-t", tag, *args)
        assert r.returncode == 0, r.stderr

    known = a.test in ("known", "flow")  # on the server that counts
    cert = tempfile.mkdtemp()
    sh("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=lp-server",
       "-keyout", f"{cert}/key.pem", "-out", f"{cert}/cert.pem")
    server = ["loadpump-reference"] if known else ["-v", f"{cert}:/cert:ro", "-v", f"{HERE}/nginx.conf:/etc/nginx/nginx.conf:ro", "nginx:alpine"]
    url = "http://lp-server:8000/known" if known else "http://lp-server:80/" if a.proto == "http" else "https://lp-server:443/"
    sh("docker", "network", "create", "lp-net")
    sh("docker", "rm", "-f", "lp-server")
    r = sh("docker", "run", "-d", "--name", "lp-server", "--network", "lp-net", "--cpuset-cpus", a.server_cpus,
           "--ulimit", "nofile=65536:65536", *server)
    assert r.returncode == 0, r.stderr

    def server_cpu_us():
        return int(re.search(r"usage_usec (\d+)", sh("docker", "exec", "lp-server", "cat", "/sys/fs/cgroup/cpu.stat").stdout)[1])

    def get(path):
        return sh("docker", "run", "--rm", "--network", "lp-net", "alpine:3.25.0", "wget", "-qO-",
                  "http://lp-server:8000" + path).stdout

    rows = {}
    tools = list((flows(a.conns, a.seconds) if a.test == "flow" else
                  commands(url, rate, a.conns, a.seconds, cores(a.tool_cpus), a.proto, a.streams)).items())
    try:
        for i in range(a.rounds):
            # Another tool goes first each round, so none always runs on a cool machine.
            k = i % len(tools)
            for name, (cmd, read) in tools[k:] + tools[:k]:
                if known:
                    get("/count")  # resets it
                before = server_cpu_us()
                r = sh("docker", "run", "--rm", "--network", "lp-net", "--cpuset-cpus", a.tool_cpus, "--ulimit",
                       "nofile=65536:65536", "-v", f"{HERE}:/compare:ro", "--user", "0", "--entrypoint", "sh",
                       IMAGES.get(name, "loadpump-compare"), "-c", f"{cmd}; echo @@; cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.peak")
                served = server_cpu_us() - before
                out, _, stat = r.stdout.partition("@@")
                try:
                    n, p50, p99 = read(out)
                except Exception as e:
                    raise SystemExit(f"{name}: {e!r}\n{out[-800:]}{r.stderr[-800:]}")
                cpu_us = int(re.search(r"usage_usec (\d+)", stat)[1])
                rows.setdefault(name, []).append((n / a.seconds, p50, p99, cpu_us / n, served / n, int(get("/count")) / n if known else None,
                                                      int(stat.split()[-1]) / 2**20))
    finally:
        sh("docker", "rm", "-f", "lp-server")
        sh("docker", "network", "rm", "lp-net")

    print(f"| Tool | Requests/s | p50 ms | p99 ms (lowest to highest) | Tool CPU µs/request | Tool memory MB | Server CPU µs/request |{' Server counted |' if known else ''}")
    print(f"|---|--:|--:|--:|--:|--:|--:|{'--:|' if known else ''}")
    for name, rs in sorted(rows.items(), key=lambda kv: -statistics.median(r[0] for r in kv[1])):
        med = lambda i: statistics.median(r[i] for r in rs)
        lat = f"{med(1):.2f} | {med(2):.2f} ({min(r[2] for r in rs):.2f} to {max(r[2] for r in rs):.2f})" if rs[0][1] is not None else "– | –"
        print(f"| {name} | {med(0):,.0f} | {lat} | {med(3):.1f} | {med(6):.0f} | {med(4):.1f} |" + (f" {med(5):.2%} |" if known else ""))


if __name__ == "__main__":
    main()
