# trivial_http

A small, fast HTTP/1.1 server for Linux, in one C++17 file with no dependencies: a small server library (`namespace th`) and, at the end of the file, a program that serves with it.

The core is one epoll event loop per thread, each with its own `SO_REUSEPORT` listening socket. Sockets are non-blocking and edge-triggered; every complete request a read brings is answered, and the answers go out in one write.

## Build and run

```sh
g++ -O3 -std=c++17 -pthread trivial_http.cpp -o trivial_http

./trivial_http                   # port 8080, one event loop per CPU available
./trivial_http 18301 4           # port 18301, 4 event loops
./trivial_http --host=:: 8080    # IPv6 and IPv4
```

The program answers `GET /` with `hello` and `POST /echo` with the request's body. SIGINT, SIGTERM and SIGHUP stop it gracefully: no new connections, the requests in flight answered, then it exits.

## The library

Routes are registered on a `th::Server` in `main` (the program at the end of `trivial_http.cpp`):

```cpp
th::Options options;               // every limit below has a default
options.port = 8080;
th::Server server(options);

server.get("/", [](const th::Request&, th::Response& res) {
  res.body = "hello";              // text/plain; charset=utf-8 unless set
});

server.post("/echo", [](const th::Request& req, th::Response& res) {
  res.content_type = "application/octet-stream";
  res.body = req.body;             // de-chunked when it came chunked
});

server.get("/report", [](const th::Request& req, th::Response& res) {
  std::string who = req.peer();    // read what the answer needs now
  th::Reply reply = res.later();   // then answer from any thread
  std::thread([reply, who] { reply.send(200, "report for " + who); }).detach();
});

return server.serve();
```

| Type | What it offers |
| --- | --- |
| `th::Server` | `get`, `post`, `put`, `del`, `patch`, `route(method, path, handler)`, `fallback(handler)`; `listen()` and `port()` (port 0 picks a free one); `serve()`; `close()` from any thread or a signal handler |
| `th::Request` | `method`, `target`, `path`, `query`, `body`, `minor_version`, `keep_alive`, the header lines (`headers`, `num_headers`); `header(name)` (any case), `param(name)` (form-decoded), `peer()` |
| `th::Response` | `status`, `content_type`, `body`; `header(name, value)` (validated: a token name, no control characters; Content-Length, Transfer-Encoding and Connection are the server's); `scratch()`, a per-thread buffer to build a body in; `later()` |
| `th::Reply` | `send(status, body, content_type, headers)` from any thread; false when the request was answered already or its client is gone |

A handler that throws is answered 500 and the server goes on. Handlers run on the event loop's thread and must not block it: slow work goes to another thread and answers through `later()`.

| `th::Options` | Default | Past it |
| --- | --- | --- |
| `max_body` | 1 MiB (at most 1 GiB) | 413 |
| `idle_timeout_ms` | 30000 | closed |
| `head_timeout_ms`: a request head's first byte to its end | 10000 | 408 |
| `min_rate`, `rate_grace_ms`: bytes per second a body must arrive at, and answers must be read at, over each window | 240, 5000 | 408 (a body), closed (a reader) |
| `body_budget`: what the bodies all connections wait for may hold together | 256 MiB | 503 |
| `memory_ceiling`: resident memory | 90% of the cgroup's limit, off without one | 503 |
| `max_connections` | 10000 (at most the descriptor limit less 64 and 8 a loop) | the longest idle connection is closed |
| `shutdown_timeout_ms`: how long `close()` waits for what is in flight | 30000 | closed |
| `reply_timeout_ms`: how long an answer given later may take | 30000 | 503 |

Each limit but `max_body` is turned off by 0.

## What it implements

HTTP/1.1 as RFC 9110 and RFC 9112 describe it for an origin server:

- request parsing with validation: the request line, header fields (token names, no control characters, no obs-fold, no whitespace before the colon); a 16 KiB head and 64 header fields (431, or 414 for a target), 505 for HTTP/2 and later
- persistent connections: the HTTP/1.1 and HTTP/1.0 defaults and the Connection token list; after "Connection: close" the connection is closed gracefully (lingering close)
- pipelining, and requests split across reads at any byte
- request bodies: Content-Length, and the chunked transfer coding with extensions and trailers; "Expect: 100-continue" (417 for any other expectation; ignored in HTTP/1.0)
- request smuggling defenses: a repeated or invalid Content-Length, Content-Length beside Transfer-Encoding, Transfer-Encoding in HTTP/1.0, an unknown transfer coding (501), chunked not last, a missing, repeated or invalid Host, bounded chunk lines
- origin-form and absolute-form targets, the query split off the path
- routing on method and exact path; HEAD answered by the GET route without its body; 404; 405 with Allow
- backpressure: a client that does not read its answers is not read from
- new connections spread evenly over the event loops: a loop that accepts one while it holds two or more than the least loaded loop hands it over
- running out of file descriptors pauses accepting for a second instead of spinning

Not implemented: TLS, HTTP/2, HTTP/3, WebSockets, response compression.

## Tests

```sh
./trivial_http 18303 2 &
python3 tests/conformance.py trivial=18303 --slow   # 62 raw-request cases
python3 tests/backpressure.py 18303 $!              # a client that does not read
kill %1

g++ -O2 -std=c++17 -pthread tests/features.cpp -o features
python3 tests/features.py ./features                # the server features above
```

`conformance.py` sends the same raw requests to every server it is given (each must route `GET /` and `POST /echo`) and prints their answers side by side with what the RFCs ask for. All of the above also pass with `-fsanitize=address,undefined` and with `-fsanitize=thread`.

## Compared with Avant's `std.http`

[Avant](https://github.com/avant-lang/avant) is a compiled, garbage-collected language; its standard library's HTTP server (`std.http`, an event loop per thread on uSockets and picohttpparser) is benchmarked in its README against h2o, hyper, fasthttp and others, with the goal of being "at least as fast as the fastest server measured on the same machine". The comparison below uses Avant's own harness (`bench/http/run.sh`) with a `trivial` row added.

### Features

Both servers answer the benchmark's request (`GET /`) with the same 84 bytes (`Content-Type: text/plain; charset=utf-8`, `Content-Length`, no `Date`, no `Server`), and both pass the harness's correctness checks (`run.sh check`: exact bytes, 16 pipelined requests, the same cut in two writes at 8 places, 200 rounds of 16, 1,000 keep-alive requests, a client that closes with answers unread, the stop).

| Server side | Avant `std.http` 0.71.0 | trivial_http |
| --- | --- | --- |
| Keep-alive, pipelining with one write per batch, requests split across reads | yes | yes |
| Validation and smuggling defenses (Content-Length, Host, obs-fold, control characters) | yes | yes |
| Content-Length bodies, 100-continue, 413 | yes | yes |
| Chunked request bodies | answered 411 | decoded (extensions, trailers) |
| HEAD | 404 | the GET route, without its body |
| 405 with Allow | 404 | yes |
| Routes on method and exact path, a fallback | yes | yes |
| A failing handler answers 500, the server goes on | yes (a trap) | yes (an exception) |
| Answering later from another thread, with a reply timeout | yes | yes |
| Idle, head, minimum rate, body budget, memory ceiling, connection limit, shutdown timeout | yes | yes, same defaults |
| Graceful close from any thread; accept backoff when out of descriptors | yes | yes |
| Headers, query parameters and peer address of a request | yes | yes |
| WebSockets on the same port | yes | no |
| HTTP and WebSocket clients, timers, Unix sockets, pre-forked workers | yes | no |

`tests/conformance.py` with `bench/avant_conformance_server.av` (Avant's server with the same two routes): trivial_http answers 62 of 62 cases as RFC 9110/9112 ask, Avant 45. Avant's 17 differences: every request with a Transfer-Encoding is answered 411 (12 cases, a documented choice); HEAD is routed as its own method (`HEAD /` gets 404 with a body), and a 413 answer to HEAD carries a body; an absolute-form target gets 404; a non-ASCII byte in the target is accepted; an HTTP/1.0 request gets `100 Continue`.

### Throughput

Requests per second, the median of 3 runs (5 for C and C1) with min–max; each run is a fresh server, a checked request, a 2-second warm-up and the measured load, the order of the two servers alternating.

| Method | Load (`wrk`) | Avant | trivial_http | |
| --- | --- | ---: | ---: | --- |
| A | 64 connections, 4 threads | 1,353,512 (1.34–1.35M) | 1,344,523 (1.26–1.35M) | −0.7% |
| A8 | 256 connections, 8 threads | 2,511,175 (2.45–2.52M) | 2,531,281 (2.53–2.57M) | +0.8% |
| B | 900 connections, 16 pipelined, 8 threads | 28,691,084 (28.6–29.0M) | 28,277,671 (28.3–28.6M) | −1.4% |
| **C** | **B, the server on 4 pinned cores** | **16,514,965 (16.3–16.6M)** | **21,071,126 (20.9–21.5M)** | **+27.6%** |
| B1 | 900 connections, 8 threads | 2,430,683 (2.34–2.61M) | 2,724,655 (2.56–2.78M) | +12% |
| C1 | B1, the server on 4 pinned cores | 1,638,617 (1.63–1.64M) | 1,627,615 (1.28–1.64M) | −0.7% |

Peak memory was lower for trivial_http under every method: 4.6–5.3 MB against 5.7–8.4 MB. Under B it used 5.6 cores of CPU against Avant's 7.1 for nearly the same throughput. Under C its median latency was 356 µs against 461 µs.

How to read them:

- A, A8, B and B1 leave the server unpinned on 24 cores beside `wrk`, and `wrk` runs out of CPU first: the two servers finish within the run-to-run variation (B1 measured +2% in another session).
- C and C1 give the server 4 cores of its own, and they are busy (1–5% idle): these measure what a request costs the server. With 16 requests per write (C), trivial_http answers 28% more. Without pipelining (C1), the kernel's share of a request is so large that the two tie.
- Avant's README publishes A8 and B (on a 2.4 GHz EPYC, where server and `wrk` compete for cores). C1 is not one of Avant's methods; it was added for this comparison.
- The machine is a desktop with other work on it. The two C1 runs at 1.28M coincide with background load (a batch job's threads were seen on the server's cores during such a dip); in 42 later C1 runs of the same shape on a quieter machine, none went below 1.54M.

### Where the time goes

`perf` (as root, the server's 4 cores, during C and C1):

| Per request, on the server's cores | Avant | trivial_http |
| --- | ---: | ---: |
| C: user space (the server's own code) | 84 ns | 31 ns |
| C: kernel (syscalls, TCP, loopback, firewall) | 151 ns | 149 ns |
| C1: user space | 184 ns | 103 ns |
| C1: kernel | 2.27 µs | 2.29 µs |

The two servers make the same system calls (`epoll_wait`, `recv`, `send` with one write per batch) and cost the kernel the same per request; the difference is the user-space code. With 16 requests per write, user space is 84 of Avant's 235 ns per request and 31 of trivial_http's 180 ns; without pipelining the kernel's work for each request's packets is 95% of either's cost. On this machine the kernel's 149 ns per pipelined request alone bounds any server to about 26.8M requests a second under C: trivial_http reaches 79% of that, Avant 62%. (About a fifth of the kernel's time here is the nftables firewall, which sees every loopback packet.)

### Setup

- Intel Core Ultra 9 285K (8 P-cores, 16 E-cores, no SMT), Arch Linux, kernel 7.3.7, `wrk` f8eb608, measured 2026-12-09.
- Avant 0.71.0 (d6b59d5), `bench/http/avant_server.av` built with `avant compile --release`. trivial_http built with `g++ -O3 -std=c++17`, no `-march` (Avant's runtime is built `-O3` without one too).
- C and C1: the server on P-cores 0–3 (4 threads), `wrk` on cores 4–11 (`HTTP_BENCH_SERVER_CPUS=0-3 HTTP_BENCH_WRK_CPUS=4-11`; the harness's defaults assume an 8-core machine with SMT).
- The numbers are from this code before two later changes: the connection hand-off between event loops (in a separate A/B: +1.8% median under C1, no change under A, B or C) and code-review fixes for edge cases.

### Reproducing

```sh
git clone https://github.com/avant-lang/avant && cd avant
git checkout d6b59d5                                  # release 0.71.0
git apply ../trivial_http/bench/avant-bench-http.patch

mkdir -p /tmp/hb
avant compile bench/http/avant_server.av /tmp/hb/avant_server --release
g++ -O3 -std=c++17 -pthread ../trivial_http/trivial_http.cpp -o /tmp/hb/trivial_http
export HTTP_BENCH_BUILD=/tmp/hb HTTP_BENCH_NO_BUILD=1

sh bench/http/run.sh check avant trivial
for m in A A8 B B1; do METHOD=$m sh bench/http/run.sh avant trivial; done
export HTTP_BENCH_SERVER_CPUS=0-3 HTTP_BENCH_WRK_CPUS=4-11 HTTP_BENCH_RUNS=5
for m in C C1; do METHOD=$m sh bench/http/run.sh avant trivial; done
python3 bench/http/tables.py /tmp/hb/out
```

The patch adds the `trivial` row (stopped with SIGTERM, as the harness stops h2o and Valk) and the C1 method to `bench/http/run.sh` and `tables.py`.

## License

GNU Affero General Public License v3 or later ([LICENSE.txt](LICENSE.txt)).
