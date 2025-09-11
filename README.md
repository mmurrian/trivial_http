# Performance comparison of Rust Active-Web [benchmark](https://github.com/antonputra/tutorials/tree/main/lessons/265/app-rust) against a purpose-built C++ [implementation](https://github.com/mmurrian/trivial_http).

[This](https://youtu.be/5-sDEDBJPlY) YouTube video claims to show performance differences between "Rust" and "C++" by benchmarking two HTTP server implementations serving static HTTP GET requests. The Rust implementation uses Actix-Web. The C++ implementation uses example code from Boost.Beast.

It should be noted that Actix-Web is a complete, off-the-shelf web server implementation that, rumor has it, authors have designed to maximize performance on these benchmarks. Boost.Beast and Boost.Asio are more general purpose library components that, yes, can be pieced together to implement a functional HTTP server. But they are simply not designed to be maximally fast at this one thing.

If "maximum speed/efficiency serving static HTTP GET requests and nothing else" was needed in production, I wouldn't use either Boost.Beast/Asio or Actix-Web. A capable developer could (and would) write a barebones HTTP server in a day and optimize it to do exactly that.

What follows are my own benchmarks of `app-rust` against `trivial_http`. Test conditions are otherwise identical. Same host computer. Same number of server threads (2) loaded to 100% CPU usage. Same benchmarking tool/configuration.

# Bottom line

**+44.5% improvement** over "Rust" with just a few hours effort.

No, `trivial_http` obviously isn't a complete (or even very good) HTTP implementation. But it does what was benchmarked. So, if you actually need what was benchmarked and you have a few hours available to work on it, "Rust" can be easily beaten by "C++"! *gasp*

... because this isn't about language differences. It's about two different pieces of software, with different design goals, and different levels of effort put into them.

# app-rust benchmark

```
wrk -t 4 -c 1000 -d 120s http://localhost:8080/api/v3/ticker/bookTicker

Running 2m test @ http://localhost:8080/api/v3/ticker/bookTicker
  4 threads and 1000 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency     2.44ms  135.45us   8.91ms   93.34%
    Req/Sec   103.02k     2.46k  107.34k    84.23%
  49209565 requests in 2.00m, 15.81GB read
Requests/sec: 410009.88
Transfer/sec:    134.90MB
```

# trivial_http benchmark

```
wrk -t 4 -c 1000 -d 120s http://localhost:8080/api/v3/ticker/bookTicker

Running 2m test @ http://localhost:8080/api/v3/ticker/bookTicker
  4 threads and 1000 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency     1.68ms   94.42us   5.18ms   86.64%
    Req/Sec   148.93k     3.21k  156.09k    85.52%
  71151138 requests in 2.00m, 23.46GB read
Requests/sec: 592686.84
Transfer/sec:    200.09MB
```

# Compilation

It's a single C++ source file without no third-party dependencies. Compile it on a Linux machine with a C++17 compiler.

`g++ trivial_http.cpp -O3 -std=c++17 -o trivial_http`