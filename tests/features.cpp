// Test servers for trivial_http's server features (driven by features.py).
#define main trivial_main
#include "../trivial_http.cpp"
#undef main
#include <chrono>

using namespace std::chrono_literals;
static std::atomic<int> g_last_send{-1};

static void hello(const th::Request&, th::Response& r) { r.body = "hello"; }

template <class F>
static void after(std::chrono::milliseconds d, F f) {
  std::thread([d, f] { std::this_thread::sleep_for(d); f(); }).detach();
}

static void serve_in_thread(th::Options o, std::function<void(th::Server&)> setup) {
  std::thread([o, setup] {
    th::Options opt = o;
    opt.handle_signals = false;
    th::Server s(opt);
    setup(s);
    s.serve();
  }).detach();
}

int main(int argc, char** argv) {
  const std::string mode = argc > 1 ? argv[1] : "main";
  if (mode == "accept") {  // out of descriptors: accepting pauses, no spinning
    rlimit rl{64, 64};
    setrlimit(RLIMIT_NOFILE, &rl);
    th::Options o;
    o.port = 18320;
    o.threads = 1;
    o.max_connections = 0;
    th::Server s(o);
    s.get("/", hello);
    return s.serve();
  }
  if (mode == "stuck") {  // a request never answered: the shutdown deadline
    th::Options o;
    o.port = 18321;
    o.threads = 1;
    o.reply_timeout_ms = 0;
    o.shutdown_timeout_ms = 1000;
    th::Server s(o);
    s.get("/stuck", [](const th::Request&, th::Response& r) { (void)r.later(); });
    return s.serve();
  }

  th::Options o;
  o.threads = 1;
  o.port = 18311;
  serve_in_thread(o, [](th::Server& s) {
    s.get("/", hello);
    s.fallback([](const th::Request& q, th::Response& r) {
      r.scratch() = "fallback " + std::string(q.method) + " " + std::string(q.path);
      r.body = r.scratch();
    });
  });
  o.port = 18312;
  o.max_connections = 3;
  serve_in_thread(o, [](th::Server& s) { s.get("/", hello); });
  o.max_connections = 10000;
  o.port = 18313;
  o.body_budget = 1000;
  serve_in_thread(o, [](th::Server& s) {
    s.post("/echo", [](const th::Request& q, th::Response& r) { r.body = q.body; });
  });
  o.body_budget = 256 << 20;
  o.port = 18314;
  o.min_rate = 1000;
  o.rate_grace_ms = 1000;
  serve_in_thread(o, [](th::Server& s) {
    s.post("/echo", [](const th::Request& q, th::Response& r) { r.body = q.body; });
  });
  o.min_rate = 240;
  o.rate_grace_ms = 5000;
  o.port = 18315;
  o.memory_ceiling = 1;
  serve_in_thread(o, [](th::Server& s) { s.get("/", hello); });

  th::Options m;
  m.port = 18310;
  m.threads = 2;
  m.reply_timeout_ms = 1000;
  m.shutdown_timeout_ms = 3000;
  th::Server s(m);
  s.get("/", hello);
  s.get("/later", [](const th::Request&, th::Response& r) {
    th::Reply reply = r.later();
    after(50ms, [reply] { reply.send(200, "later"); });
  });
  s.get("/later-now", [](const th::Request&, th::Response& r) {
    r.later().send(201, "sent before the handler returned");
  });
  s.get("/never", [](const th::Request&, th::Response& r) { (void)r.later(); });
  s.get("/later-slow", [](const th::Request&, th::Response& r) {
    th::Reply reply = r.later();
    after(500ms, [reply] { g_last_send = reply.send(200, "too late") ? 1 : 0; });
  });
  s.get("/last-send", [](const th::Request&, th::Response& r) {
    r.scratch() = std::to_string(g_last_send.load());
    r.body = r.scratch();
  });
  s.get("/inflight", [](const th::Request&, th::Response& r) {
    th::Reply reply = r.later();
    after(300ms, [reply] { reply.send(200, "finished"); });
  });
  s.get("/throw", [](const th::Request&, th::Response&) { throw std::runtime_error("boom"); });
  s.get("/headers", [](const th::Request&, th::Response& r) {
    r.header("X-Test", "1").header("Content-Type", "text/html");
    r.body = "<b>hi</b>";
  });
  s.get("/bad-header", [](const th::Request&, th::Response& r) { r.header("X-Bad", "a\r\nb"); });
  s.get("/peer", [](const th::Request& q, th::Response& r) {
    r.scratch() = q.peer();
    r.body = r.scratch();
  });
  s.get("/param", [](const th::Request& q, th::Response& r) {
    r.scratch() = q.param("name").value_or("(none)") + "|" + q.param("missing").value_or("(none)");
    r.body = r.scratch();
  });
  s.get("/quit", [&s](const th::Request&, th::Response& r) {
    s.close();
    r.body = "bye";
  });
  const int rc = s.serve();
  std::printf("main server returned %d\n", rc);
  std::fflush(stdout);
  std::_Exit(rc);
}
