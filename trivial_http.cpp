/*
    trivial_http - a small, fast HTTP/1.1 server
    Copyright (C) 2025-2026 Matthew Murrian

    This program is free software: you can redistribute it and/or modify
    it under the terms of the GNU Affero General Public License as published
    by the Free Software Foundation, either version 3 of the License, or
    (at your option) any later version.

    This program is distributed in the hope that it will be useful,
    but WITHOUT ANY WARRANTY; without even the implied warranty of
    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
    GNU Affero General Public License for more details.

    You should have received a copy of the GNU Affero General Public License
    along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

// trivial_http is an HTTP/1.1 server (RFC 9110, RFC 9112) in one file: a small
// library (namespace th) and, at the end, the program that serves with it.
//
// The core is one epoll event loop per thread, each with its own SO_REUSEPORT
// listening socket. Sockets are non-blocking and edge-triggered; every complete
// request a read brings is answered, and the answers go out in one write. A
// loop that accepts a connection while it holds two or more than the least
// loaded loop hands it over, so connections stay evenly spread.
//
// Protocol
//   - request parsing with validation: the request line, header fields (token
//     names, no control characters, no obs-fold, no whitespace before the
//     colon), a 16 KiB head and 64 header fields (431), 505 for HTTP/2 and up
//   - persistent connections: the HTTP/1.1 and HTTP/1.0 defaults and the
//     Connection token list; "Connection: close" answered, then the connection
//     closed gracefully (lingering close)
//   - pipelining, and requests split across reads at any byte
//   - request bodies: Content-Length and the chunked transfer coding (with
//     extensions and trailers), a size limit (413), "Expect: 100-continue"
//     (417 for any other expectation; ignored in HTTP/1.0)
//   - request smuggling defenses: a repeated or invalid Content-Length,
//     Content-Length beside Transfer-Encoding, Transfer-Encoding in HTTP/1.0,
//     an unknown transfer coding (501), chunked not last, a missing, repeated
//     or invalid Host, bounded chunk lines
//   - origin-form and absolute-form targets; the query split off the path
//   - HEAD answered by the GET route without its body; 404; 405 with Allow
//
// Server
//   - routes on method and exact path, and an optional fallback; handlers are
//     closures; an exception in a handler answers 500 and the server goes on
//   - answering later: a handler takes a Reply and returns at once; any thread
//     sends the answer (503 when none comes in time), and the connection's
//     next requests wait, in order
//   - limits: an idle timeout; a head timeout (408); a minimum rate for request
//     bodies (408) and for clients reading answers (closed); a budget for the
//     bodies all connections wait for together (503); a memory ceiling (503);
//     a connection limit (the longest idle connection makes room); a client
//     that does not read its answers is not read from
//   - running out of file descriptors pauses accepting instead of spinning
//   - close() from any thread, or SIGINT / SIGTERM / SIGHUP: no new
//     connections, the requests in flight answered, then serve() returns (at
//     the latest after the shutdown timeout)
//
// Not supported: TLS, HTTP/2, HTTP/3, WebSockets, compression.

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sched.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#ifdef __SSE2__
#include <emmintrin.h>
#endif

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#define LIKELY(x) __builtin_expect(!!(x), 1)
#define UNLIKELY(x) __builtin_expect(!!(x), 0)

namespace th {

// ---------------------------------------------------------------------------
// Options and fixed limits

struct Options {
  std::string host = "0.0.0.0";  // an address; "::" for IPv6 and IPv4
  uint16_t port = 8080;          // 0: the system picks one (Server::port)
  int threads = 0;               // event loops; 0: one per CPU available
  bool handle_signals = true;    // SIGINT, SIGTERM, SIGHUP call close()

  size_t max_body = 1024 * 1024;  // a request body: 413 past it (at most, and 0: 1 GiB)

  // Every limit below is on by default; 0 turns it off.
  int64_t idle_timeout_ms = 30000;         // no bytes in or out: closed
  int64_t head_timeout_ms = 10000;         // a request head's first byte to its end: 408
  uint32_t min_rate = 240;                 // bytes per second a request body must arrive
  int64_t rate_grace_ms = 5000;            // at, and answers leave at, over each window
  int64_t body_budget = 256LL << 20;       // what the bodies all connections wait for may hold: 503
  int64_t memory_ceiling = -1;             // resident memory: new requests 503 (-1: 90% of the cgroup's limit)
  int64_t max_connections = 10000;         // at most the descriptor limit less 64 and 8 a loop
  int64_t shutdown_timeout_ms = 30000;     // close() waits this long for what is in flight
  int64_t reply_timeout_ms = 30000;        // an answer given later: 503 past it
};

constexpr size_t kReadBufSize = 64 * 1024;   // per loop thread
constexpr size_t kCorkMax = 64 * 1024;       // answers batched before a write
constexpr size_t kMaxHeadBytes = 16 * 1024;  // request line + header section
constexpr size_t kMaxHeaders = 64;
constexpr size_t kMaxBodyCap = size_t(1) << 30;  // the largest max_body
constexpr size_t kMaxChunkLine = 4096;           // chunk-size and extensions
constexpr int64_t kLingerMs = 2000;  // after the last answer of a closing connection
constexpr int kSweepMs = 1000;       // how often timeouts are checked
constexpr int kMaxEvents = 512;

// ---------------------------------------------------------------------------
// Character classes (RFC 9110 5.6.2 token, 4.1 request-target, 5.5 field
// value, RFC 3986 host)

enum : uint8_t { kToken = 1, kTarget = 2, kValue = 4, kHost = 8, kHex = 16 };

struct CharClasses {
  uint8_t c[256];
  constexpr CharClasses() : c{} {
    for (int i = 0; i < 256; ++i) {
      const bool digit = i >= '0' && i <= '9';
      const bool alpha = (i >= 'a' && i <= 'z') || (i >= 'A' && i <= 'Z');
      const bool tsym = i == '!' || i == '#' || i == '$' || i == '%' ||
                        i == '&' || i == '\'' || i == '*' || i == '+' ||
                        i == '-' || i == '.' || i == '^' || i == '_' ||
                        i == '`' || i == '|' || i == '~';
      const bool hsym = i == '-' || i == '.' || i == '_' || i == '~' ||
                        i == '%' || i == '!' || i == '$' || i == '&' ||
                        i == '\'' || i == '(' || i == ')' || i == '*' ||
                        i == '+' || i == ',' || i == ';' || i == '=' ||
                        i == ':' || i == '[' || i == ']';
      uint8_t f = 0;
      if (digit || alpha || tsym) f |= kToken;
      if (i > 0x20 && i < 0x7f) f |= kTarget;
      if ((i >= 0x20 && i != 0x7f) || i == '\t') f |= kValue;
      if (digit || alpha || hsym) f |= kHost;
      if (digit || (i >= 'a' && i <= 'f') || (i >= 'A' && i <= 'F')) f |= kHex;
      c[i] = f;
    }
  }
};
constexpr CharClasses kCC{};

inline bool is(uint8_t cls, char ch) { return (kCC.c[uint8_t(ch)] & cls) != 0; }

inline char lower(char c) { return (c >= 'A' && c <= 'Z') ? char(c + 32) : c; }

inline unsigned hex_value(char c) {
  return c <= '9' ? unsigned(c - '0') : unsigned(lower(c) - 'a' + 10);
}

// Case-insensitive compare against a lower-case literal.
inline bool ieq(std::string_view a, std::string_view lower_lit) {
  if (a.size() != lower_lit.size()) return false;
  for (size_t i = 0; i < a.size(); ++i)
    if (lower(a[i]) != lower_lit[i]) return false;
  return true;
}

// Calls f(element) for each element of a comma-separated list
// (RFC 9110 5.6.1), empty elements skipped.
template <class F>
void for_each_token(std::string_view v, F&& f) {
  size_t i = 0;
  const size_t n = v.size();
  while (i < n) {
    while (i < n && (v[i] == ' ' || v[i] == '\t' || v[i] == ',')) ++i;
    const size_t s = i;
    while (i < n && v[i] != ',') ++i;
    size_t e = i;
    while (e > s && (v[e - 1] == ' ' || v[e - 1] == '\t')) --e;
    if (e > s) f(v.substr(s, e - s));
  }
}

// The first byte at or after p that may not appear in a field value.
inline const char* scan_value(const char* p, const char* end) {
#ifdef __SSE2__
  const __m128i k1f = _mm_set1_epi8(0x1f);
  const __m128i ktab = _mm_set1_epi8('\t');
  const __m128i kdel = _mm_set1_epi8(0x7f);
  while (end - p >= 16) {
    const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
    __m128i ctl = _mm_cmpeq_epi8(_mm_max_epu8(v, k1f), k1f);  // v <= 0x1f
    ctl = _mm_andnot_si128(_mm_cmpeq_epi8(v, ktab), ctl);
    const int m = _mm_movemask_epi8(_mm_or_si128(ctl, _mm_cmpeq_epi8(v, kdel)));
    if (m != 0) return p + __builtin_ctz(m);
    p += 16;
  }
#endif
  while (p < end && is(kValue, *p)) ++p;
  return p;
}

// The first byte at or after p that may not appear in a request-target; *q is
// set to the first '?' before it (left alone when there is none).
inline const char* scan_target(const char* p, const char* end, const char** q) {
#ifdef __SSE2__
  const __m128i k20 = _mm_set1_epi8(0x20);
  const __m128i k7f = _mm_set1_epi8(0x7f);
  const __m128i kq = _mm_set1_epi8('?');
  while (end - p >= 16) {
    const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
    const __m128i lo = _mm_cmpeq_epi8(_mm_max_epu8(v, k20), k20);  // v <= 0x20
    const __m128i hi = _mm_cmpeq_epi8(_mm_min_epu8(v, k7f), k7f);  // v >= 0x7f
    const int m = _mm_movemask_epi8(_mm_or_si128(lo, hi));
    int qm = _mm_movemask_epi8(_mm_cmpeq_epi8(v, kq));
    if (m != 0) {
      qm &= (1 << __builtin_ctz(m)) - 1;  // only a '?' inside the target
      if (qm != 0 && *q == nullptr) *q = p + __builtin_ctz(qm);
      return p + __builtin_ctz(m);
    }
    if (qm != 0 && *q == nullptr) *q = p + __builtin_ctz(qm);
    p += 16;
  }
#endif
  while (p < end && is(kTarget, *p)) {
    if (*p == '?' && *q == nullptr) *q = p;
    ++p;
  }
  return p;
}

// Percent-decodes s; with form, '+' is a space (as in a query or an
// application/x-www-form-urlencoded body). A '%' not followed by two hex
// digits is kept as it is.
std::string percent_decode(std::string_view s, bool form) {
  std::string out;
  out.reserve(s.size());
  for (size_t i = 0; i < s.size(); ++i) {
    const char c = s[i];
    if (c == '%' && i + 2 < s.size() && is(kHex, s[i + 1]) && is(kHex, s[i + 2])) {
      out.push_back(char(hex_value(s[i + 1]) * 16 + hex_value(s[i + 2])));
      i += 2;
    } else if (form && c == '+') {
      out.push_back(' ');
    } else {
      out.push_back(c);
    }
  }
  return out;
}

// ---------------------------------------------------------------------------
// Buffers

struct Buffer {
  char* data = nullptr;
  size_t len = 0;
  size_t cap = 0;

  Buffer() = default;
  Buffer(const Buffer&) = delete;
  Buffer& operator=(const Buffer&) = delete;
  ~Buffer() { std::free(data); }

  void reserve(size_t need) {
    if (LIKELY(need <= cap)) return;
    size_t c = cap ? cap : 4096;
    while (c < need) c *= 2;
    char* d = static_cast<char*>(std::realloc(data, c));
    if (d == nullptr) {
      std::perror("realloc");
      std::abort();
    }
    data = d;
    cap = c;
  }
  void append(const char* p, size_t n) {
    reserve(len + n);
    std::memcpy(data + len, p, n);
    len += n;
  }
  void consume(size_t n) {
    if (n >= len) {
      len = 0;
    } else if (n > 0) {
      std::memmove(data, data + n, len - n);
      len -= n;
    }
  }
  void release() {
    std::free(data);
    data = nullptr;
    len = cap = 0;
  }
};

inline char* put(char* w, std::string_view s) {
  if (s.empty()) return w;  // an empty view's data() may be null
  std::memcpy(w, s.data(), s.size());
  return w + s.size();
}

inline char* put_uint(char* w, uint64_t v) {
  char tmp[20];
  int n = 0;
  do {
    tmp[n++] = char('0' + v % 10);
    v /= 10;
  } while (v != 0);
  while (n > 0) *w++ = tmp[--n];
  return w;
}

// ---------------------------------------------------------------------------
// Responses on the wire

std::string_view status_line(int status) {
  switch (status) {
    case 200: return "HTTP/1.1 200 OK\r\n";
    case 201: return "HTTP/1.1 201 Created\r\n";
    case 202: return "HTTP/1.1 202 Accepted\r\n";
    case 204: return "HTTP/1.1 204 No Content\r\n";
    case 301: return "HTTP/1.1 301 Moved Permanently\r\n";
    case 302: return "HTTP/1.1 302 Found\r\n";
    case 303: return "HTTP/1.1 303 See Other\r\n";
    case 304: return "HTTP/1.1 304 Not Modified\r\n";
    case 307: return "HTTP/1.1 307 Temporary Redirect\r\n";
    case 308: return "HTTP/1.1 308 Permanent Redirect\r\n";
    case 400: return "HTTP/1.1 400 Bad Request\r\n";
    case 401: return "HTTP/1.1 401 Unauthorized\r\n";
    case 403: return "HTTP/1.1 403 Forbidden\r\n";
    case 404: return "HTTP/1.1 404 Not Found\r\n";
    case 405: return "HTTP/1.1 405 Method Not Allowed\r\n";
    case 408: return "HTTP/1.1 408 Request Timeout\r\n";
    case 409: return "HTTP/1.1 409 Conflict\r\n";
    case 411: return "HTTP/1.1 411 Length Required\r\n";
    case 413: return "HTTP/1.1 413 Content Too Large\r\n";
    case 414: return "HTTP/1.1 414 URI Too Long\r\n";
    case 415: return "HTTP/1.1 415 Unsupported Media Type\r\n";
    case 417: return "HTTP/1.1 417 Expectation Failed\r\n";
    case 422: return "HTTP/1.1 422 Unprocessable Content\r\n";
    case 429: return "HTTP/1.1 429 Too Many Requests\r\n";
    case 431: return "HTTP/1.1 431 Request Header Fields Too Large\r\n";
    case 500: return "HTTP/1.1 500 Internal Server Error\r\n";
    case 501: return "HTTP/1.1 501 Not Implemented\r\n";
    case 502: return "HTTP/1.1 502 Bad Gateway\r\n";
    case 503: return "HTTP/1.1 503 Service Unavailable\r\n";
    case 504: return "HTTP/1.1 504 Gateway Timeout\r\n";
    case 505: return "HTTP/1.1 505 HTTP Version Not Supported\r\n";
    default: return {};
  }
}

std::string_view reason_text(int status) {
  const std::string_view s = status_line(status);
  return s.empty() ? std::string_view{} : s.substr(13, s.size() - 15);
}

constexpr std::string_view kTextPlain = "text/plain; charset=utf-8";

// An upper bound of what put_response writes.
inline size_t response_bound(std::string_view ctype, std::string_view headers,
                             std::string_view body) {
  return 160 + ctype.size() + headers.size() + body.size();
}

// Writes a response at w and returns its end. A status that is not a final
// answer (200 to 599) is written as 500. headers: lines ending in CRLF.
// head_only: the answer to HEAD (the Content-Length a GET would have, no
// body).
char* put_response(char* w, int status, std::string_view ctype,
                   std::string_view headers, std::string_view body,
                   bool keep_alive, int minor_version, bool head_only) {
  if (UNLIKELY(status < 200 || status > 599)) status = 500;
  const std::string_view line = status_line(status);
  if (LIKELY(!line.empty())) {
    w = put(w, line);
  } else {
    w = put(w, "HTTP/1.1 ");
    w = put_uint(w, uint64_t(status));
    w = put(w, " Status\r\n");
  }
  const bool bodiless = status == 204 || status == 304;
  if (!ctype.empty() && !bodiless) {
    w = put(w, "Content-Type: ");
    w = put(w, ctype);
    w = put(w, "\r\n");
  }
  w = put(w, headers);
  if (!bodiless) {
    w = put(w, "Content-Length: ");
    w = put_uint(w, body.size());
    w = put(w, "\r\n");
  }
  if (!keep_alive) {
    w = put(w, "Connection: close\r\n");
  } else if (minor_version == 0) {
    w = put(w, "Connection: keep-alive\r\n");
  }
  w = put(w, "\r\n");
  if (!bodiless && !head_only) w = put(w, body);
  return w;
}

void write_response(Buffer& out, int status, std::string_view ctype,
                    std::string_view headers, std::string_view body,
                    bool keep_alive, int minor_version, bool head_only) {
  out.reserve(out.len + response_bound(ctype, headers, body));
  char* const e = put_response(out.data + out.len, status, ctype, headers, body,
                               keep_alive, minor_version, head_only);
  out.len = size_t(e - out.data);
}

// Appends the header line "name: value" to lines, or for a Content-Type sets
// *ctype. Throws std::invalid_argument for a name that is not a token, a
// value with a control character, or a header the server writes itself.
void add_header(std::string& lines, std::string& ctype, std::string_view name,
                std::string_view value) {
  if (name.empty()) throw std::invalid_argument("a header with an empty name");
  for (char c : name)
    if (!is(kToken, c))
      throw std::invalid_argument("header name \"" + std::string(name) + "\" is not a token");
  for (char c : value)
    if (!is(kValue, c))
      throw std::invalid_argument("the value of header " + std::string(name) +
                                  " holds a control character");
  if (ieq(name, "content-type")) {
    ctype.assign(value);
    return;
  }
  if (ieq(name, "content-length") || ieq(name, "transfer-encoding") ||
      ieq(name, "connection"))
    throw std::invalid_argument("header " + std::string(name) + " is written by the server");
  lines.append(name).append(": ").append(value).append("\r\n");
}

// ---------------------------------------------------------------------------
// Requests, responses, replies

class Loop;
struct ReplyState;

// Plain data (no initializers): a Request's header array is not cleared for
// every batch of requests.
struct Header {
  const char* name_ptr;
  const char* value_ptr;
  uint32_t name_len;
  uint32_t value_len;
  std::string_view name() const { return {name_ptr, name_len}; }
  std::string_view value() const { return {value_ptr, value_len}; }
};

// A parsed request. Its views point into the connection's buffer: they are
// valid while the handler runs (copy what an answer given later needs).
class Request {
 public:
  std::string_view method;
  std::string_view target;  // as sent
  std::string_view path;    // the target's path, as sent (not decoded)
  std::string_view query;   // after '?', empty when none
  std::string_view body;    // de-chunked when it came chunked
  int minor_version = 1;    // HTTP/1.x
  bool keep_alive = true;
  size_t num_headers = 0;
  Header headers[kMaxHeaders];

  // The first value of a header field (any case), empty when absent.
  std::string_view header(std::string_view name) const {
    for (size_t i = 0; i < num_headers; ++i) {
      const std::string_view n = headers[i].name();
      if (n.size() != name.size()) continue;
      size_t j = 0;
      while (j < n.size() && lower(n[j]) == lower(name[j])) ++j;
      if (j == n.size()) return headers[i].value();
    }
    return {};
  }

  // A query parameter, decoded as a form is ('+' a space, %XX a byte).
  std::optional<std::string> param(std::string_view name) const {
    std::string_view q = query;
    while (!q.empty()) {
      const size_t amp = q.find('&');
      const std::string_view pair = q.substr(0, amp);
      q = amp == std::string_view::npos ? std::string_view{} : q.substr(amp + 1);
      if (pair.empty()) continue;
      const size_t eq = pair.find('=');
      if (percent_decode(pair.substr(0, eq), true) != name) continue;
      return eq == std::string_view::npos ? std::string()
                                          : percent_decode(pair.substr(eq + 1), true);
    }
    return std::nullopt;
  }

  // The client's address ("127.0.0.1", "::1"; an IPv4-mapped address as
  // IPv4), read while the handler runs.
  std::string peer() const {
    sockaddr_storage ss{};
    socklen_t len = sizeof ss;
    char text[INET6_ADDRSTRLEN] = {};
    if (fd_ < 0 || getpeername(fd_, reinterpret_cast<sockaddr*>(&ss), &len) != 0) return {};
    if (ss.ss_family == AF_INET) {
      inet_ntop(AF_INET, &reinterpret_cast<sockaddr_in*>(&ss)->sin_addr, text, sizeof text);
    } else if (ss.ss_family == AF_INET6) {
      const in6_addr* a = &reinterpret_cast<sockaddr_in6*>(&ss)->sin6_addr;
      if (IN6_IS_ADDR_V4MAPPED(a)) {
        inet_ntop(AF_INET, &a->s6_addr[12], text, sizeof text);
      } else {
        inet_ntop(AF_INET6, a, text, sizeof text);
      }
    }
    return text;
  }

 private:
  friend class Loop;
  int fd_ = -1;
};

// The answer to a request, given later from any thread.
class Reply {
 public:
  Reply() = default;

  // Sends the answer. Returns false when the request was answered already (a
  // send before, or the server's 503 when the reply timeout passed) or its
  // connection has closed. Throws std::invalid_argument for a header
  // Response::header would refuse.
  bool send(int status, std::string_view body,
            std::string_view content_type = kTextPlain,
            const std::vector<std::pair<std::string, std::string>>& headers = {}) const;

  explicit operator bool() const { return st_ != nullptr; }

 private:
  friend class Response;
  explicit Reply(std::shared_ptr<ReplyState> st) : st_(std::move(st)) {}
  std::shared_ptr<ReplyState> st_;
};

// What a handler answers. The server writes Content-Length and Connection.
class Response {
 public:
  int status = 200;
  std::string_view content_type = kTextPlain;  // empty: none is sent
  std::string_view body;

  // Adds a header field (a Content-Type replaces content_type). Throws
  // std::invalid_argument for a name that is not a token, a value with a
  // control character, or Content-Length, Transfer-Encoding or Connection.
  Response& header(std::string_view name, std::string_view value) {
    add_header(*headers_, *ctype_, name, value);
    if (ieq(name, "content-type")) content_type = *ctype_;
    return *this;
  }

  // A buffer of the loop thread's a handler may build its body in: valid
  // until the answer has been written.
  std::string& scratch() { return *scratch_; }

  // Answers later: the handler returns at once and the answer goes out when
  // the Reply's send is called, from any thread. Until then the connection's
  // next requests wait. A second call gives the same Reply.
  Reply later();

 private:
  friend class Loop;
  std::string* headers_ = nullptr;
  std::string* scratch_ = nullptr;
  std::string* ctype_ = nullptr;
  Loop* loop_ = nullptr;
  std::shared_ptr<ReplyState> later_;
  bool keep_alive_ = true;
  bool head_only_ = false;
  int minor_ = 1;
};

using Handler = std::function<void(const Request&, Response&)>;

struct Conn;

struct ReplyState {
  std::mutex mu;
  Loop* loop = nullptr;
  bool keep_alive = true;
  bool head_only = false;
  int minor = 1;
  bool settled = false;   // answered (a send, or the server's 503)
  bool attached = false;  // the handler returned: the connection waits for it
  bool gone = false;      // the connection closed, or the handler threw
  Conn* conn = nullptr;   // the loop thread's only
  // The answer send gave; the loop writes it (with "Connection: close" when
  // the server is closing by then).
  int status = 200;
  std::string ctype;
  std::string headers;
  std::string body;
};

inline Reply Response::later() {
  if (later_ == nullptr) {
    later_ = std::make_shared<ReplyState>();
    later_->loop = loop_;
    later_->keep_alive = keep_alive_;
    later_->head_only = head_only_;
    later_->minor = minor_;
  }
  return Reply(later_);
}

// ---------------------------------------------------------------------------
// Request parsing

constexpr int kPartial = 0;  // parse results: >0 length, 0 partial, <0 -status

struct HeadInfo {
  uint64_t content_length = 0;
  bool has_cl = false;
  bool chunked = false;
  bool expect_continue = false;
};

// Content-Length = 1*DIGIT. Returns false when invalid; a value too large to
// hold saturates (and is refused as too large).
bool parse_content_length(std::string_view v, uint64_t& out) {
  if (v.empty()) return false;
  uint64_t n = 0;
  for (char c : v) {
    if (c < '0' || c > '9') return false;
    n = n > (UINT64_MAX - 9) / 10 ? UINT64_MAX : n * 10 + uint64_t(c - '0');
  }
  out = n;
  return true;
}

// Host = uri-host [ ":" port ] (RFC 9110 7.2), checked loosely by character
// (without a branch per byte).
inline bool host_valid(std::string_view v) {
  uint8_t all = kHost;
  for (char c : v) all &= kCC.c[uint8_t(c)];
  return all != 0;
}

// Ends a line at p (which must be before end): CRLF, or a bare LF (RFC 9112
// 2.2 lets a recipient accept it). On kOk, p is moved past the line end;
// kPartial when the LF has not arrived; kBad for anything else (a bare CR).
enum class Eol { kOk, kPartial, kBad };
inline Eol line_end(const char*& p, const char* end) {
  if (*p == '\n') {
    ++p;
    return Eol::kOk;
  }
  if (*p != '\r') return Eol::kBad;
  if (p + 1 == end) return Eol::kPartial;
  if (p[1] != '\n') return Eol::kBad;
  p += 2;
  return Eol::kOk;
}

// Parses the request line and header section at buf. Returns the head's
// length, kPartial when it is not complete, or -status.
int parse_head(const char* const buf, size_t n, Request& req, HeadInfo& h) {
  const char* p = buf;
  const char* const end = buf + n;

  // RFC 9112 2.2: empty lines before the request line are ignored.
  while (p < end && (*p == '\r' || *p == '\n')) {
    switch (line_end(p, end)) {
      case Eol::kOk: break;
      case Eol::kPartial: return kPartial;
      case Eol::kBad: return -400;
    }
  }

  // method SP request-target SP HTTP-version CRLF
  const char* s = p;
  if (LIKELY(end - p >= 4 && std::memcmp(p, "GET ", 4) == 0)) {
    p += 3;
  } else {
    while (p < end && is(kToken, *p)) ++p;
    if (p == end) return kPartial;
    if (*p != ' ' || p == s) return -400;
  }
  req.method = std::string_view(s, size_t(p - s));
  s = ++p;
  const char* qmark = nullptr;
  p = scan_target(p, end, &qmark);
  if (p == end) return kPartial;
  if (*p != ' ' || p == s) return -400;
  req.target = std::string_view(s, size_t(p - s));
  ++p;
  if (LIKELY(end - p >= 10 && std::memcmp(p, "HTTP/1.1\r\n", 10) == 0)) {
    req.minor_version = 1;
    p += 10;
  } else {
    static constexpr char kVer[] = "HTTP/";
    const size_t avail = size_t(end - p);
    const size_t k = avail < 8 ? avail : 8;
    for (size_t i = 0; i < k && i < 5; ++i)
      if (p[i] != kVer[i]) return -400;
    if (k > 5 && (p[5] < '0' || p[5] > '9')) return -400;
    if (k > 6 && p[6] != '.') return -400;
    if (k > 7 && (p[7] < '0' || p[7] > '9')) return -400;
    if (avail < 9) return kPartial;
    if (p[5] != '1') return -505;
    req.minor_version = p[7] - '0';
    p += 8;
    switch (line_end(p, end)) {
      case Eol::kOk: break;
      case Eol::kPartial: return kPartial;
      case Eol::kBad: return -400;
    }
  }

  // *( field-line CRLF ) CRLF
  int hosts = 0;
  bool te_seen = false;
  bool conn_close = false;
  bool conn_keep_alive = false;
  int te_error = 0;
  size_t nh = 0;
  for (;;) {
    if (p == end) return kPartial;
    if (*p == '\r' || *p == '\n') {
      switch (line_end(p, end)) {
        case Eol::kOk: break;
        case Eol::kPartial: return kPartial;
        case Eol::kBad: return -400;
      }
      break;
    }
    // A line beginning with whitespace is obs-fold (RFC 9112 5.2): refused.
    if (!is(kToken, *p)) return -400;
    s = p;
    while (p < end && is(kToken, *p)) ++p;
    if (p == end) return kPartial;
    if (*p != ':') return -400;  // includes whitespace before the colon
    const std::string_view name(s, size_t(p - s));
    ++p;
    while (p < end && (*p == ' ' || *p == '\t')) ++p;
    s = p;
    p = scan_value(p, end);
    if (p == end) return kPartial;
    const char* ve = p;
    switch (line_end(p, end)) {
      case Eol::kOk: break;
      case Eol::kPartial: return kPartial;
      case Eol::kBad: return -400;  // a control character or a bare CR
    }
    while (ve > s && (ve[-1] == ' ' || ve[-1] == '\t')) --ve;
    const std::string_view value(s, size_t(ve - s));
    if (UNLIKELY(nh == kMaxHeaders)) return -431;
    req.headers[nh++] = Header{name.data(), value.data(), uint32_t(name.size()),
                               uint32_t(value.size())};

    switch (name.size()) {
      case 4:
        if (ieq(name, "host")) {
          if (++hosts > 1 || !host_valid(value)) return -400;
        }
        break;
      case 6:
        if (req.minor_version >= 1 && ieq(name, "expect")) {
          if (!ieq(value, "100-continue")) return -417;
          h.expect_continue = true;
        }
        break;
      case 10:
        if (ieq(name, "connection")) {
          for_each_token(value, [&](std::string_view t) {
            if (ieq(t, "close")) conn_close = true;
            else if (ieq(t, "keep-alive")) conn_keep_alive = true;
          });
        }
        break;
      case 14:
        if (ieq(name, "content-length")) {
          // Every repeat is refused, identical or not, as is a list.
          if (h.has_cl || !parse_content_length(value, h.content_length))
            return -400;
          h.has_cl = true;
        }
        break;
      case 17:
        if (ieq(name, "transfer-encoding")) {
          te_seen = true;
          for_each_token(value, [&](std::string_view t) {
            if (te_error != 0) return;
            if (ieq(t, "chunked")) {
              if (h.chunked) te_error = 400;  // chunked twice
              h.chunked = true;
            } else if (h.chunked) {
              te_error = 400;  // chunked must be the final coding
            } else {
              te_error = 501;  // a coding this server does not implement
            }
          });
        }
        break;
      default:
        break;
    }
  }
  req.num_headers = nh;

  if (UNLIKELY(te_seen)) {
    if (te_error != 0) return -te_error;
    // Transfer-Encoding in HTTP/1.0, beside a Content-Length, or without
    // chunked last: a framing a proxy may read differently (RFC 9112 6.1).
    if (req.minor_version == 0 || h.has_cl || !h.chunked) return -400;
  }
  if (req.minor_version >= 1 ? hosts != 1 : hosts > 1) return -400;
  req.keep_alive = conn_close          ? false
                   : req.minor_version ? true
                                       : conn_keep_alive;

  // Origin-form, or absolute-form (RFC 9112 3.2.2) reduced to its path.
  std::string_view t = req.target;
  if (LIKELY(t[0] == '/')) {
    if (qmark == nullptr) {
      req.path = t;
      req.query = {};
    } else {
      const size_t q = size_t(qmark - t.data());
      req.path = t.substr(0, q);
      req.query = t.substr(q + 1);
    }
    return int(p - buf);
  }
  if (t == "*") {
    if (req.method != "OPTIONS") return -400;
  } else {
    size_t i = 0;
    while (i < t.size() && is(kToken, t[i]) && t[i] != ':') ++i;
    if (i == 0 || t.substr(i, 3) != "://") return -400;
    const size_t slash = t.find('/', i + 3);
    if (slash == std::string_view::npos) {
      const size_t q = t.find('?', i + 3);
      req.path = "/";
      req.query = q == std::string_view::npos ? std::string_view{} : t.substr(q + 1);
      return int(p - buf);
    }
    t = t.substr(slash);
  }
  const size_t q = t.find('?');
  if (q == std::string_view::npos) {
    req.path = t;
    req.query = {};
  } else {
    req.path = t.substr(0, q);
    req.query = t.substr(q + 1);
  }
  return int(p - buf);
}

// Progress through a chunked body that has not fully arrived, so that each
// read resumes where the last one stopped instead of rescanning the body.
struct ChunkScan {
  size_t pos = 0;    // offset (from the body's start) of the next chunk line
  size_t total = 0;  // decoded bytes before pos
};

// Validates the chunked body at p (n bytes available), resuming at scan.
// Returns its encoded length (trailers included), kPartial, or -status.
long scan_chunked(const char* p, size_t n, ChunkScan& scan, size_t max_body) {
  size_t i = scan.pos;
  size_t total = scan.total;
  for (;;) {
    scan.pos = i;
    scan.total = total;
    // The encoded body (chunk lines and data) is bounded as the decoded one
    // is, with room for small chunks' framing.
    if (i > 2 * max_body + kMaxHeadBytes) return -413;
    uint64_t size = 0;
    const size_t start = i;
    // max_body is at most 2^30: size * 16 + 15 cannot overflow below it.
    while (i < n && is(kHex, p[i])) {
      size = size * 16 + hex_value(p[i]);
      if (size > max_body) return -413;
      if (i - start > kMaxChunkLine) return -400;  // leading zeros without end
      ++i;
    }
    if (i == n) return kPartial;
    if (i == start) return -400;
    if (p[i] == ';') {  // chunk extensions: ignored, and bounded
      while (i < n && p[i] != '\r' && is(kValue, p[i])) {
        if (i - start > kMaxChunkLine) return -400;
        ++i;
      }
      if (i == n) return kPartial;
    }
    if (p[i] != '\r') return -400;
    if (i + 1 == n) return kPartial;
    if (p[i + 1] != '\n') return -400;
    i += 2;
    if (size == 0) break;
    if (size > max_body - total) return -413;
    if (n - i < size + 2) return kPartial;
    i += size;
    if (p[i] != '\r' || p[i + 1] != '\n') return -400;
    i += 2;
    total += size;
  }
  // trailer-section CRLF: field lines, checked and dropped.
  for (;;) {
    if (i == n) return kPartial;
    if (i - scan.pos > kMaxHeadBytes) return -431;
    if (p[i] == '\r') {
      if (i + 1 == n) return kPartial;
      if (p[i + 1] != '\n') return -400;
      return long(i + 2);
    }
    const size_t s = i;
    while (i < n && is(kToken, p[i])) ++i;
    if (i == n) return kPartial;
    if (p[i] != ':' || i == s) return -400;
    i = size_t(scan_value(p + i + 1, p + n) - p);
    if (i == n) return kPartial;
    if (p[i] != '\r') return -400;
    if (i + 1 == n) return kPartial;
    if (p[i + 1] != '\n') return -400;
    i += 2;
  }
}

// Moves a validated chunked body's data together at its start; returns the
// decoded length.
size_t decode_chunked(char* p) {
  size_t i = 0;
  size_t w = 0;
  for (;;) {
    size_t size = 0;
    while (is(kHex, p[i])) size = size * 16 + hex_value(p[i++]);
    while (p[i] != '\n') ++i;  // extensions, CR
    ++i;
    if (size == 0) return w;
    std::memmove(p + w, p + i, size);
    w += size;
    i += size + 2;
  }
}

// ---------------------------------------------------------------------------
// Routing

class Router {
 public:
  void add(std::string method, std::string path, Handler h) {
    routes_.push_back(Route{std::move(method), std::move(path), std::move(h)});
  }
  void set_fallback(Handler h) { fallback_ = std::move(h); }

  // The handler for a request: its route's, a GET route's for HEAD
  // (head_only), else the fallback's. nullptr when there is none, with
  // *allow holding an Allow header line when the path has routes for other
  // methods (405), empty otherwise (404).
  const Handler* find(const Request& req, bool& head_only, std::string* allow) const {
    const Route* get = nullptr;
    bool path_known = false;
    for (const Route& r : routes_) {
      if (r.path.size() != req.path.size() ||
          std::memcmp(r.path.data(), req.path.data(), r.path.size()) != 0)
        continue;
      if (r.method == req.method) return &r.handler;
      path_known = true;
      if (get == nullptr && r.method == "GET") get = &r;
    }
    if (get != nullptr && req.method == "HEAD") {
      head_only = true;
      return &get->handler;
    }
    if (fallback_) return &fallback_;
    if (path_known) {
      allow->assign("Allow: ");
      bool head = false;
      bool first = true;
      for (const Route& r : routes_) {
        if (r.path.size() != req.path.size() ||
            std::memcmp(r.path.data(), req.path.data(), r.path.size()) != 0)
          continue;
        if (!first) allow->append(", ");
        allow->append(r.method);
        first = false;
        head |= r.method == "HEAD";
      }
      if (get != nullptr && !head) allow->append(", HEAD");
      allow->append("\r\n");
    }
    return nullptr;
  }

 private:
  struct Route {
    std::string method;
    std::string path;
    Handler handler;
  };
  std::vector<Route> routes_;
  Handler fallback_;
};

// ---------------------------------------------------------------------------
// The event loop

int64_t now_ms() {
  timespec ts{};
  clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
  return int64_t(ts.tv_sec) * 1000 + ts.tv_nsec / 1000000;
}

int64_t rss_bytes() {
  long pages = 0;
  long resident = 0;
  if (FILE* f = std::fopen("/proc/self/statm", "r")) {
    if (std::fscanf(f, "%ld %ld", &pages, &resident) != 2) resident = 0;
    std::fclose(f);
  }
  return int64_t(resident) * sysconf(_SC_PAGESIZE);
}

// What the server's loops share.
struct Shared {
  Options opt;
  Router router;
  int stop_fd = -1;  // an eventfd: readable once close() has been called
  std::atomic<bool> closing{false};
  std::atomic<int64_t> conns{0};
  std::atomic<int64_t> body_held{0};
  std::atomic<bool> over_mem{false};
  int64_t memory_ceiling = 0;   // resolved at serve
  size_t max_body = 0;          // resolved at serve
  int64_t max_connections = 0;  // resolved at serve
  std::vector<Loop*> loops;     // set at serve, before the loops start
};

// kClosed: the socket is closed and the record waits to be freed at the end
// of the event batch (a later event of the batch may still name it).
enum class ConnState : uint8_t { kOpen, kLinger, kClosed };

struct Conn {
  int fd;
  ConnState state = ConnState::kOpen;
  bool want_read = false;  // bytes may wait in the socket (reading paused)
  bool close_after_write = false;
  bool peer_eof = false;
  bool sent_continue = false;
  bool rdhup = false;      // the peer has shut down its side
  bool broken = false;     // a write failed: closed at the next safe point
  bool body_wait = false;  // the first unanswered request waits for its body
  int64_t active;          // the last byte in or out
  int64_t until = 0;       // the end of a lingering close
  int64_t head_since = 0;  // when the unfinished request's head began
  int64_t window_at = 0;   // the min-rate window's start; 0: not watched
  size_t window_bytes = 0; // bytes in (a body) or out (answers) in the window
  int64_t budget = 0;      // what this connection holds of the body budget
  size_t need = 0;         // bytes the unfinished request will occupy
  Buffer in;               // the unanswered tail of what was read
  Buffer out;              // what the socket has not taken yet
  size_t out_off = 0;
  ChunkScan chunk;
  std::shared_ptr<ReplyState> reply;  // a request being answered later
  int64_t reply_deadline = 0;
  Conn* prev = nullptr;
  Conn* next = nullptr;
  Conn(int f, int64_t now) : fd(f), active(now) {}
};

char g_listen_tag;
char g_stop_tag;
char g_wake_tag;

class Loop {
 public:
  Loop(Shared& shared, int listen_fd, bool first)
      : sh_(shared), opt_(shared.opt), listen_fd_(listen_fd), first_(first) {}
  ~Loop() {
    for (int fd : adopted_) close(fd);  // handed over as the server stopped
    if (listen_fd_ != -1) close(listen_fd_);
    if (epfd_ != -1) close(epfd_);
    if (wake_fd_ != -1) close(wake_fd_);
    std::free(rbuf_);
  }
  Loop(const Loop&) = delete;
  Loop& operator=(const Loop&) = delete;

  bool init();
  void run();

  // Hands a reply's answer to this loop; called with st->mu held, by any
  // thread (an attached reply's loop runs until the reply is gone).
  void post(const std::shared_ptr<ReplyState>& st) {
    bool wake;
    {
      std::lock_guard<std::mutex> lk(ready_mu_);
      wake = ready_.empty() && adopted_.empty();
      ready_.push_back(st);
    }
    if (wake) {
      const uint64_t one = 1;
      (void)!write(wake_fd_, &one, sizeof one);
    }
  }

  // Hands a newly accepted connection to this loop, from another loop.
  void adopt(int fd) {
    bool wake;
    {
      std::lock_guard<std::mutex> lk(ready_mu_);
      wake = ready_.empty() && adopted_.empty();
      adopted_.push_back(fd);
    }
    if (wake) {
      const uint64_t one = 1;
      (void)!write(wake_fd_, &one, sizeof one);
    }
  }

  // This loop's open connections (read by the other loops when they pick
  // the loop a new connection goes to), and whether it takes new ones.
  std::atomic<int64_t> load{0};
  std::atomic<bool> taking{true};

 private:
  void accept_all();
  Loop* pick_loop();
  void add_conn(int fd);
  void on_wake();
  void take_adopted(const std::vector<int>& fds);
  Conn* longest_idle() const;
  void on_readable(Conn* c);
  bool read_some(Conn* c);
  void on_writable(Conn* c);
  void resume(Conn* c);
  bool on_data(Conn* c, char* buf, size_t len, bool ext);
  size_t answer(Conn* c, char* buf, size_t len);
  bool dispatch(Conn* c, const Request& req, bool keep_alive);
  void handler_failed(const Request& req, Response& res, const char* what);
  bool attach_reply(Conn* c, std::shared_ptr<ReplyState>& st);
  void deliver_replies(const std::vector<std::shared_ptr<ReplyState>>& ready);
  void reply_timed_out(Conn* c);
  bool hold_body(Conn* c, int64_t bytes);
  void release_body(Conn* c);
  void error_answer(Conn* c, int status, bool head_only = false);
  void fail(Conn* c, int status, bool head_only = false);
  bool flush(Conn* c);
  bool send_out(Conn* c);
  bool finish(Conn* c);
  bool linger_drain(Conn* c);
  void close_conn(Conn* c);
  void begin_drain();
  void sweep();

  static bool idle(const Conn* c) {
    return c->state == ConnState::kOpen && c->in.len == 0 && c->out.len == 0 &&
           c->reply == nullptr;
  }

  Shared& sh_;
  const Options& opt_;
  int listen_fd_;
  const bool first_;  // the loop that reads the memory ceiling
  int epfd_ = -1;
  int wake_fd_ = -1;
  int64_t now_ = 0;
  char* rbuf_ = nullptr;
  Buffer wbuf_;
  std::string scratch_;
  std::string headers_;
  std::string ctype_;
  std::string allow_;
  Conn* conns_ = nullptr;
  bool draining_ = false;
  int64_t drain_deadline_ = 0;
  bool accept_paused_ = false;
  std::vector<Conn*> dead_;  // closed, freed after the event batch
  std::mutex ready_mu_;
  std::vector<std::shared_ptr<ReplyState>> ready_;
  std::vector<int> adopted_;  // connections handed over by other loops
};

// Everything another loop may use (the wake-up descriptor, through adopt and
// post) exists before any loop runs: serve calls init on every loop first.
bool Loop::init() {
  epfd_ = epoll_create1(EPOLL_CLOEXEC);
  wake_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (epfd_ == -1 || wake_fd_ == -1) {
    std::perror("trivial_http: epoll_create1/eventfd");
    return false;
  }
  auto add = [this](int fd, uint32_t events, void* tag) {
    epoll_event ev{};
    ev.events = events;
    ev.data.ptr = tag;
    if (epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) == -1) {
      std::perror("trivial_http: epoll_ctl");
      return false;
    }
    return true;
  };
  if (!add(listen_fd_, EPOLLIN | EPOLLET, &g_listen_tag) ||
      !add(sh_.stop_fd, EPOLLIN, &g_stop_tag) ||  // level: every loop sees it
      !add(wake_fd_, EPOLLIN | EPOLLET, &g_wake_tag))
    return false;
  // The read buffer is padded so a parser may look a few bytes past the end.
  rbuf_ = static_cast<char*>(std::malloc(kReadBufSize + 64));
  if (rbuf_ == nullptr) {
    std::perror("trivial_http: malloc");
    return false;
  }
  wbuf_.reserve(16 * 1024);
  scratch_.reserve(4096);
  return true;
}

void Loop::run() {
  epoll_event events[kMaxEvents];
  now_ = now_ms();
  int64_t next_sweep = now_ + kSweepMs;
  if (sh_.closing.load()) begin_drain();
  while (!(draining_ && conns_ == nullptr)) {
    const int64_t wait = next_sweep - now_;
    const int n = epoll_wait(epfd_, events, kMaxEvents, wait > 0 ? int(wait) : 0);
    now_ = now_ms();
    if (UNLIKELY(n < 0)) {
      if (errno == EINTR) continue;
      std::perror("trivial_http: epoll_wait");
      break;
    }
    for (int i = 0; i < n; ++i) {
      void* const tag = events[i].data.ptr;
      if (LIKELY(tag != &g_listen_tag && tag != &g_stop_tag && tag != &g_wake_tag)) {
        Conn* const c = static_cast<Conn*>(tag);
        const uint32_t e = events[i].events;
        if (UNLIKELY(c->state == ConnState::kClosed)) continue;
        if (UNLIKELY(e & EPOLLERR)) {
          close_conn(c);
          continue;
        }
        if (UNLIKELY(e & (EPOLLRDHUP | EPOLLHUP))) {
          c->rdhup = true;
          if ((e & EPOLLHUP) && c->reply != nullptr) {
            // Both directions are closed: no one is left to answer, and the
            // Reply's send returns false. A client that only shut down its
            // side (EPOLLRDHUP) still gets the answer.
            close_conn(c);
            continue;
          }
        }
        if (UNLIKELY(c->out.len != 0 || c->reply != nullptr)) {
          // Answers are queued, or one is given later: reading waits (the
          // socket keeps the bytes, and the client's window closes).
          if (e & (EPOLLIN | EPOLLHUP | EPOLLRDHUP)) c->want_read = true;
          if ((e & EPOLLOUT) && c->out.len != 0) on_writable(c);  // may close c
          continue;
        }
        if (e & (EPOLLIN | EPOLLHUP | EPOLLRDHUP)) on_readable(c);
      } else if (tag == &g_listen_tag) {
        accept_all();
      } else if (tag == &g_wake_tag) {
        on_wake();
      } else {
        begin_drain();
      }
    }
    if (UNLIKELY(now_ >= next_sweep)) {
      sweep();
      next_sweep = now_ + kSweepMs;
    }
    if (UNLIKELY(!dead_.empty())) {
      for (Conn* d : dead_) delete d;
      dead_.clear();
    }
  }
  while (conns_ != nullptr) close_conn(conns_);
  for (Conn* d : dead_) delete d;
  dead_.clear();
}

void Loop::accept_all() {
  while (!draining_) {
    const int fd = accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (fd == -1) {
      switch (errno) {
        case EINTR:
        case ECONNABORTED:
        case EPROTO:
          continue;
        case EMFILE:
        case ENFILE:
        case ENOBUFS:
        case ENOMEM:
          // The connections wait in the backlog; accepting is tried again
          // at the next sweep instead of spinning on a listener that stays
          // readable.
          if (!accept_paused_)
            std::fprintf(stderr, "trivial_http: accept: %s; paused for a second\n",
                         std::strerror(errno));
          accept_paused_ = true;
          return;
        default:
          if (errno != EAGAIN && errno != EWOULDBLOCK) std::perror("trivial_http: accept4");
          return;
      }
    }
    const int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    const int64_t count = sh_.conns.fetch_add(1, std::memory_order_relaxed) + 1;
    if (UNLIKELY(sh_.max_connections > 0 && count > sh_.max_connections)) {
      // At the limit: this loop's longest idle connection makes room, or,
      // with none idle, the new one is closed.
      Conn* const victim = longest_idle();
      if (victim == nullptr) {
        sh_.conns.fetch_sub(1, std::memory_order_relaxed);
        close(fd);
        continue;
      }
      close_conn(victim);
    }
    Loop* const target = pick_loop();
    target->load.fetch_add(1, std::memory_order_relaxed);
    if (LIKELY(target == this)) {
      add_conn(fd);
    } else {
      target->adopt(fd);
    }
  }
}

// The loop a new connection goes to: this one, unless it has two or more
// connections than the least loaded loop. SO_REUSEPORT spreads connections
// by a hash, unevenly (one loop often gets 10-20% more than the average),
// and once the loops have time to spare the busiest one sets the pace.
Loop* Loop::pick_loop() {
  const int64_t mine = load.load(std::memory_order_relaxed);
  Loop* best = this;
  int64_t best_load = mine;
  for (Loop* l : sh_.loops) {
    const int64_t n = l->load.load(std::memory_order_relaxed);
    if (n < best_load && l->taking.load(std::memory_order_relaxed)) {
      best = l;
      best_load = n;
    }
  }
  return best_load + 2 <= mine ? best : this;
}

void Loop::add_conn(int fd) {
  Conn* const c = new Conn(fd, now_);
  epoll_event ev{};
  // Edge-triggered for both directions: no epoll_ctl after this one. Bytes
  // that arrived before it are reported at once.
  ev.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
  ev.data.ptr = c;
  if (epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) == -1) {
    std::perror("trivial_http: epoll_ctl client");
    sh_.conns.fetch_sub(1, std::memory_order_relaxed);
    load.fetch_sub(1, std::memory_order_relaxed);
    close(fd);
    delete c;
    return;
  }
  c->next = conns_;
  if (conns_ != nullptr) conns_->prev = c;
  conns_ = c;
}

// The wake-up descriptor: other loops handed over connections (adopt) or
// other threads sent answers (post). The counter is reset first and both
// queues are taken in one locked step, so whatever is queued after it wakes
// the loop again (adopt and post write only when both queues were empty).
void Loop::on_wake() {
  uint64_t count;
  (void)!read(wake_fd_, &count, sizeof count);
  std::vector<int> fds;
  std::vector<std::shared_ptr<ReplyState>> ready;
  {
    std::lock_guard<std::mutex> lk(ready_mu_);
    fds.swap(adopted_);
    ready.swap(ready_);
  }
  if (!fds.empty()) take_adopted(fds);
  if (!ready.empty()) deliver_replies(ready);
}

// Connections other loops handed over (Loop::adopt).
void Loop::take_adopted(const std::vector<int>& fds) {
  for (int fd : fds) {
    if (UNLIKELY(draining_)) {
      sh_.conns.fetch_sub(1, std::memory_order_relaxed);
      load.fetch_sub(1, std::memory_order_relaxed);
      close(fd);
    } else {
      add_conn(fd);
    }
  }
}

Conn* Loop::longest_idle() const {
  Conn* best = nullptr;
  for (Conn* c = conns_; c != nullptr; c = c->next)
    if (idle(c) && (best == nullptr || c->active < best->active)) best = c;
  return best;
}

void Loop::on_readable(Conn* c) {
  if (UNLIKELY(c->state == ConnState::kLinger)) {
    linger_drain(c);
    return;
  }
  read_some(c);
}

// Reads and answers until the socket is drained. With an edge-triggered
// socket a short read means the socket is empty and the next byte brings a
// new event, unless the peer has shut down (rdhup): then read until EOF.
// Returns false when c was closed.
bool Loop::read_some(Conn* c) {
  for (;;) {
    char* dst;
    size_t space;
    const bool ext = c->in.len == 0;
    if (ext) {
      dst = rbuf_;
      space = kReadBufSize;
    } else {
      if (c->need > c->in.cap) c->in.reserve(std::min(c->need, c->in.len + (size_t(1) << 20)));
      if (c->in.cap - c->in.len < 4096) c->in.reserve(c->in.len + 16384);
      dst = c->in.data + c->in.len;
      space = c->in.cap - c->in.len;
    }
    const ssize_t n = recv(c->fd, dst, space, 0);
    if (LIKELY(n > 0)) {
      c->active = now_;
      if (UNLIKELY(c->window_at != 0)) c->window_bytes += size_t(n);
      if (!ext) c->in.len += size_t(n);
      if (!on_data(c, ext ? rbuf_ : c->in.data, ext ? size_t(n) : c->in.len, ext))
        return false;
      if (UNLIKELY(c->out.len != 0 || c->reply != nullptr ||
                   c->state != ConnState::kOpen)) {
        if (size_t(n) == space || c->rdhup) c->want_read = true;
        return true;
      }
      if (size_t(n) < space && !c->rdhup) return true;
      continue;
    }
    if (n == 0) {
      // The peer will send nothing more. Answers owed (queued, or being
      // prepared) go first; then the connection closes.
      if (c->out.len != 0 || c->reply != nullptr) {
        c->peer_eof = true;
        return true;
      }
      close_conn(c);
      return false;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) return true;
    if (errno == EINTR) continue;
    close_conn(c);
    return false;
  }
}

void Loop::on_writable(Conn* c) {
  if (!send_out(c)) return;
  if (c->out.len == 0 && c->reply == nullptr) resume(c);
}

// The queued answers have gone: finish, or take up the requests that waited.
void Loop::resume(Conn* c) {
  if (c->close_after_write) {
    finish(c);
    return;
  }
  if (c->peer_eof) {
    close_conn(c);
    return;
  }
  if (UNLIKELY(draining_) && c->in.len == 0) {
    finish(c);  // the server is closing: nothing more is read
    return;
  }
  if (c->in.len != 0 && !on_data(c, c->in.data, c->in.len, false)) return;
  if (c->out.len == 0 && c->reply == nullptr && c->state == ConnState::kOpen &&
      c->want_read) {
    c->want_read = false;
    read_some(c);
  }
}

// Answers the requests in buf (the loop's read buffer when ext, else the
// connection's own), keeps the unanswered tail, and writes the answers.
// Returns false when c was closed.
bool Loop::on_data(Conn* c, char* buf, size_t len, bool ext) {
  const size_t used = answer(c, buf, len);
  if (UNLIKELY(c->broken)) {
    wbuf_.len = 0;
    close_conn(c);
    return false;
  }
  if (UNLIKELY(c->close_after_write)) {
    c->in.release();  // nothing after "Connection: close" is read
  } else if (ext) {
    if (used < len) c->in.append(buf + used, len - used);
  } else {
    c->in.consume(used);
    if (c->in.len == 0 && c->in.cap > 16384) c->in.release();
  }
  if (!flush(c)) {
    close_conn(c);
    return false;
  }
  if (c->out.len != 0 || c->reply != nullptr) return true;
  if (UNLIKELY(c->close_after_write)) return finish(c);
  if (UNLIKELY(c->body_wait)) {
    // A body on its way must keep the minimum rate.
    if (c->window_at == 0 && opt_.min_rate != 0) {
      c->window_at = now_;
      c->window_bytes = 0;
    }
  } else {
    c->window_at = 0;
  }
  if (c->in.len == 0) {
    c->head_since = 0;
    if (UNLIKELY(draining_)) return finish(c);  // closing: nothing more is read
  }
  return true;
}

// Parses and answers the complete requests at the start of buf; the answers
// accumulate in wbuf_. Returns the bytes consumed.
size_t Loop::answer(Conn* c, char* buf, size_t len) {
  size_t off = 0;
  c->body_wait = false;
  Request req;
  req.fd_ = c->fd;
  while (off < len) {
    HeadInfo h;
    const int r = parse_head(buf + off, len - off, req, h);
    if (UNLIKELY(r <= 0)) {
      if (r == kPartial) {
        if (len - off > kMaxHeadBytes) {
          error_answer(c, std::memchr(buf + off, '\n', len - off) ? 431 : 414);
        } else if (c->head_since == 0) {
          c->head_since = now_;
        }
      } else {
        error_answer(c, -r);
      }
      break;
    }
    if (UNLIKELY(size_t(r) > kMaxHeadBytes)) {
      error_answer(c, 431);
      break;
    }
    c->head_since = 0;
    if (UNLIKELY(sh_.over_mem.load(std::memory_order_relaxed))) {
      error_answer(c, 503, req.method == "HEAD");  // past the memory ceiling
      break;
    }
    size_t total = size_t(r);
    if (UNLIKELY(h.has_cl | h.chunked)) {
      char* const body = buf + off + size_t(r);
      const size_t avail = len - off - size_t(r);
      bool partial = false;
      if (h.has_cl) {
        if (h.content_length > sh_.max_body) {
          error_answer(c, 413, req.method == "HEAD");
          break;
        }
        total += size_t(h.content_length);
        if (len - off < total) {
          c->need = total;  // room for all of it is made at the next read
          if (!hold_body(c, int64_t(h.content_length))) {
            error_answer(c, 503, req.method == "HEAD");
            break;
          }
          partial = true;
        } else {
          req.body = std::string_view(body, size_t(h.content_length));
        }
      } else {
        const long cl = scan_chunked(body, avail, c->chunk,
                                     sh_.max_body);
        if (cl < 0) {
          error_answer(c, int(-cl));
          break;
        }
        if (cl == kPartial) {
          if (!hold_body(c, int64_t(avail))) {
            error_answer(c, 503, req.method == "HEAD");
            break;
          }
          partial = true;
        } else {
          c->chunk = ChunkScan{};
          req.body = std::string_view(body, decode_chunked(body));
          total += size_t(cl);
        }
      }
      if (partial) {
        c->body_wait = true;
        if (h.expect_continue && !c->sent_continue && req.minor_version >= 1) {
          wbuf_.append("HTTP/1.1 100 Continue\r\n\r\n", 25);
          c->sent_continue = true;
        }
        break;
      }
      release_body(c);
    } else {
      req.body = {};
    }
    c->sent_continue = false;
    c->need = 0;
    const bool keep_alive = req.keep_alive && !draining_;
    off += total;
    if (UNLIKELY(!dispatch(c, req, keep_alive))) break;  // answered later
    if (UNLIKELY(!keep_alive)) {
      c->close_after_write = true;
      break;
    }
    if (UNLIKELY(wbuf_.len > kCorkMax)) {
      if (!flush(c)) {
        c->broken = true;
        break;
      }
      if (c->out.len != 0) break;  // the rest waits its turn
    }
  }
  return off;
}

// Runs the request's handler and writes its answer to wbuf_. Returns false
// when the answer is given later (the connection then waits for it).
bool Loop::dispatch(Conn* c, const Request& req, bool keep_alive) {
  bool head_only = false;
  const Handler* const handler = sh_.router.find(req, head_only, &allow_);
  head_only = head_only || req.method == "HEAD";
  Response res;
  res.headers_ = &headers_;
  res.scratch_ = &scratch_;
  res.ctype_ = &ctype_;
  res.loop_ = this;
  res.keep_alive_ = keep_alive;
  res.head_only_ = head_only;
  res.minor_ = req.minor_version;
  std::string_view extra;
  if (LIKELY(handler != nullptr)) {
    try {
      (*handler)(req, res);
    } catch (const std::exception& e) {
      handler_failed(req, res, e.what());
    } catch (...) {
      handler_failed(req, res, "an exception that is not a std::exception");
    }
    extra = headers_;
  } else if (!allow_.empty()) {
    res.status = 405;
    res.body = "Method Not Allowed";
    extra = allow_;
  } else {
    res.status = 404;
    res.body = "Not Found";
  }
  bool waits = false;
  if (UNLIKELY(res.later_ != nullptr)) {
    waits = attach_reply(c, res.later_);
  } else {
    write_response(wbuf_, res.status, res.content_type, extra, res.body, keep_alive,
                   req.minor_version, head_only);
  }
  headers_.clear();
  allow_.clear();
  return !waits;
}

// A handler threw: its request is answered 500, and a Reply it took is void.
void Loop::handler_failed(const Request& req, Response& res, const char* what) {
  std::fprintf(stderr, "trivial_http: the handler of %.*s %.*s threw: %s\n",
               int(req.method.size()), req.method.data(), int(req.path.size()),
               req.path.data(), what);
  if (res.later_ != nullptr) {
    std::lock_guard<std::mutex> lk(res.later_->mu);
    res.later_->settled = true;
    res.later_->gone = true;
  }
  res.later_.reset();
  res.status = 500;
  res.content_type = kTextPlain;
  res.body = "Internal Server Error";
  headers_.clear();
}

// The handler returned an answer to be given later. Returns true when the
// connection now waits for it; false when it came already (written to wbuf_).
bool Loop::attach_reply(Conn* c, std::shared_ptr<ReplyState>& st) {
  std::lock_guard<std::mutex> lk(st->mu);
  st->attached = true;
  if (st->settled) {
    write_response(wbuf_, st->status, st->ctype, st->headers, st->body,
                   st->keep_alive && !draining_, st->minor, st->head_only);
    return false;
  }
  st->conn = c;
  c->reply = st;
  c->reply_deadline = opt_.reply_timeout_ms > 0 ? now_ + opt_.reply_timeout_ms : INT64_MAX;
  return true;
}

// Answers sent by other threads (Reply::send): each is written, then the
// requests that waited behind it are answered.
void Loop::deliver_replies(const std::vector<std::shared_ptr<ReplyState>>& ready) {
  for (const std::shared_ptr<ReplyState>& st : ready) {
    Conn* c;
    {
      std::lock_guard<std::mutex> lk(st->mu);
      c = st->gone ? nullptr : st->conn;
      st->conn = nullptr;
    }
    if (c == nullptr || c->reply != st) continue;
    c->reply.reset();
    c->active = now_;
    const bool keep_alive = st->keep_alive && !draining_;
    write_response(wbuf_, st->status, st->ctype, st->headers, st->body, keep_alive,
                   st->minor, st->head_only);
    if (!keep_alive) c->close_after_write = true;
    if (!on_data(c, c->in.data, c->in.len, false)) continue;
    if (c->state == ConnState::kOpen && c->out.len == 0 && c->reply == nullptr) {
      if (c->want_read) {
        // Requests that came while the answer was prepared (and, after a
        // half-close, the end of the stream that closes the connection).
        c->want_read = false;
        read_some(c);
      } else if (c->peer_eof) {
        close_conn(c);
      }
    }
  }
}

void Loop::reply_timed_out(Conn* c) {
  bool head_only;
  {
    std::lock_guard<std::mutex> lk(c->reply->mu);
    if (c->reply->settled) return;  // the answer is on its way to this loop
    c->reply->settled = true;
    c->reply->gone = true;
    c->reply->conn = nullptr;
    head_only = c->reply->head_only;
  }
  c->reply.reset();
  fail(c, 503, head_only);
}

// Holds `bytes` of the server's body budget for c's unfinished body (more
// as it grows). False when the budget is spent.
bool Loop::hold_body(Conn* c, int64_t bytes) {
  if (opt_.body_budget <= 0 || bytes <= c->budget) return true;
  const int64_t more = bytes - c->budget;
  if (sh_.body_held.fetch_add(more, std::memory_order_relaxed) + more > opt_.body_budget) {
    sh_.body_held.fetch_sub(more, std::memory_order_relaxed);
    return false;
  }
  c->budget = bytes;
  return true;
}

void Loop::release_body(Conn* c) {
  if (c->budget != 0) {
    sh_.body_held.fetch_sub(c->budget, std::memory_order_relaxed);
    c->budget = 0;
  }
}

// A request this server will not read further: its status, then the
// connection is closed once the answer has gone.
void Loop::error_answer(Conn* c, int status, bool head_only) {
  write_response(wbuf_, status, kTextPlain, {}, reason_text(status), false, 1, head_only);
  c->close_after_write = true;
  c->body_wait = false;
  release_body(c);
}

// Answers status now (a timeout), then closes.
void Loop::fail(Conn* c, int status, bool head_only) {
  wbuf_.len = 0;
  error_answer(c, status, head_only);
  c->in.release();
  c->head_since = 0;
  c->window_at = 0;
  if (!flush(c)) {
    close_conn(c);
    return;
  }
  if (c->out.len == 0) finish(c);
}

// Writes wbuf_ (the answers of one batch) to c; what the socket does not take
// is queued on c. Returns false when the connection failed (the caller
// closes it).
bool Loop::flush(Conn* c) {
  if (wbuf_.len == 0) return true;
  if (UNLIKELY(c->out.len != 0)) {
    c->out.append(wbuf_.data, wbuf_.len);
    wbuf_.len = 0;
    return true;
  }
  size_t off = 0;
  while (off < wbuf_.len) {
    const ssize_t n = send(c->fd, wbuf_.data + off, wbuf_.len - off, MSG_NOSIGNAL);
    if (LIKELY(n > 0)) {
      off += size_t(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      c->out.append(wbuf_.data + off, wbuf_.len - off);
      c->out_off = 0;
      if (opt_.min_rate != 0) {  // the client must read at the minimum rate
        c->window_at = now_;
        c->window_bytes = 0;
      }
      break;
    }
    wbuf_.len = 0;
    return false;
  }
  wbuf_.len = 0;
  return true;
}

// Sends what is queued on c. Returns false when c was closed.
bool Loop::send_out(Conn* c) {
  while (c->out_off < c->out.len) {
    const ssize_t n = send(c->fd, c->out.data + c->out_off, c->out.len - c->out_off,
                           MSG_NOSIGNAL);
    if (n > 0) {
      c->out_off += size_t(n);
      c->active = now_;
      c->window_bytes += size_t(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return true;
    close_conn(c);
    return false;
  }
  c->out.release();
  c->out_off = 0;
  c->window_at = 0;
  return true;
}

// The last answer has gone: half-close, then wait (briefly) for the client
// to close, so that unread requests behind the answer do not make the kernel
// reset the connection before the client has read it (RFC 9112 9.6).
// Returns false when c was closed.
bool Loop::finish(Conn* c) {
  if (c->state == ConnState::kLinger) return true;
  shutdown(c->fd, SHUT_WR);
  c->state = ConnState::kLinger;
  c->in.release();
  release_body(c);
  c->until = now_ + kLingerMs;
  return linger_drain(c);
}

// Reads and drops what a closing connection's client still sends; closes it
// at the client's EOF. Returns false when c was closed.
bool Loop::linger_drain(Conn* c) {
  for (;;) {
    const ssize_t n = recv(c->fd, rbuf_, kReadBufSize, 0);
    if (n > 0) continue;
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return true;
    close_conn(c);
    return false;
  }
}

void Loop::close_conn(Conn* c) {
  if (UNLIKELY(c->reply != nullptr)) {
    std::lock_guard<std::mutex> lk(c->reply->mu);
    c->reply->gone = true;  // a send now finds no one
    c->reply->conn = nullptr;
  }
  release_body(c);
  if (c->prev != nullptr) {
    c->prev->next = c->next;
  } else {
    conns_ = c->next;
  }
  if (c->next != nullptr) c->next->prev = c->prev;
  close(c->fd);  // also leaves the epoll set
  sh_.conns.fetch_sub(1, std::memory_order_relaxed);
  load.fetch_sub(1, std::memory_order_relaxed);
  c->state = ConnState::kClosed;
  c->reply.reset();
  c->in.release();
  c->out.release();
  dead_.push_back(c);
}

// close() was called: no new connections; idle ones are closed now, the
// others once their requests are answered ("Connection: close"), or at the
// shutdown deadline.
void Loop::begin_drain() {
  if (draining_) return;
  draining_ = true;
  taking.store(false, std::memory_order_relaxed);
  drain_deadline_ = opt_.shutdown_timeout_ms > 0 ? now_ + opt_.shutdown_timeout_ms : INT64_MAX;
  epoll_ctl(epfd_, EPOLL_CTL_DEL, sh_.stop_fd, nullptr);
  if (listen_fd_ != -1) {
    close(listen_fd_);
    listen_fd_ = -1;
  }
  for (Conn* c = conns_; c != nullptr;) {
    Conn* const next = c->next;
    if (idle(c)) close_conn(c);
    c = next;
  }
}

void Loop::sweep() {
  if (accept_paused_) {
    accept_paused_ = false;
    accept_all();
  }
  if (first_ && sh_.memory_ceiling > 0)
    sh_.over_mem.store(rss_bytes() >= sh_.memory_ceiling, std::memory_order_relaxed);
  const bool hard_stop = draining_ && now_ >= drain_deadline_;
  for (Conn* c = conns_; c != nullptr;) {
    Conn* const next = c->next;
    if (hard_stop) {
      close_conn(c);
    } else if (c->state == ConnState::kLinger) {
      if (now_ >= c->until) close_conn(c);
    } else if (c->reply != nullptr) {
      if (now_ >= c->reply_deadline) reply_timed_out(c);
    } else if (c->window_at != 0 && now_ - c->window_at >= opt_.rate_grace_ms &&
               int64_t(c->window_bytes) <
                   int64_t(opt_.min_rate) * (now_ - c->window_at) / 1000) {
      // Too slow over the window: a body is answered 408; a client that does
      // not read its answers can be told nothing more.
      if (c->out.len != 0) {
        close_conn(c);
      } else {
        fail(c, 408);
      }
    } else if (c->head_since != 0 && opt_.head_timeout_ms > 0 &&
               now_ - c->head_since >= opt_.head_timeout_ms) {
      fail(c, 408);
    } else if (opt_.idle_timeout_ms > 0 && now_ - c->active >= opt_.idle_timeout_ms) {
      if (c->in.len != 0 && c->out.len == 0) {
        fail(c, 408);
      } else {
        close_conn(c);
      }
    } else if (c->window_at != 0 && now_ - c->window_at >= opt_.rate_grace_ms) {
      c->window_at = now_;  // fast enough: a new window
      c->window_bytes = 0;
    }
    c = next;
  }
}

// ---------------------------------------------------------------------------
// Replies (defined here: they reach into the loop)

inline bool Reply::send(int status, std::string_view body, std::string_view content_type,
                        const std::vector<std::pair<std::string, std::string>>& headers) const {
  if (st_ == nullptr) return false;
  std::string lines;
  std::string ctype(content_type);
  for (const auto& [name, value] : headers) add_header(lines, ctype, name, value);
  std::string copy(body);
  std::lock_guard<std::mutex> lk(st_->mu);
  if (st_->settled || st_->gone) return false;
  st_->status = status;
  st_->ctype = std::move(ctype);
  st_->headers = std::move(lines);
  st_->body = std::move(copy);
  st_->settled = true;
  // Posted under the lock: the loop closes the connection (and may stop)
  // only after taking it.
  if (st_->attached) st_->loop->post(st_);
  return true;
}

// ---------------------------------------------------------------------------
// The server

int g_signal_stop_fd = -1;

void on_signal(int) {
  const uint64_t one = 1;
  if (g_signal_stop_fd != -1) (void)!write(g_signal_stop_fd, &one, sizeof one);
}

int cpu_count() {
  cpu_set_t set;
  if (sched_getaffinity(0, sizeof set, &set) == 0) return CPU_COUNT(&set);
  const long n = sysconf(_SC_NPROCESSORS_ONLN);
  return n > 0 ? int(n) : 1;
}

// The memory limit of this process's cgroup (v2), 0 when it has none.
int64_t cgroup_memory_limit() {
  std::string path;
  if (FILE* f = std::fopen("/proc/self/cgroup", "r")) {
    char line[4096];
    while (std::fgets(line, sizeof line, f) != nullptr) {
      if (std::strncmp(line, "0::", 3) == 0) {
        path = line + 3;
        while (!path.empty() && (path.back() == '\n' || path.back() == '\r')) path.pop_back();
      }
    }
    std::fclose(f);
  }
  int64_t limit = 0;
  const std::string file = "/sys/fs/cgroup" + (path == "/" ? std::string() : path) + "/memory.max";
  if (FILE* f = std::fopen(file.c_str(), "r")) {
    long long v = 0;
    if (std::fscanf(f, "%lld", &v) == 1 && v > 0) limit = v;  // "max": none
    std::fclose(f);
  }
  return limit;
}

class Server {
 public:
  explicit Server(Options options = {}) {
    sh_.opt = std::move(options);
    sh_.stop_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (sh_.stop_fd == -1) std::perror("trivial_http: eventfd");
  }
  ~Server() {
    for (int fd : listeners_) ::close(fd);
    if (g_signal_stop_fd == sh_.stop_fd) g_signal_stop_fd = -1;
    if (sh_.stop_fd != -1) ::close(sh_.stop_fd);
  }
  Server(const Server&) = delete;
  Server& operator=(const Server&) = delete;

  // Routes are exact paths; register every one before serve.
  Server& route(std::string method, std::string path, Handler h) {
    sh_.router.add(std::move(method), std::move(path), std::move(h));
    return *this;
  }
  Server& get(std::string path, Handler h) { return route("GET", std::move(path), std::move(h)); }
  Server& post(std::string path, Handler h) { return route("POST", std::move(path), std::move(h)); }
  Server& put(std::string path, Handler h) { return route("PUT", std::move(path), std::move(h)); }
  Server& del(std::string path, Handler h) { return route("DELETE", std::move(path), std::move(h)); }
  Server& patch(std::string path, Handler h) { return route("PATCH", std::move(path), std::move(h)); }
  // Every request no route names goes to the fallback (without one: 404, or
  // 405 when the path has routes for other methods).
  Server& fallback(Handler h) {
    sh_.router.set_fallback(std::move(h));
    return *this;
  }

  // Binds the port (one listening socket per event loop). False on error.
  bool listen();
  // The bound port (after listen).
  uint16_t port() const { return port_; }
  // Serves until close(); listens first if listen has not been called.
  int serve();
  // Stops the server, from any thread or a signal handler: no new
  // connections, the requests in flight answered, then serve returns (at the
  // latest after the shutdown timeout). Before serve, serve returns at once.
  void close() {
    sh_.closing.store(true);
    const uint64_t one = 1;
    (void)!write(sh_.stop_fd, &one, sizeof one);
  }

 private:
  int listen_socket(const addrinfo* ai, uint16_t port);

  Shared sh_;
  std::vector<int> listeners_;
  uint16_t port_ = 0;
};

int Server::listen_socket(const addrinfo* ai, uint16_t port) {
  const int fd = socket(ai->ai_family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd == -1) {
    std::perror("trivial_http: socket");
    return -1;
  }
  const int one = 1;
  const int zero = 0;
  if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one) == -1 ||
      setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof one) == -1 ||
      (ai->ai_family == AF_INET6 &&
       setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &zero, sizeof zero) == -1)) {
    std::perror("trivial_http: setsockopt");
    ::close(fd);
    return -1;
  }
  sockaddr_storage addr{};
  std::memcpy(&addr, ai->ai_addr, ai->ai_addrlen);
  if (ai->ai_family == AF_INET6) {
    reinterpret_cast<sockaddr_in6*>(&addr)->sin6_port = htons(port);
  } else {
    reinterpret_cast<sockaddr_in*>(&addr)->sin_port = htons(port);
  }
  if (bind(fd, reinterpret_cast<sockaddr*>(&addr), ai->ai_addrlen) == -1) {
    std::fprintf(stderr, "trivial_http: bind %s:%u: %s\n", sh_.opt.host.c_str(),
                 unsigned(port), std::strerror(errno));
    ::close(fd);
    return -1;
  }
  if (::listen(fd, SOMAXCONN) == -1) {
    std::perror("trivial_http: listen");
    ::close(fd);
    return -1;
  }
  return fd;
}

bool Server::listen() {
  if (!listeners_.empty()) return true;
  const int threads = sh_.opt.threads > 0 ? sh_.opt.threads : cpu_count();
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;
  addrinfo* ai = nullptr;
  const int rc = getaddrinfo(sh_.opt.host.empty() ? nullptr : sh_.opt.host.c_str(), "0",
                             &hints, &ai);
  if (rc != 0) {
    std::fprintf(stderr, "trivial_http: host %s: %s\n", sh_.opt.host.c_str(),
                 gai_strerror(rc));
    return false;
  }
  // One listening socket per loop (SO_REUSEPORT): the kernel spreads new
  // connections over them, and no two loops share a lock. With port 0 the
  // first one's port is the others'.
  uint16_t port = sh_.opt.port;
  for (int i = 0; i < threads; ++i) {
    const int fd = listen_socket(ai, port);
    if (fd == -1) {
      for (int l : listeners_) ::close(l);
      listeners_.clear();
      freeaddrinfo(ai);
      return false;
    }
    if (port == 0) {
      sockaddr_storage bound{};
      socklen_t len = sizeof bound;
      getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &len);
      port = ntohs(bound.ss_family == AF_INET6
                       ? reinterpret_cast<sockaddr_in6*>(&bound)->sin6_port
                       : reinterpret_cast<sockaddr_in*>(&bound)->sin_port);
    }
    listeners_.push_back(fd);
  }
  freeaddrinfo(ai);
  port_ = port;
  return true;
}

int Server::serve() {
  if (sh_.stop_fd == -1 || !listen()) return EXIT_FAILURE;
  std::signal(SIGPIPE, SIG_IGN);
  if (sh_.opt.handle_signals) {
    g_signal_stop_fd = sh_.stop_fd;
    struct sigaction sa{};
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);
    sigaction(SIGHUP, &sa, nullptr);
  }
  sh_.memory_ceiling = sh_.opt.memory_ceiling >= 0 ? sh_.opt.memory_ceiling
                                                   : cgroup_memory_limit() / 10 * 9;
  sh_.max_connections = sh_.opt.max_connections;
  sh_.max_body = sh_.opt.max_body == 0 || sh_.opt.max_body > kMaxBodyCap ? kMaxBodyCap
                                                                         : sh_.opt.max_body;
  rlimit rl{};
  if (sh_.max_connections > 0 && getrlimit(RLIMIT_NOFILE, &rl) == 0 &&
      rl.rlim_cur != RLIM_INFINITY) {
    const int64_t cap = int64_t(rl.rlim_cur) - 64 - 8 * int64_t(listeners_.size());
    if (sh_.max_connections > cap) sh_.max_connections = cap > 1 ? cap : 1;
  }

  std::vector<std::unique_ptr<Loop>> loops;
  for (size_t i = 0; i < listeners_.size(); ++i)
    loops.push_back(std::make_unique<Loop>(sh_, listeners_[i], i == 0));
  listeners_.clear();  // the loops own them now
  for (const auto& l : loops)
    if (!l->init()) return EXIT_FAILURE;
  sh_.loops.clear();
  for (const auto& l : loops) sh_.loops.push_back(l.get());
  std::vector<std::thread> threads;
  for (size_t i = 1; i < loops.size(); ++i)
    threads.emplace_back([loop = loops[i].get()] { loop->run(); });
  loops[0]->run();
  for (std::thread& t : threads) t.join();
  sh_.loops.clear();
  return EXIT_SUCCESS;
}

}  // namespace th

// ---------------------------------------------------------------------------
// The program: GET / answers "hello" (the hello-world every server in Avant's
// HTTP benchmark, bench/http, serves), and POST /echo answers the request's
// body.

int main(int argc, char* argv[]) {
  th::Options options;
  int positional = 0;
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg = argv[i];
    if (arg == "-h" || arg == "--help") {
      std::printf("usage: %s [--host=ADDRESS (0.0.0.0)] [port (8080)] [threads (CPUs available)]\n",
                  argv[0]);
      return EXIT_SUCCESS;
    }
    if (arg.substr(0, 7) == "--host=") {
      options.host = std::string(arg.substr(7));
      continue;
    }
    char* end = nullptr;
    const long v = std::strtol(argv[i], &end, 10);
    if (end == argv[i] || *end != '\0' || positional > 1 ||
        (positional == 0 && (v < 0 || v > 65535)) || (positional == 1 && (v < 0 || v > 1024))) {
      std::fprintf(stderr, "%s: bad argument: %s (--help)\n", argv[0], argv[i]);
      return EXIT_FAILURE;
    }
    if (positional++ == 0) {
      options.port = uint16_t(v);
    } else {
      options.threads = int(v);
    }
  }

  th::Server server(options);
  server.get("/", [](const th::Request&, th::Response& res) { res.body = "hello"; });
  server.post("/echo", [](const th::Request& req, th::Response& res) {
    res.content_type = "application/octet-stream";
    res.body = req.body;
  });
  return server.serve();
}
