#!/usr/bin/env python3
"""Differential HTTP/1.1 conformance check: the same raw requests sent to one
or more servers, their answers side by side.

Usage: conformance.py NAME=PORT [NAME=PORT ...] [--slow]

    ./trivial_http 18303 2 &
    python3 tests/conformance.py trivial=18303 --slow

Each server must route GET / -> "hello" and POST /echo -> the request body
(trivial_http's program does; bench/avant_conformance_server.av is the same
for Avant's std.http, on port 18302).
Each case opens its own connection, sends its bytes (in parts, with pauses,
when the case says so), and reads until the server closes or goes quiet. A
case's result is the status codes answered, in order, with "+close" when the
server closed the connection; `expect` is what RFC 9110/9112 asks for (a
tuple: any of them).
"""
import socket
import sys
import time
from concurrent.futures import ThreadPoolExecutor

H = "Host: t"


def req(line, *headers, body=b""):
    head = line + "\r\n" + "".join(h + "\r\n" for h in headers) + "\r\n"
    return head.encode("latin-1") + body


def chunked(*parts, trailer=b""):
    out = b""
    for p in parts:
        out += b"%x\r\n" % len(p) + p + b"\r\n"
    return out + b"0\r\n" + trailer + b"\r\n"


# (name, [bytes to send, or a float pause, or ("wait100",)], expected)
CASES = [
    ("GET /", [req("GET / HTTP/1.1", H)], ("200",)),
    ("GET / HTTP/1.0 (no Host)", [req("GET / HTTP/1.0")], ("200+close",)),
    ("HTTP/1.0 keep-alive", [req("GET / HTTP/1.0", "Connection: keep-alive")], ("200",)),
    ("Connection: close", [req("GET / HTTP/1.1", H, "Connection: close")], ("200+close",)),
    ("Connection: keep-alive, close", [req("GET / HTTP/1.1", H, "Connection: keep-alive, close")], ("200+close",)),
    ("Connection: closed (not close)", [req("GET / HTTP/1.1", H, "Connection: closed")], ("200",)),
    ("HTTP/1.2 read as 1.1", [req("GET / HTTP/1.2", H)], ("200",)),
    ("HTTP/2.0 request line", [req("GET / HTTP/2.0", H)], ("505+close", "400+close")),
    ("missing Host (1.1)", [req("GET / HTTP/1.1")], ("400+close",)),
    ("two Host lines", [req("GET / HTTP/1.1", H, H)], ("400+close",)),
    ("Host with a slash", [req("GET / HTTP/1.1", "Host: a/b")], ("400+close",)),
    ("empty Host", [req("GET / HTTP/1.1", "Host:")], ("200",)),
    ("HEAD /", [req("HEAD / HTTP/1.1", H)], ("200",)),
    ("GET /nope", [req("GET /nope HTTP/1.1", H)], ("404",)),
    ("DELETE / (route has GET only)", [req("DELETE / HTTP/1.1", H)], ("405", "404")),
    ("query string", [req("GET /?a=b&c HTTP/1.1", H)], ("200",)),
    ("absolute-form target", [req("GET http://t/ HTTP/1.1", H)], ("200",)),
    ("asterisk-form on GET", [req("GET * HTTP/1.1", H)], ("400+close",)),
    ("authority-form on GET", [req("GET t:80 HTTP/1.1", H)], ("400+close",)),
    ("leading CRLF before request", [b"\r\n" + req("GET / HTTP/1.1", H)], ("200",)),
    ("bare LF line endings", [b"GET / HTTP/1.1\nHost: t\n\n"], ("200", "400+close")),
    ("lowercase version", [req("GET / http/1.1", H)], ("400+close",)),
    ("garbage", [b"HELLO\r\n\r\n"], ("400+close",)),
    ("space in target", [req("GET /a b HTTP/1.1", H)], ("400+close",)),
    ("non-ASCII byte in target", [b"GET /\xff HTTP/1.1\r\nHost: t\r\n\r\n"], ("400+close",)),
    ("obs-fold header", [req("GET / HTTP/1.1", H, "X-A: 1", " continued")], ("400+close",)),
    ("space before colon", [req("GET / HTTP/1.1", H, "X-A : 1")], ("400+close",)),
    ("NUL in header value", [b"GET / HTTP/1.1\r\nHost: t\r\nX-A: a\x00b\r\n\r\n"], ("400+close",)),
    ("bare CR in header value", [b"GET / HTTP/1.1\r\nHost: t\r\nX-A: a\rb\r\n\r\n"], ("400+close",)),
    ("header name with a space", [req("GET / HTTP/1.1", H, "X A: 1")], ("400+close",)),
    ("80 header lines", [req("GET / HTTP/1.1", H, *["X-%d: v" % i for i in range(80)])], ("431+close", "400+close")),
    ("20 KiB header section", [req("GET / HTTP/1.1", H, "X-Big: " + "a" * 20000)], ("431+close", "400+close")),
    ("20 KiB target", [req("GET /" + "a" * 20000 + " HTTP/1.1", H)], ("414+close", "431+close", "400+close")),
    ("POST /echo Content-Length", [req("POST /echo HTTP/1.1", H, "Content-Length: 5", body=b"hello")], ("200",)),
    ("POST /echo empty body", [req("POST /echo HTTP/1.1", H, "Content-Length: 0")], ("200",)),
    ("POST /echo body in 3 writes", [req("POST /echo HTTP/1.1", H, "Content-Length: 11"), 0.05, b"hello", 0.05, b" world"], ("200",)),
    ("POST /echo 256 KiB body", [req("POST /echo HTTP/1.1", H, "Content-Length: 262144", body=b"x" * 262144)], ("200",)),
    ("Expect: 100-continue", [req("POST /echo HTTP/1.1", H, "Content-Length: 5", "Expect: 100-continue"), ("wait100",), b"hello"], ("100,200",)),
    ("Expect: other", [req("POST /echo HTTP/1.1", H, "Content-Length: 5", "Expect: tea", body=b"hello")], ("417+close", "200")),
    ("HTTP/1.0 Expect: 100-continue (ignored)", [req("POST /echo HTTP/1.0", "Content-Length: 5", "Expect: 100-continue"), 0.3, b"hello"], ("200+close",)),
    ("HEAD over the body limit: 413, no body", [req("HEAD / HTTP/1.1", H, "Content-Length: 2000000")], ("413+close",)),
    ("body over the limit (2 MB)", [req("POST /echo HTTP/1.1", H, "Content-Length: 2000000")], ("413+close",)),
    ("Content-Length twice, same", [req("POST /echo HTTP/1.1", H, "Content-Length: 5", "Content-Length: 5", body=b"hello")], ("400+close",)),
    ("Content-Length list 5, 5", [req("POST /echo HTTP/1.1", H, "Content-Length: 5, 5", body=b"hello")], ("400+close",)),
    ("Content-Length -1", [req("POST /echo HTTP/1.1", H, "Content-Length: -1")], ("400+close",)),
    ("Content-Length +5", [req("POST /echo HTTP/1.1", H, "Content-Length: +5", body=b"hello")], ("400+close",)),
    ("chunked body", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: chunked", body=chunked(b"hel", b"lo"))], ("200",)),
    ("chunked body, ext + trailer", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: chunked", body=b"5;a=b\r\nhello\r\n0\r\nX-T: 1\r\n\r\n")], ("200",)),
    ("chunked body in parts", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: chunked"), 0.05, b"5\r\nhel", 0.05, b"lo\r\n0\r", 0.05, b"\n\r\n"], ("200",)),
    ("chunked, bad size", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: chunked", body=b"zz\r\nhello\r\n0\r\n\r\n")], ("400+close",)),
    ("chunked, data longer than size", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: chunked", body=b"3\r\nhello\r\n0\r\n\r\n")], ("400+close",)),
    ("chunked, LF-only framing", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: chunked", body=b"5\nhello\n0\n\n")], ("400+close",)),
    ("chunked, 8 KiB chunk extension", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: chunked", body=b"5;" + b"a" * 8192 + b"\r\nhello\r\n0\r\n\r\n")], ("400+close",)),
    ("chunked, 8 KiB of leading zeros", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: chunked", body=b"0" * 8192 + b"5\r\nhello\r\n0\r\n\r\n")], ("400+close",)),
    ("Transfer-Encoding + Content-Length", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: chunked", "Content-Length: 5", body=chunked(b"hello"))], ("400+close",)),
    ("Transfer-Encoding: gzip, chunked", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: gzip, chunked", body=chunked(b"x"))], ("501+close",)),
    ("Transfer-Encoding: chunked, gzip", [req("POST /echo HTTP/1.1", H, "Transfer-Encoding: chunked, gzip", body=chunked(b"x"))], ("400+close",)),
    ("Transfer-Encoding in HTTP/1.0", [req("POST /echo HTTP/1.0", "Transfer-Encoding: chunked", body=chunked(b"x"))], ("400+close",)),
    ("pipelined: GET, close, GET", [req("GET / HTTP/1.1", H) + req("GET / HTTP/1.1", H, "Connection: close") + req("GET / HTTP/1.1", H)], ("200,200+close",)),
    ("pipelined POST, GET", [req("POST /echo HTTP/1.1", H, "Content-Length: 5", body=b"hello") + req("GET / HTTP/1.1", H)], ("200,200",)),
    ("request split in 1-byte writes", [bytes([b]) for b in req("GET / HTTP/1.1", H)], ("200",)),
]

SLOW_CASES = [
    # An unfinished head: 408 (or a close) after the head timeout.
    ("unfinished head (12 s)", [b"GET / HTTP/1.1\r\nHost: t\r\n", 12.0], ("408+close", "close")),
]


def parse_responses(buf, head_only_first=False):
    out = []
    while True:
        end = buf.find(b"\r\n\r\n")
        if end < 0:
            return out, buf
        head = buf[:end].split(b"\r\n")
        status = head[0].split(b" ")[1].decode()
        hs = {}
        for line in head[1:]:
            k, _, v = line.partition(b":")
            hs[k.strip().lower()] = v.strip()
        n = int(hs.get(b"content-length", b"0"))
        if status.startswith("1") or head_only_first:
            n = 0
        if len(buf) < end + 4 + n:
            return out, buf
        out.append((status, buf[end + 4:end + 4 + n]))
        buf = buf[end + 4 + n:]


def run_case(port, steps):
    s = socket.create_connection(("127.0.0.1", port), timeout=3)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    buf = b""
    closed = False
    head = any(isinstance(x, bytes) and x.startswith(b"HEAD ") for x in steps)
    try:
        for st in steps:
            if isinstance(st, float):
                time.sleep(st)
            elif isinstance(st, tuple):  # wait for the interim 100
                s.settimeout(2)
                while b"\r\n\r\n" not in buf:
                    c = s.recv(65536)
                    if not c:
                        closed = True
                        break
                    buf += c
            else:
                try:
                    s.sendall(st)
                except (BrokenPipeError, ConnectionResetError):
                    closed = True
                    break
        s.settimeout(0.6)
        while not closed:
            try:
                c = s.recv(65536)
            except socket.timeout:
                break
            except ConnectionResetError:
                closed = True
                break
            if not c:
                closed = True
                break
            buf += c
    finally:
        s.close()
    rs, rest = parse_responses(buf, head)
    text = ",".join(st for st, _ in rs)
    if closed:
        text = (text + "+close") if text else "close"
    if rest:
        text += " (+%d unparsed bytes)" % len(rest)
    return text


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    servers = [(a.split("=")[0], int(a.split("=")[1])) for a in args]
    cases = CASES + (SLOW_CASES if "--slow" in sys.argv else [])
    with ThreadPoolExecutor(max_workers=16) as ex:
        futs = {(i, name): ex.submit(run_case, port, steps)
                for i, (_, steps, _) in enumerate(cases) for name, port in servers}
        results = {k: f.result() for k, f in futs.items()}
    names = [n for n, _ in servers]
    print("| case | expected | " + " | ".join(names) + " |")
    print("| --- | --- | " + " | ".join("---" for _ in names) + " |")
    score = {n: 0 for n in names}
    for i, (case, _, expect) in enumerate(cases):
        cells = []
        for n in names:
            r = results[(i, n)]
            ok = r in expect
            score[n] += ok
            cells.append(("" if ok else "✗ ") + r)
        print("| %s | %s | %s |" % (case, " or ".join(expect), " | ".join(cells)))
    print()
    for n in names:
        print("%s: %d of %d as expected" % (n, score[n], len(cases)))


if __name__ == "__main__":
    main()
