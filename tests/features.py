#!/usr/bin/env python3
"""Drives the test servers of features.cpp through trivial_http's server
features (answering later, exceptions, headers, fallback, limits, shutdown).

    g++ -O2 -std=c++17 -pthread tests/features.cpp -o features
    python3 tests/features.py ./features

It uses ports 18310-18315, 18320 and 18321."""
import os
import signal
import socket
import struct
import subprocess
import sys
import time

BIN = sys.argv[1]
results = []


def check(name, ok, detail=""):
    results.append(ok)
    print("%s %s%s" % ("ok  " if ok else "FAIL", name, (": " + detail) if detail else ""))


def conn(port):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return s


def get(path, method="GET", extra=""):
    return ("%s %s HTTP/1.1\r\nHost: t\r\n%s\r\n" % (method, path, extra)).encode()


def read(s, n, timeout=5.0):
    """n answers as (status, headers, body), and whether the server closed."""
    buf, out, closed = b"", [], False
    deadline = time.time() + timeout
    while len(out) < n:
        end = buf.find(b"\r\n\r\n")
        if end >= 0:
            lines = buf[:end].split(b"\r\n")
            hs = {}
            for l in lines[1:]:
                k, _, v = l.partition(b":")
                hs[k.strip().lower().decode()] = v.strip().decode()
            ln = int(hs.get("content-length", "0"))
            if len(buf) >= end + 4 + ln:
                out.append((int(lines[0].split()[1]), hs, buf[end + 4:end + 4 + ln]))
                buf = buf[end + 4 + ln:]
                continue
        left = deadline - time.time()
        if left <= 0:
            break
        s.settimeout(left)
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
    return out, closed


def is_closed(s, wait=0.5):
    s.settimeout(wait)
    try:
        return s.recv(1) == b""
    except socket.timeout:
        return False
    except ConnectionResetError:
        return True


def cpu_seconds(pid):
    f = open("/proc/%d/stat" % pid).read().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


main = subprocess.Popen([BIN], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
time.sleep(1.3)  # the memory-ceiling server's first sweep

# Answering later
s = conn(18310)
s.sendall(get("/later") + get("/"))
a, _ = read(s, 2)
check("later: answered from another thread, pipelined request after it waits",
      [(x[0], x[2]) for x in a] == [(200, b"later"), (200, b"hello")], repr([(x[0], x[2]) for x in a]))
s.sendall(get("/later-now"))
a, _ = read(s, 1)
check("later: sent before the handler returned", a and a[0][0] == 201, repr(a))
s.close()

s = conn(18310)
t0 = time.time()
s.sendall(get("/never"))
a, closed = read(s, 1, 4)
check("later: no answer within reply_timeout -> 503", a and a[0][0] == 503 and is_closed(s),
      "%r after %.1f s" % ([x[0] for x in a], time.time() - t0))
s.close()

s = conn(18310)
s.sendall(get("/later"))
s.shutdown(socket.SHUT_WR)  # a client may stop sending and still read
a, closed = read(s, 1)
check("later: a client that half-closed still gets the answer, then the close",
      a and a[0][2] == b"later" and is_closed(s), repr([x[2] for x in a]))
s.close()

s = conn(18310)
s.sendall(get("/later-slow"))
time.sleep(0.05)
s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
s.close()  # a reset: the client is gone
time.sleep(0.8)
s = conn(18310)
s.sendall(get("/last-send"))
a, _ = read(s, 1)
check("later: send after the client reset the connection returns false", a and a[0][2] == b"0", repr(a))

# Handlers
s.sendall(get("/throw") + get("/"))
a, closed = read(s, 2)
check("exception in a handler -> 500, connection still served",
      [x[0] for x in a] == [500, 200] and not closed, repr([x[0] for x in a]))
s.sendall(get("/headers"))
a, _ = read(s, 1)
check("Response::header and a Content-Type override",
      a and a[0][1].get("x-test") == "1" and a[0][1].get("content-type") == "text/html", repr(a))
s.sendall(get("/bad-header"))
a, _ = read(s, 1)
check("invalid response header -> 500", a and a[0][0] == 500, repr(a))
s.sendall(get("/peer"))
a, _ = read(s, 1)
check("Request::peer", a and a[0][2] == b"127.0.0.1", repr(a))
s.sendall(get("/param?x=1&name=J%C3%B6rg+x&y"))
a, _ = read(s, 1)
check("Request::param (form decoding)", a and a[0][2] == "Jörg x|(none)".encode(), repr(a))
s.close()

# Fallback
s = conn(18311)
s.sendall(get("/anything") + get("/", "DELETE"))
a, _ = read(s, 2)
check("fallback takes unrouted requests (instead of 404 and 405)",
      [x[2] for x in a] == [b"fallback GET /anything", b"fallback DELETE /"], repr(a))
s.close()

# Connection limit (3): the longest idle connection makes room
cs = []
for i in range(3):
    c = conn(18312)
    c.sendall(get("/"))
    read(c, 1)
    cs.append(c)
    time.sleep(0.05)
c4 = conn(18312)
c4.sendall(get("/"))
a4, _ = read(c4, 1)
first_closed = is_closed(cs[0])
others = []
for c in cs[1:]:
    c.sendall(get("/"))
    others.append(read(c, 1)[0])
check("max_connections: the longest idle connection is closed for a new one",
      a4 and a4[0][0] == 200 and first_closed and all(o and o[0][0] == 200 for o in others),
      "new=%r first_closed=%s others=%r" % ([x[0] for x in a4], first_closed, [[x[0] for x in o] for o in others]))
for c in cs + [c4]:
    c.close()

# Body budget (1000 bytes): a second waiting body over it -> 503
a_ = conn(18313)
a_.sendall(get("/echo", "POST", "Content-Length: 800\r\n"))
time.sleep(0.2)
b_ = conn(18313)
b_.sendall(get("/echo", "POST", "Content-Length: 800\r\n"))
rb, closed_b = read(b_, 1)
a_.sendall(b"x" * 800)
ra, _ = read(a_, 1)
c_ = conn(18313)
c_.sendall(get("/echo", "POST", "Content-Length: 800\r\n"))
time.sleep(0.2)
c_.sendall(b"y" * 800)
rc, _ = read(c_, 1)
check("body_budget: a waiting body past the budget -> 503; released when answered",
      rb and rb[0][0] == 503 and ra and ra[0][2] == b"x" * 800 and rc and rc[0][0] == 200,
      "second=%r first=%r after=%r" % ([x[0] for x in rb], [x[0] for x in ra], [x[0] for x in rc]))
for c in (a_, b_, c_):
    c.close()

# Minimum rate (1000 B/s over 1 s windows)
s = conn(18314)
t0 = time.time()
s.sendall(get("/echo", "POST", "Content-Length: 10000\r\n") + b"z" * 10)
got = None
while time.time() - t0 < 5:
    try:
        s.sendall(b"z" * 10)
    except OSError:
        break
    s.settimeout(0.3)
    try:
        d = s.recv(4096)
        if d:
            got = d
            break
    except socket.timeout:
        pass
check("min_rate: a body trickling at 33 B/s -> 408",
      got is not None and got.startswith(b"HTTP/1.1 408"), "%r after %.1f s" % (got[:20] if got else None, time.time() - t0))
s.close()
s = conn(18314)
s.sendall(get("/echo", "POST", "Content-Length: 10000\r\n"))
for i in range(5):
    time.sleep(0.4)
    s.sendall(b"w" * 2000)
a, _ = read(s, 1)
check("min_rate: a body at 5000 B/s is taken", a and a[0][0] == 200 and len(a[0][2]) == 10000, repr([x[0] for x in a]))
s.close()

# Memory ceiling (1 byte: always over)
s = conn(18315)
s.sendall(get("/"))
a, closed = read(s, 1)
check("memory_ceiling: past it, new requests -> 503", a and a[0][0] == 503, repr([x[0] for x in a]))
s.close()

# Graceful shutdown: in-flight answered, idle closed, then serve returns
inflight = conn(18310)
inflight.sendall(get("/inflight"))
idle = conn(18310)
idle.sendall(get("/"))
read(idle, 1)
time.sleep(0.05)
q = conn(18310)
t0 = time.time()
q.sendall(get("/quit"))
aq, _ = read(q, 1)
ai, closed_i = read(inflight, 1)
idle_closed = is_closed(idle)
try:
    main.wait(5)
    out = main.stdout.read()
except subprocess.TimeoutExpired:
    out = "(still running)"
    main.kill()
try:
    conn(18310)
    refused = False
except OSError:
    refused = True
check("close(): in-flight request answered (Connection: close), idle closed, serve returns",
      aq and aq[0][2] == b"bye" and ai and ai[0][2] == b"finished" and ai[0][1].get("connection") == "close"
      and idle_closed and "returned 0" in out and refused,
      "quit=%r inflight=%r idle_closed=%s exit=%.2f s %r refused=%s" % (
          [x[2] for x in aq], [(x[2], x[1].get("connection")) for x in ai], idle_closed, time.time() - t0, out.strip(), refused))
errs = main.stderr.read()
check("exceptions are reported on stderr", "threw: boom" in errs, errs.strip().replace("\n", " | ")[:200])

# Shutdown deadline: a request never answered does not hold the server
stuck = subprocess.Popen([BIN, "stuck"])
time.sleep(0.4)
s = conn(18321)
s.sendall(get("/stuck"))
time.sleep(0.2)
t0 = time.time()
stuck.send_signal(signal.SIGTERM)
stuck.wait(10)
dt = time.time() - t0
check("shutdown_timeout: SIGTERM with a request in flight returns at the deadline (1 s)",
      0.8 <= dt <= 2.6 and stuck.returncode == 0 and is_closed(s), "%.2f s, status %s" % (dt, stuck.returncode))
s.close()

# Out of descriptors (RLIMIT_NOFILE 64): accepting pauses, no spinning
acc = subprocess.Popen([BIN, "accept"], stderr=subprocess.PIPE, text=True)
time.sleep(0.4)
many = []
for i in range(100):
    try:
        many.append(socket.create_connection(("127.0.0.1", 18320), timeout=2))
    except OSError:
        break
time.sleep(0.5)
c0 = cpu_seconds(acc.pid)
time.sleep(2)
spent = cpu_seconds(acc.pid) - c0
for c in many:
    c.close()
time.sleep(1.5)
s = conn(18320)
s.sendall(get("/"))
a, _ = read(s, 1)
s.close()
acc.send_signal(signal.SIGTERM)
acc.wait(5)
check("EMFILE: accepting pauses (no spinning), recovers when descriptors free",
      spent < 0.1 and a and a[0][0] == 200,
      "%d connections opened, %.3f s CPU in 2 s, then %r; stderr: %s" % (
          len(many), spent, [x[0] for x in a], acc.stderr.read().strip().splitlines()[:1]))

print("\n%d of %d passed" % (sum(results), len(results)))
sys.exit(0 if all(results) else 1)
