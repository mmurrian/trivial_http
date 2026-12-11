#!/usr/bin/env python3
"""Backpressure: a client sends 200,000 pipelined requests without reading;
the server must stop reading (its memory stays flat), then answer all of them
once the client reads.

Usage: backpressure.py PORT SERVER_PID"""
import socket, sys, time
port, pid = int(sys.argv[1]), int(sys.argv[2])
def rss_kb():
    for l in open("/proc/%d/status" % pid):
        if l.startswith("VmRSS"): return int(l.split()[1])
req = b"GET / HTTP/1.1\r\nHost: t\r\n\r\n"
N = 200000
s = socket.create_connection(("127.0.0.1", port))
s.setblocking(False)
data = req * N
sent = 0
t0 = time.time()
before = rss_kb()
# Send without reading for 2 s: the server must stop reading (bounded memory),
# not buffer 200k answers.
while time.time() - t0 < 2.0 and sent < len(data):
    try:
        sent += s.send(data[sent:sent + 65536])
    except BlockingIOError:
        time.sleep(0.01)
during = rss_kb()
print("sent %d of %d bytes before the server pushed back; server RSS %d -> %d KiB" % (sent, len(data), before, during))
s.setblocking(True)
s.settimeout(10)
got = b""
import threading
def writer():
    global sent
    while sent < len(data):
        sent += s.send(data[sent:sent + 65536])
th = threading.Thread(target=writer); th.start()
want = N * len(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 5\r\n\r\nhello")
while len(got) < want:
    c = s.recv(1 << 20)
    if not c: break
    got += c
th.join()
print("read %d of %d answer bytes, all hello: %s; server RSS after %d KiB" % (len(got), want, got.count(b"hello") == N, rss_kb()))
