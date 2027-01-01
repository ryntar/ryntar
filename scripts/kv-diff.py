#!/usr/bin/env python3
"""Sends the same commands to Redis and to ryntar kv and compares the raw replies byte for byte.

    kv-diff.py REDIS_HOST:PORT RYNTAR_HOST:PORT [CASES_FILE]

Each case is one line of space-separated arguments (`\\x..` escapes allowed, a word in "..." may have spaces
and may be empty); a blank line starts a fresh
keyspace (FLUSHALL on both); `#` begins a comment; a line starting with `~` compares the reply as a set of
lines (for orders Redis does not define: SPOP, SRANDMEMBER, RANDOMKEY...), with `!` only the reply type.
Exit status 1 when a reply differs.
"""
import re
import socket
import sys

# a word, or one in quotes
WORD = re.compile(r'(?<!\S)"((?:[^"\\]|\\.)*)"(?!\S)|\S+')


def enc(args):
    out = b"*%d\r\n" % len(args)
    for a in args:
        out += b"$%d\r\n%s\r\n" % (len(a), a)
    return out


class Conn:
    def __init__(self, addr):
        h, p = addr.rsplit(":", 1)
        self.s = socket.create_connection((h, int(p)), timeout=10)
        self.buf = b""

    def line(self):
        while b"\r\n" not in self.buf:
            d = self.s.recv(65536)
            if not d:
                raise EOFError
            self.buf += d
        i = self.buf.index(b"\r\n")
        l, self.buf = self.buf[: i + 2], self.buf[i + 2 :]
        return l

    def exact(self, n):
        while len(self.buf) < n:
            d = self.s.recv(65536)
            if not d:
                raise EOFError
            self.buf += d
        r, self.buf = self.buf[:n], self.buf[n:]
        return r

    def reply(self):
        l = self.line()
        t = l[:1]
        if t in b"$=!":
            n = int(l[1:-2])
            return l if n < 0 else l + self.exact(n + 2)
        if t in b"*~>%|":
            n = int(l[1:-2])
            if n < 0:
                return l
            k = n * 2 if t in b"%|" else n
            return l + b"".join(self.reply() for _ in range(k))
        return l

    def cmd(self, args):
        self.s.sendall(enc(args))
        return self.reply()


def parse(line):
    out = []
    for m in WORD.finditer(line):
        w = m.group(1) if m.group(1) is not None else m.group(0)
        out.append(w.encode().decode("unicode_escape").encode("latin-1"))
    return out


def main():
    a, b = Conn(sys.argv[1]), Conn(sys.argv[2])
    src = open(sys.argv[3]) if len(sys.argv) > 3 else sys.stdin
    fresh = True
    bad = total = 0
    for n, raw in enumerate(src, 1):
        line = raw.rstrip("\n")
        if line.strip() == "":
            fresh = True
            continue
        if line.lstrip().startswith("#"):
            continue
        if fresh:
            for c in (a, b):
                c.cmd([b"FLUSHALL"])
            fresh = False
        mode = ""
        if line[0] in "~!":
            mode, line = line[0], line[1:]
        args = parse(line)
        ra, rb = a.cmd(args), b.cmd(args)
        total += 1
        same = ra == rb
        if mode == "~":
            same = sorted(ra.split(b"\r\n")) == sorted(rb.split(b"\r\n"))
        elif mode == "!":
            same = ra[:1] == rb[:1]
        if not same:
            bad += 1
            print(f"line {n}: {line}\n  redis : {ra!r}\n  ryntar: {rb!r}")
    print(f"{total - bad} of {total} replies match")
    # (no case at all is no success)
    sys.exit(2 if total == 0 else 1 if bad else 0)


if __name__ == "__main__":
    main()
