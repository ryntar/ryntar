#!/usr/bin/env python3
"""Known advisories of the C code in vendor/ (Lua 5.1, QuickJS-ng), from https://osv.dev: `cargo audit` knows crates only.

Ends with 1 when there is one that vendor/advisories.txt does not explain. Usage: scripts/vendored_advisories.py
What it asks for are names of public projects and their versions."""
import json
import re
import sys
import urllib.request
from pathlib import Path

VENDOR = Path(__file__).resolve().parent.parent / "vendor"


def ask(ecosystem, name, version=None):
    body = {"package": {"ecosystem": ecosystem, "name": name}}
    if version:
        body["version"] = version
    found = []
    while True:
        request = urllib.request.Request("https://api.osv.dev/v1/query", json.dumps(body).encode())
        with urllib.request.urlopen(request, timeout=60) as r:
            answer = json.load(r)
        found += answer.get("vulns", [])
        if not answer.get("next_page_token"):
            return found
        body["page_token"] = answer["next_page_token"]


def names(v):
    """The CVE numbers of an advisory, or its own name when it has none."""
    all_of = [v["id"], *v.get("aliases", []), *v.get("upstream", [])]
    cves = {c for n in all_of for c in re.findall(r"CVE-\d+-\d+", n)}
    return cves or {v["id"]}


def text(v):
    return " ".join((v.get("summary") or v.get("details") or "").split())


def main():
    known = set()
    for line in (VENDOR / "advisories.txt").read_text().splitlines():
        if line and not line.startswith("#"):
            known.add(line.split()[0])
    header = (VENDOR / "rquickjs-sys/quickjs/quickjs.h").read_text()
    quickjs = ".".join(re.search(rf"QJS_VERSION_{p} (\d+)", header)[1] for p in ("MAJOR", "MINOR", "PATCH"))

    found = {}
    # (QuickJS-ng has releases, and its advisories say which; each release has had some, so an old one is asked for too:
    # nothing found there would mean that the question is not understood any more)
    js = "github.com/quickjs-ng/quickjs"
    if not ask("GIT", js, "v0.10.0"):
        sys.exit("osv.dev tells no advisories of QuickJS-ng 0.10.0, which has some: has the way to ask changed?")
    for v in ask("GIT", js, f"v{quickjs}"):
        found.setdefault(frozenset(names(v)), f"QuickJS-ng {quickjs}: {text(v)}")
    # (Lua 5.1 has no releases any more: every advisory of Lua, and those of the scripts of Redis and Valkey. Findings of
    # fuzzing without a number are of the version in work, 5.4 and later)
    lua = [v for v in ask("GIT", "github.com/lua/lua") if not v["id"].startswith("OSV-")]
    lua += ask("Debian:13", "lua5.1")
    for server in ("redis", "valkey"):
        lua += [v for v in ask("Bitnami", server) if "lua" in (text(v) + v.get("details", "")).lower()]
    if not any("CVE-2025-49844" in names(v) for v in lua):
        sys.exit("osv.dev does not tell of CVE-2025-49844 in Lua: has the way to ask changed?")
    for v in lua:
        found.setdefault(frozenset(names(v)), f"Lua: {text(v)}")

    new = {n: what for n, what in found.items() if not n & known}
    for n, what in sorted(new.items(), key=lambda x: sorted(x[0])):
        print(f"{', '.join(sorted(n))}: {what[:300]}")
    if new:
        sys.exit(f"{len(new)} advisories are not in vendor/advisories.txt")
    print(f"{len(found)} advisories, all of them known; QuickJS-ng {quickjs}")


main()
