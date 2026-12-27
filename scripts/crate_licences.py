#!/usr/bin/env python3
"""Writes THIRD-PARTY-CRATES.md: the crates the programs are built from, and the licence texts that come with them.

Run it after a change of Cargo.lock (a test of rdb-server compares the two): scripts/crate_licences.py
It reads the sources of the crates that cargo has already (`cargo fetch` gets them)."""
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NAMES = re.compile(r"^(un)?licen[cs]e|^copying|^notice|^copyright", re.I)
HEAD = """# Rust crates

The programs are built from these crates (`Cargo.lock`; some are for the tests or for other systems only), under the
terms named here; below are the licence texts and notices that come with their sources, equal ones once. Written by
`scripts/crate_licences.py`. Data and code from other projects that are part of this repository are in THIRD-PARTY.md.

Where a choice of licences includes Apache-2.0, its text is the file LICENSE.

"""


def plain(text):
    return re.sub(r"\W+", " ", text).strip().lower()


def main():
    out = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--locked"], cwd=ROOT, capture_output=True, check=True
    ).stdout
    crates, texts = [], {}
    for p in json.loads(out)["packages"]:
        folder = Path(p["manifest_path"]).parent
        vendored = folder.is_relative_to(ROOT / "vendor")
        if not p["source"] and not vendored:
            continue
        name = f"{p['name']} {p['version']}"
        crates.append((name, p["license"] or "see the text below", p["repository"] or ""))
        for f in sorted(folder.rglob("*")):
            if not NAMES.match(f.name) or not f.is_file() or f.suffix in (".rs", ".html", ".py"):
                continue
            text = f.read_text(errors="replace").strip()
            apache = "apache license version 2 0 january 2004" in plain(text)[:200] and "llvm" not in text.lower()
            if text and not apache:
                texts.setdefault(plain(text), (text, []))[1].append(name)
    lines = [HEAD, "| Crate | Terms | Source |\n|---|---|---|\n"]
    lines += [f"| {n} | {t} | {r} |\n" for n, t, r in sorted(set(crates))]
    # (features nobody turns on have their crates in Cargo.lock too, and nowhere else)
    lock = re.findall(r'name = "(.*)"\nversion = "(.*)"\nsource', (ROOT / "Cargo.lock").read_text())
    unused = sorted({f"{n} {v}" for n, v in lock} - {c[0] for c in crates})
    if unused:
        lines.append(f"\nIn `Cargo.lock` only, part of no program: {', '.join(f'`{n}`' for n in unused)}.\n")
    for text, names in sorted(texts.values(), key=lambda t: t[1][0]):
        lines.append(f"\n## {', '.join(sorted(set(names)))}\n\n```\n{text.replace('```', chr(39) * 3)}\n```\n")
    (ROOT / "THIRD-PARTY-CRATES.md").write_text("".join(line.replace("\r", "").replace("\f", "") for line in lines))


main()
