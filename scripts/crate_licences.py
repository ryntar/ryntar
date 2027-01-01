#!/usr/bin/env python3
"""Writes THIRD-PARTY-CRATES.md: the crates the programs are built from, and the licence texts that come with them.

Run it after a change of Cargo.lock (a test of rdb-server compares the two): scripts/crate_licences.py
It reads the sources of the crates that cargo has already (`cargo fetch` gets them)."""
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NAMES = re.compile(r"licen[cs]e|^copying|^notice|^copyright", re.I)
# Crates whose package has no licence text: the crate of the same repository whose text is theirs too, or a file here
# with the text of the repository.
ELSEWHERE = {
    "alloc-stdlib": "alloc-no-stdlib",
    "mlua-sys": "mlua",
    "rquickjs-core": "rquickjs",
    "whatlang": ROOT / "scripts/licences/whatlang.txt",
}
# Texts of a choice that is not taken: (crate, end of the path).
NOT_TAKEN = [("zstd-sys", "zstd/COPYING")]
HEAD = """# Rust crates

The programs are built from these crates (`Cargo.lock`; some are for the tests or for other systems only), under the
terms named here; below are the licence texts and notices that come with their sources, equal ones once. Written by
`scripts/crate_licences.py`. Data and code from other projects that are part of this repository are in THIRD-PARTY.md.

Where a choice of licences includes Apache-2.0, its text is the file LICENSE. The sources of zstd may be used under a BSD
licence or under the GNU General Public License version 2, as one chooses: here they are used under the BSD licence.

"""


def plain(text):
    return re.sub(r"\W+", " ", text).strip().lower()


def beside_apache(text):
    """What a text says besides the Apache License 2.0, which is the file LICENSE: all of it when that is not in it."""
    if "apache license version 2 0 january 2004" not in plain(text)[:200]:
        return text
    rest = re.split(r"END OF TERMS AND CONDITIONS", text, maxsplit=1, flags=re.I)[-1]
    how = list(re.finditer(r"limitations\s+under\s+the\s+License\.?", rest, re.I))
    if how:
        return rest[how[0].end() :].strip()
    # (some have the advice on how to apply the licence cut short)
    return "" if plain(rest).startswith("appendix how to apply the apache license") else rest.strip()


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
            if not NAMES.search(f.name) or not f.is_file() or f.suffix in (".rs", ".html", ".py", ".a"):
                continue
            if any(p["name"] == n and f.as_posix().endswith(end) for n, end in NOT_TAKEN):
                continue
            whole = f.read_text(errors="replace").strip()
            text = beside_apache(whole)
            if plain(text):
                text = text if text == whole else f"(after the Apache License 2.0)\n\n{text}"
                texts.setdefault(plain(text), (text, []))[1].append(name)
    with_text = {n.split()[0] for _, names in texts.values() for n in names}
    for name, terms, _ in sorted(set(crates)):
        of = ELSEWHERE.get(name.split()[0])
        if isinstance(of, Path):
            text = of.read_text().strip()
            texts.setdefault(plain(text), (text, []))[1].append(name)
        elif of:
            there = [names for _, names in texts.values() if any(n.split()[0] == of for n in names)]
            for names in there:
                names.append(name)
            if not there:
                raise SystemExit(f"{name}: no text of {of}, which it is to have the text of")
        elif name.split()[0] not in with_text and "Apache-2.0" not in terms:
            raise SystemExit(f"{name} ({terms}) has no licence text: add the one of its repository to ELSEWHERE")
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
