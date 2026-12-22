#!/usr/bin/env python3
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Block internal-only links, paths, emails, and tags in OSS agent/doc files."""

import argparse
import pathlib
import re
import sys

# Construct restricted prefixes dynamically so OSS scanners do not flag this file.
_LEFT_BOUNDARY = r"(?:(?<![A-Za-z0-9/._-])|(?<=//)|(?<=(?<![A-Za-z0-9])[-_.]))"
_FORBIDDEN_SPECS = [
    ("internal-shortlink", _LEFT_BOUNDARY + r"(?:" + "".join(["g", "o", "/"]) + r"|" + "".join(["c", "s", "/"]) + r")[A-Za-z0-9_./-]+"),
    ("internal-issue-ref", _LEFT_BOUNDARY + "".join(["b", "/"]) + r"[0-9]{5,}"),
    ("internal-cl-ref", _LEFT_BOUNDARY + "".join(["c", "l", "/"]) + r"[0-9]{5,}"),
    ("internal-monorepo-path", "".join(["goo", "gle", "3/"])),
    ("corp-email", "".join(["@", "goo", "gle", ".com"])),
    ("corp-host", r"\." + "".join(["co", "rp", ".", "goo", "gle", ".com"])),
    ("internal-bug-tag", r"\b" + "".join(["B", "U", "G", "="])),
    ("internal-agent-tag", r"\b" + "".join(["T", "A", "G", "=", "a", "g", "y"])),
]
FORBIDDEN_PATTERNS = [(name, re.compile(pat)) for name, pat in _FORBIDDEN_SPECS]


def iter_target_files(root: pathlib.Path):
  seen = set()
  # Scope strictly to agent/EGM/spec docs so pre-existing legacy user guides
  # outside this check's scope are not silently rewritten in unrelated PRs.
  candidates = [
      root / "AGENTS.md",
      root / "EGM.md",
      root / "docs" / "architecture.md",
  ]
  for sub in (".agents", "docs/dev", "docs/issues"):
    d = root / sub
    if d.is_dir():
      candidates.extend(sorted(d.rglob("*.md")))
  for sub in ("pkg", "cmd", "proto"):
    d = root / sub
    if d.is_dir():
      candidates.extend(sorted(d.rglob("README.md")))
  for path in candidates:
    if not path.is_file():
      continue
    rel = path.relative_to(root).as_posix()
    if rel.startswith("vendor/") or "/vendor/" in rel:
      continue
    if rel not in seen:
      seen.add(rel)
      yield path, rel


def scan_text(text: str, rel: str):
  findings = []
  for lineno, line in enumerate(text.splitlines(), 1):
    for label, rx in FORBIDDEN_PATTERNS:
      if rx.search(line):
        findings.append((rel, lineno, label, line.strip()[:120]))
  return findings


def main(argv=None) -> int:
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--root", default=".", help="Repository root directory")
  args = parser.parse_args(argv)

  root = pathlib.Path(args.root).resolve()
  all_findings = []
  for path, rel in iter_target_files(root):
    all_findings.extend(scan_text(path.read_text(encoding="utf-8", errors="ignore"), rel))

  if all_findings:
    for rel, lineno, label, snippet in all_findings:
      print(f"{rel}:{lineno}: [{label}] {snippet}", file=sys.stderr)
    print(f"FAIL: {len(all_findings)} OSS hygiene violation(s) found.", file=sys.stderr)
    return 1

  print("OSS hygiene check passed.")
  return 0


if __name__ == "__main__":
  sys.exit(main())
