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
"""Block newly added unjustified Skip/nolint/lint:ignore escape hatches in Go diffs."""

import argparse
import os
import re
import subprocess
import sys

ESCAPE_RE = re.compile(
    r"(?:\b(?:t|b|f|tb)\.Skip(?:f|Now)?\s*\(|//\s*nolint\b|//\s*lint:ignore\b)"
)
REASON_TOKEN = "// escape-hatch-reason:"


def _git(root, *args):
  return subprocess.run(
      ["git", *args],
      cwd=root,
      capture_output=True,
      text=True,
  )


def select_diff_args(root, base_override=None):
  if base_override:
    chk = _git(root, "rev-parse", "--verify", base_override)
    if chk.returncode != 0:
      raise RuntimeError(f"cannot resolve --base ref {base_override!r}: {chk.stderr.strip()}")
    return ["diff", "-U1", f"{base_override}...HEAD"]

  gh_base = os.environ.get("GITHUB_BASE_REF", "").strip()
  if gh_base:
    ref = f"origin/{gh_base}"
    chk = _git(root, "rev-parse", "--verify", ref)
    if chk.returncode != 0:
      raise RuntimeError(
          f"GITHUB_BASE_REF={gh_base!r} set but {ref!r} is missing (shallow clone?); "
          "set fetch-depth: 0 in actions/checkout"
      )
    return ["diff", "-U1", f"{ref}...HEAD"]

  dirty = _git(root, "status", "--porcelain", "--", "*.go")
  if dirty.returncode == 0 and dirty.stdout.strip():
    return ["diff", "-U1", "HEAD"]

  prev = _git(root, "rev-parse", "--verify", "HEAD~1")
  if prev.returncode == 0:
    return ["diff", "-U1", "HEAD~1..HEAD"]
  return None


def scan_diff(diff_text: str):
  findings = []
  cur_file = None
  prev_added = ""
  for line in diff_text.splitlines():
    if line.startswith("+++ b/"):
      cur_file = line[6:].strip()
      prev_added = ""
      continue
    if not cur_file or not cur_file.endswith(".go"):
      continue
    if cur_file.startswith("vendor/") or "/vendor/" in cur_file:
      continue
    if line.startswith("+++") or line.startswith("---"):
      continue
    if line.startswith("+"):
      code = line[1:]
      if ESCAPE_RE.search(code):
        if REASON_TOKEN not in code and REASON_TOKEN not in prev_added:
          findings.append((cur_file, code.strip()[:120]))
      prev_added = code
    elif line.startswith(" "):
      prev_added = line[1:]
    else:
      prev_added = ""
  return findings


def main(argv=None) -> int:
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--root", default=".", help="Repository root directory")
  parser.add_argument("--base", default=None, help="Explicit git base ref")
  args = parser.parse_args(argv)

  try:
    diff_args = select_diff_args(args.root, args.base)
  except RuntimeError as exc:
    print(f"ERROR: {exc}", file=sys.stderr)
    return 1

  if diff_args is None:
    print("Escape-hatch check skipped (no base commit).")
    return 0

  proc = _git(args.root, *diff_args, "--", "*.go")
  if proc.returncode != 0:
    print(f"ERROR: git {' '.join(diff_args)} failed: {proc.stderr.strip()}", file=sys.stderr)
    return 1

  findings = scan_diff(proc.stdout)
  if findings:
    for path, code in findings:
      print(f"ESCAPE HATCH: {path}: {code} (add '{REASON_TOKEN} <why>')", file=sys.stderr)
    return 1

  print("Escape-hatch check passed.")
  return 0


if __name__ == "__main__":
  sys.exit(main())
