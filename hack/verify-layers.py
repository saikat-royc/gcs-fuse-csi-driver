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
"""Enforce verified Go package import boundaries and top-level repo layout."""

import argparse
import json
import pathlib
import subprocess
import sys

MODULE_PREFIX = "github.com/googlecloudplatform/gcs-fuse-csi-driver/"

PURE_LEAVES = frozenset({
    "pkg/util",
    "pkg/util/goclientobjectcommands",
    "pkg/profiles/util",
    "pkg/cloud_provider/metadata",
})

WEBHOOK_ALLOWED_IMPORTS = frozenset({
    "pkg/util",
    "pkg/profiles/util",
})

FORBIDDEN_RUNTIME_TARGETS = frozenset({
    "pkg/csi_driver",
    "pkg/csi_mounter",
    "pkg/sidecar_mounter",
})

NO_RUNTIME_IMPORTERS = frozenset({
    "pkg/profiles",
    "cmd/webhook",
})

TOP_LEVEL_DIRS = frozenset({
    ".agents",
    ".git",
    ".github",
    ".prow",
    "bin",
    "cmd",
    "deploy",
    "docs",
    "examples",
    "hack",
    "pkg",
    "proto",
    "test",
    "vendor",
})


def check_top_level_dirs(root: pathlib.Path):
  errors = []
  if (root / ".git").exists():
    proc = subprocess.run(
        ["git", "-C", str(root), "ls-files"],
        check=True,
        capture_output=True,
        text=True,
    )
    top_dirs = sorted({
        rel.split("/", 1)[0]
        for rel in proc.stdout.splitlines()
        if "/" in rel
    })
  else:
    top_dirs = sorted(entry.name for entry in root.iterdir() if entry.is_dir())
  for name in top_dirs:
    if name not in TOP_LEVEL_DIRS:
      errors.append(f"unexpected top-level directory: {name}")
  return errors


def check_import_graph(packages):
  """Validate internal imports from `go list -json` package dicts."""
  errors = []
  for pkg in packages:
    imp_path = pkg.get("ImportPath", "")
    if not imp_path.startswith(MODULE_PREFIX):
      continue
    rel = imp_path[len(MODULE_PREFIX):]
    internal_imps = sorted(
        i[len(MODULE_PREFIX):]
        for i in pkg.get("Imports", [])
        if i.startswith(MODULE_PREFIX)
    )
    if rel in PURE_LEAVES and internal_imps:
      errors.append(f"pure leaf {rel} must not import internal packages: {internal_imps}")
    if rel == "pkg/webhook":
      disallowed = [i for i in internal_imps if i not in WEBHOOK_ALLOWED_IMPORTS]
      if disallowed:
        errors.append(f"pkg/webhook may only import {sorted(WEBHOOK_ALLOWED_IMPORTS)}, got: {disallowed}")
    if rel in NO_RUNTIME_IMPORTERS:
      bad = [i for i in internal_imps if i in FORBIDDEN_RUNTIME_TARGETS]
      if bad:
        errors.append(f"{rel} must not import runtime packages: {bad}")
    if rel.startswith("pkg/"):
      bad_cmd = [i for i in internal_imps if i.startswith("cmd/")]
      if bad_cmd:
        errors.append(f"library package {rel} must not import cmd/: {bad_cmd}")
  return errors


def load_packages(root: pathlib.Path):
  proc = subprocess.run(
      ["go", "list", "-mod=vendor", "-json", "./pkg/...", "./cmd/..."],
      cwd=root,
      check=True,
      capture_output=True,
      text=True,
  )
  dec = json.JSONDecoder()
  out = []
  idx = 0
  s = proc.stdout
  while idx < len(s):
    while idx < len(s) and s[idx].isspace():
      idx += 1
    if idx >= len(s):
      break
    obj, idx = dec.raw_decode(s, idx)
    out.append(obj)
  return out


def main(argv=None) -> int:
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--root", default=".", help="Repository root directory")
  args = parser.parse_args(argv)

  root = pathlib.Path(args.root).resolve()
  errors = check_top_level_dirs(root)
  errors.extend(check_import_graph(load_packages(root)))

  if errors:
    for err in errors:
      print(f"LAYER VIOLATION: {err}", file=sys.stderr)
    return 1

  print("Layer verification passed.")
  return 0


if __name__ == "__main__":
  sys.exit(main())
