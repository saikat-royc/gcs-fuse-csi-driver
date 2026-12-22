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
"""Unit tests for hack/verify-layers.py."""

import importlib.util
import pathlib
import subprocess
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("verify-layers.py")
SPEC = importlib.util.spec_from_file_location("verify_layers", SCRIPT)
MOD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MOD)
P = MOD.MODULE_PREFIX


class VerifyLayersTest(unittest.TestCase):

  def test_valid_graph_passes(self):
    pkgs = [
        {"ImportPath": P + "pkg/util", "Imports": []},
        {"ImportPath": P + "pkg/webhook", "Imports": [P + "pkg/util", P + "pkg/profiles/util"]},
        {"ImportPath": P + "cmd/webhook", "Imports": [P + "pkg/util", P + "pkg/webhook"]},
        {"ImportPath": P + "pkg/profiles", "Imports": [P + "pkg/util", P + "pkg/webhook"]},
    ]
    self.assertEqual(MOD.check_import_graph(pkgs), [])

  def test_pure_leaf_violation(self):
    pkgs = [{"ImportPath": P + "pkg/util", "Imports": [P + "pkg/metrics"]}]
    errs = MOD.check_import_graph(pkgs)
    self.assertEqual(len(errs), 1)
    self.assertIn("pure leaf pkg/util", errs[0])

  def test_forbidden_cmd_webhook_to_runtime(self):
    pkgs = [{"ImportPath": P + "cmd/webhook", "Imports": [P + "pkg/csi_driver"]}]
    errs = MOD.check_import_graph(pkgs)
    self.assertEqual(len(errs), 1)
    self.assertIn("cmd/webhook must not import runtime", errs[0])

  def test_forbidden_pkg_to_cmd(self):
    pkgs = [{"ImportPath": P + "pkg/metrics", "Imports": [P + "cmd/csi_driver"]}]
    errs = MOD.check_import_graph(pkgs)
    self.assertEqual(len(errs), 1)
    self.assertIn("must not import cmd/", errs[0])

  def test_unexpected_top_level_dir(self):
    with tempfile.TemporaryDirectory() as td:
      root = pathlib.Path(td)
      (root / "pkg").mkdir()
      self.assertEqual(MOD.check_top_level_dirs(root), [])
      (root / "scratch_unexpected").mkdir()
      errs = MOD.check_top_level_dirs(root)
      self.assertEqual(len(errs), 1)
      self.assertIn("scratch_unexpected", errs[0])

  def test_git_repo_ignores_untracked_dirs_but_blocks_tracked(self):
    with tempfile.TemporaryDirectory() as td:
      root = pathlib.Path(td)
      subprocess.run(["git", "-C", str(root), "init", "-q"], check=True)
      (root / "pkg").mkdir()
      (root / "pkg" / "a.go").write_text("package pkg\n", encoding="utf-8")
      subprocess.run(["git", "-C", str(root), "add", "pkg/a.go"], check=True)
      # Untracked local/gitignored dirs must not break verify-layers.py.
      (root / ".idea").mkdir()
      (root / "gcsfuse").mkdir()
      self.assertEqual(MOD.check_top_level_dirs(root), [])
      # A tracked unexpected top-level directory must fail.
      (root / "unexpected_tracked").mkdir()
      (root / "unexpected_tracked" / "x.txt").write_text("x\n", encoding="utf-8")
      subprocess.run(
          ["git", "-C", str(root), "add", "unexpected_tracked/x.txt"],
          check=True,
      )
      errs = MOD.check_top_level_dirs(root)
      self.assertEqual(len(errs), 1)
      self.assertIn("unexpected_tracked", errs[0])


if __name__ == "__main__":
  unittest.main()
