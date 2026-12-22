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
"""Unit tests for hack/verify-escape-hatches.py."""

import importlib.util
import os
import pathlib
import subprocess
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("verify-escape-hatches.py")
SPEC = importlib.util.spec_from_file_location("verify_escape_hatches", SCRIPT)
MOD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MOD)


class VerifyEscapeHatchesTest(unittest.TestCase):

  def test_flags_unjustified_escapes(self):
    diff = """diff --git a/pkg/foo/foo_test.go b/pkg/foo/foo_test.go
+++ b/pkg/foo/foo_test.go
@@ -1,1 +1,4 @@
+t.Skip("flake")
+f.Skipf("bad")
+//nolint:errcheck
+//lint:ignore SA1000 reason missing
"""
    hits = MOD.scan_diff(diff)
    self.assertEqual(len(hits), 4)

  def test_allows_justified_escape_and_skips_vendor(self):
    diff = """diff --git a/pkg/foo/foo_test.go b/pkg/foo/foo_test.go
+++ b/pkg/foo/foo_test.go
@@ -1,1 +1,3 @@
+// escape-hatch-reason: requires CAP_SYS_ADMIN in CI
+t.Skip("needs root")
+t.Log("ok") // escape-hatch-reason: harmless
diff --git a/vendor/bar/bar_test.go b/vendor/bar/bar_test.go
+++ b/vendor/bar/bar_test.go
@@ -1,1 +1,1 @@
+t.Skip("vendored")
"""
    self.assertEqual(MOD.scan_diff(diff), [])

  def test_fails_loud_on_missing_shallow_base_ref(self):
    with tempfile.TemporaryDirectory() as td:
      subprocess.run(["git", "init", "-q"], cwd=td, check=True)
      old = os.environ.get("GITHUB_BASE_REF")
      os.environ["GITHUB_BASE_REF"] = "main"
      try:
        with self.assertRaisesRegex(RuntimeError, "fetch-depth: 0"):
          MOD.select_diff_args(td)
      finally:
        if old is None:
          os.environ.pop("GITHUB_BASE_REF", None)
        else:
          os.environ["GITHUB_BASE_REF"] = old


if __name__ == "__main__":
  unittest.main()
