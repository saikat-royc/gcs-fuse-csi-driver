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
"""Unit tests for hack/verify-oss-hygiene.py."""

import importlib.util
import pathlib
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("verify-oss-hygiene.py")
SPEC = importlib.util.spec_from_file_location("verify_oss_hygiene", SCRIPT)
MOD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MOD)


class VerifyOssHygieneTest(unittest.TestCase):

  def test_clean_markdown_passes(self):
    sample = (
        "# Title\n\n"
        "See docs/dev/code-layout.md, https://github.com/org/repo/issues/123,\n"
        "https://github.com/golang/go/issues/75031, cloud.google.com/go/storage,\n"
        "github.com/foo/go/bar, https://pkg.go.dev/context,\n"
        "github.com/googleapis/gax-go/v2, k8s.io/client-go/tools/cache,\n"
        "and opentelemetry-operations-go/exporter/metric.\n"
    )
    self.assertEqual(MOD.scan_text(sample, "AGENTS.md"), [])

  def test_detects_internal_patterns(self):
    bad_short = "See " + "".join(["g", "o", "/", "foo-bar"])
    bad_http_short = "See http://" + "".join(["g", "o", "/", "secret-doc"])
    bad_https_cs = "See https://" + "".join(["c", "s", "/", "bar"])
    bad_upper_http_short = "See HTTPS://" + "".join(["g", "o", "/", "x"])
    bad_mixed_http_short = "See Http://" + "".join(["g", "o", "/", "x"])
    bad_proto_rel_short = "//" + "".join(["g", "o", "/", "x"])
    bad_bold_bug = "**" + "".join(["b", "/", "12345678"]) + "**"
    bad_under_bug = "__" + "".join(["b", "/", "12345678"]) + "__"
    bad_under_short = "_" + "".join(["g", "o", "/", "x"]) + "_"
    bad_under2_short = "__" + "".join(["g", "o", "/", "foo"]) + "__"
    bad_under_cl = "_" + "".join(["c", "l", "/", "98765432"]) + "_"
    bad_italic_short = "*" + "".join(["g", "o", "/", "x"]) + "*"
    bad_table_short = "|" + "".join(["g", "o", "/", "foo"]) + "|"
    bad_colon_short = "see:" + "".join(["g", "o", "/", "x"])
    bad_dash_short = "-" + "".join(["g", "o", "/", "x"])
    bad_curly_short = "\u201c" + "".join(["g", "o", "/", "x"]) + "\u201d"
    bad_bug = "Tracked in " + "".join(["b", "/", "12345678"])
    bad_cl = "Review " + "".join(["c", "l", "/", "98765432"])
    bad_path = "Path " + "".join(["goo", "gle", "3/", "pkg/x"])
    bad_email = "Owner alice" + "".join(["@", "goo", "gle", ".com"])
    bad_host = "https://x" + "".join([".co", "rp.", "goo", "gle", ".com"])
    for text, expected in [
        (bad_short, "internal-shortlink"),
        (bad_http_short, "internal-shortlink"),
        (bad_https_cs, "internal-shortlink"),
        (bad_upper_http_short, "internal-shortlink"),
        (bad_mixed_http_short, "internal-shortlink"),
        (bad_proto_rel_short, "internal-shortlink"),
        (bad_bold_bug, "internal-issue-ref"),
        (bad_under_bug, "internal-issue-ref"),
        (bad_under_short, "internal-shortlink"),
        (bad_under2_short, "internal-shortlink"),
        (bad_under_cl, "internal-cl-ref"),
        (bad_italic_short, "internal-shortlink"),
        (bad_table_short, "internal-shortlink"),
        (bad_colon_short, "internal-shortlink"),
        (bad_dash_short, "internal-shortlink"),
        (bad_curly_short, "internal-shortlink"),
        (bad_bug, "internal-issue-ref"),
        (bad_cl, "internal-cl-ref"),
        (bad_path, "internal-monorepo-path"),
        (bad_email, "corp-email"),
        (bad_host, "corp-host"),
    ]:
      hits = MOD.scan_text(text, "docs/sample.md")
      self.assertEqual([h[2] for h in hits], [expected], msg=text)

  def test_main_skips_vendor_and_fails_on_leak(self):
    with tempfile.TemporaryDirectory() as td:
      root = pathlib.Path(td)
      (root / "docs").mkdir()
      (root / "vendor" / "foo").mkdir(parents=True)
      (root / "AGENTS.md").write_text("# Clean\n", encoding="utf-8")
      (root / "vendor" / "foo" / "README.md").write_text(
          "".join(["goo", "gle", "3/", "ignored"]), encoding="utf-8"
      )
      self.assertEqual(MOD.main(["--root", str(root)]), 0)
      (root / "docs" / "issues" / "bad.md").parent.mkdir(parents=True)
      (root / "docs" / "issues" / "bad.md").write_text(
          "Link: " + "".join(["g", "o", "/", "secret-doc"]) + "\n", encoding="utf-8"
      )
      self.assertEqual(MOD.main(["--root", str(root)]), 1)


if __name__ == "__main__":
  unittest.main()
