#!/bin/bash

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
#
# Advisory check (always exits 0): warns when pkg/<dir>/*.go changes without
# a co-located pkg/<dir>/README.md update.
set -o nounset
set -o pipefail

REPO_ROOT=$(git rev-parse --show-toplevel 2>/dev/null || pwd)
cd "${REPO_ROOT}" || exit 0

changed_files=""
if [[ -n "${GITHUB_BASE_REF:-}" ]] && git rev-parse --verify "origin/${GITHUB_BASE_REF}" >/dev/null 2>&1; then
  changed_files=$(git diff --name-only "origin/${GITHUB_BASE_REF}...HEAD" 2>/dev/null || true)
elif [[ -n "$(git status --porcelain -- 'pkg/' 2>/dev/null)" ]]; then
  changed_files=$(git diff --name-only HEAD -- 'pkg/' 2>/dev/null || true)
elif git rev-parse --verify HEAD~1 >/dev/null 2>&1; then
  changed_files=$(git diff --name-only HEAD~1..HEAD -- 'pkg/' 2>/dev/null || true)
fi

if [[ -z "${changed_files}" ]]; then
  echo "README sync advisory: no pkg/ changes to inspect."
  exit 0
fi

warnings=0
while IFS= read -r pkg_dir; do
  [[ -z "${pkg_dir}" ]] && continue
  if ! grep -Fxq "${pkg_dir}/README.md" <<< "${changed_files}"; then
    echo "ADVISORY: ${pkg_dir}/*.go changed without updating ${pkg_dir}/README.md"
    warnings=$((warnings + 1))
  fi
done < <(grep -E '^pkg/.+\.go$' <<< "${changed_files}" | grep -v '/vendor/' | xargs -r -n1 dirname | sort -u)

if [[ "${warnings}" -eq 0 ]]; then
  echo "README sync advisory: all changed pkg/ directories updated README.md."
fi
exit 0
