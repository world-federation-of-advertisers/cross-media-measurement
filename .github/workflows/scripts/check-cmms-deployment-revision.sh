#!/usr/bin/env bash
# Copyright 2026 The Cross-Media Measurement Authors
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

set -euo pipefail

commit_ts=$(git show -s --format=%ct "$GITHUB_SHA")
age_days=$(( ($(date -u +%s) - commit_ts) / 86400 ))
if (( age_days <= 5 )); then
  exit 0
fi

# A nightly tag can point to the current main commit after a quiet week.
if ! main_ref=$(git ls-remote --exit-code origin refs/heads/main); then
  echo "::error::Could not verify the current main revision."
  exit 1
fi
read -r main_sha _ <<< "$main_ref"
if [[ "$GITHUB_SHA" == "$main_sha" ]]; then
  echo "Deploying the current main revision ($GITHUB_SHA, $age_days days old)."
  exit 0
fi

echo "::error::Commit $GITHUB_SHA is $age_days days old and is not current main ($main_sha). Start a new Update CMMS run from main."
exit 1
