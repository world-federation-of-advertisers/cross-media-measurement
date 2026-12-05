#!/usr/bin/env bash
# Copyright 2026 The Cross-Media Measurement Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

# GetDatabaseDdl omits pending schema updates, including index backfills.
error_file=$(mktemp)
trap 'rm -f "$error_file"' EXIT
if ! ddl="$(gcloud spanner databases ddl describe kingdom \
  --project="$GCLOUD_PROJECT" --instance="$SPANNER_INSTANCE" --format=json 2>"$error_file")"; then
  if [[ "${1:-}" == "--probe" ]] && grep -q 'NOT_FOUND:' "$error_file"; then
    echo "ready=false" >> "$GITHUB_OUTPUT"
    exit 0
  fi
  cat "$error_file" >&2
  exit 1
fi
ready=$(jq -er '
  if type == "array" and all(.[]; type == "string")
    then any(.[]; test("^CREATE INDEX MeasurementsByShardStateUpdateTime[[:space:]]+ON[[:space:]]+Measurements\\b"; "i")) | tostring
    else error("Unexpected Kingdom DDL format")
  end' <<< "$ddl")
if [[ "${1:-}" == "--probe" ]]; then
  echo "ready=$ready" >> "$GITHUB_OUTPUT"
elif [[ "$ready" != "true" ]]; then
  echo "::error::Kingdom schema is missing the usable MeasurementsByShardStateUpdateTime index."
  exit 1
fi
