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
ddl="$(gcloud spanner databases ddl describe kingdom \
  --project="$GCLOUD_PROJECT" --instance="$SPANNER_INSTANCE" --format=json)"
if ! jq -e 'any(.[]; test("^CREATE INDEX MeasurementsByShardStateUpdateTime[[:space:]]+ON[[:space:]]+Measurements\\b"; "i"))' <<< "$ddl" >/dev/null; then
  echo "::error::Kingdom index MeasurementsByShardStateUpdateTime is not ready. Check the update-kingdom-schema init-container logs on the Kingdom data-server pods for migration or index-backfill failures, then retry Configure Kingdom."
  exit 1
fi

if ! jq -e 'any(.[]; test("^CREATE INDEX RequisitionsByDataProviderStateUpdateTime[[:space:]]+ON[[:space:]]+Requisitions\\b"; "i"))' <<< "$ddl" >/dev/null; then
  echo "::error::Kingdom index RequisitionsByDataProviderStateUpdateTime is not ready. Check the update-kingdom-schema init-container logs on the Kingdom data-server pods for migration or index-backfill failures, then retry Configure Kingdom."
  exit 1
fi
