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

job="requisition-metrics-check-${GITHUB_RUN_ID:?}-${GITHUB_RUN_ATTEMPT:?}"
kubectl=(kubectl --namespace=default --request-timeout=15s)

# Reuse the exporter image, network policy labels, and mTLS configuration.
# Detach the check from the CronJob so its concurrency policy still governs only exports.
"${kubectl[@]}" create job "$job" --from=cronjob/operational-metrics-cronjob --dry-run=client -o json |
  jq -e '
    if ([.spec.template.spec.containers[] | select(.name == "operational-metrics-container")] | length) != 1
    then error("Expected one operational metrics container.")
    else .
    end
    | del(.metadata.ownerReferences)
    | .spec.backoffLimit = 0
    | .spec.activeDeadlineSeconds = 300
    | .spec.ttlSecondsAfterFinished = 600
    | (.spec.template.spec.containers[] | select(.name == "operational-metrics-container").args)
      += ["--check-requisition-reads"]
  ' | "${kubectl[@]}" create -f -

cleanup() {
  "${kubectl[@]}" logs "job/$job" --container=operational-metrics-container \
    --pod-running-timeout=5s || true
  "${kubectl[@]}" delete job "$job" --ignore-not-found --wait=false || true
}
trap cleanup EXIT

deadline=$((SECONDS + 330))
while (( SECONDS < deadline )); do
  status=$("${kubectl[@]}" get job "$job" -o json |
    jq -r '.status.conditions // [] | map(select(.status == "True") | .type) | join(" ")')
  case " $status " in
    *" Complete "*) exit 0 ;;
    *" Failed "*|*" FailureTarget "*)
      echo "::error::Kingdom requisition metrics read failed."
      exit 1
      ;;
  esac
  sleep 5
done
echo "::error::Timed out waiting for the Kingdom requisition metrics check."
exit 1
