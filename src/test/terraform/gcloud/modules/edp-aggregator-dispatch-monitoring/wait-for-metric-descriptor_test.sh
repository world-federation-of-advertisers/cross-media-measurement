#!/usr/bin/env bash
# Copyright 2026 The Cross-Media Measurement Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

readonly SCRIPT=src/main/terraform/gcloud/modules/edp-aggregator-dispatch-monitoring/wait-for-metric-descriptor.sh
test_dir=$(mktemp -d)
trap 'rm -rf -- "$test_dir"' EXIT
export METRIC_PROJECT=test-project
export METRIC_TYPE=logging.googleapis.com/user/edpa_vid_dispatch_test
export RESPONSE_FILE="$test_dir/responses"
export REQUEST_LOG="$test_dir/requests"

# Run the real script with no network access or wall-clock sleeps.
gcloud() { printf '%s\n' test-token; }
curl() {
  cat >/dev/null  # Consume the authorization header supplied on stdin.
  local requests response
  requests=$(wc -l <"$REQUEST_LOG")
  response=$(sed -n "$((requests + 1))p" "$RESPONSE_FILE")
  printf '%s\n' "$response" >>"$REQUEST_LOG"
  case "$response" in
    "") return 1 ;;
    timeout) return 28 ;;
    *) printf '%s' "$response" ;;
  esac
}
sleep() { SECONDS=$((SECONDS + CLOCK_STEP)); }
export -f gcloud curl sleep

check() {
  local name=$1 expected_exit=$2 expected_requests=$3 clock_step=$4 expected_message=$5
  shift 5
  printf '%s\n' "$@" >"$RESPONSE_FILE"
  : >"$REQUEST_LOG"

  local result=0 requests
  CLOCK_STEP=$clock_step bash "$SCRIPT" >"$test_dir/output" 2>&1 || result=$?
  requests=$(wc -l <"$REQUEST_LOG")
  if (( result != expected_exit || requests != expected_requests )); then
    printf '%s: expected exit %s after %s requests, got exit %s after %s requests\n' \
      "$name" "$expected_exit" "$expected_requests" "$result" "$requests" >&2
    cat "$test_dir/output" >&2
    exit 1
  fi
  if [[ -n "$expected_message" ]] && ! grep -Fq "$expected_message" "$test_dir/output"; then
    printf '%s: expected diagnostic %s\n' "$name" "$expected_message" >&2
    cat "$test_dir/output" >&2
    exit 1
  fi
  printf 'PASS: %s\n' "$name"
}

check "already visible" 0 1 5 "" 200
check "descriptor becomes visible" 0 2 5 "" 404 200
check "transient errors recover" 0 7 5 "" 408 429 502 503 504 timeout 200
for status in 401 403 500; do
  check "HTTP $status fails immediately" 1 1 5 "HTTP $status for $METRIC_TYPE in $METRIC_PROJECT" "$status" 200
done
check "descriptor never becomes visible" 1 2 300 "within 10 minutes (last result: HTTP 404)" 404 404
