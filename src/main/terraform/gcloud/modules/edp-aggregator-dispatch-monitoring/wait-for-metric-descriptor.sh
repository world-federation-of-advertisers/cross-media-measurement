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

descriptor_url="https://monitoring.googleapis.com/v3/projects/$METRIC_PROJECT/metricDescriptors/$METRIC_TYPE"
if ! access_token=$(gcloud auth print-access-token); then
  echo "Could not authenticate to check $METRIC_TYPE in $METRIC_PROJECT." >&2
  exit 1
fi

# Cloud Monitoring can take up to 10 minutes to see a new log-based metric.
deadline=$((SECONDS + 600))
last_result="no response"
while (( (remaining = deadline - SECONDS) > 0 )); do
  request_timeout=$((remaining < 10 ? remaining : 10))
  # Pass the authorization header on stdin so the token is not in curl's arguments.
  if status=$(
    printf 'header = "Authorization: Bearer %s"\n' "$access_token" |
      curl -q --silent --show-error --config - --output /dev/null \
        --write-out '%{http_code}' --max-time "$request_timeout" "$descriptor_url"
  ); then
    last_result="HTTP $status"
    case "$status" in
      200) exit 0 ;;
      404|408|429|500|502|503|504) ;;
      *)
        echo "Cloud Monitoring returned $last_result for $METRIC_TYPE in $METRIC_PROJECT." >&2
        exit 1
        ;;
    esac
  else
    curl_status=$?
    last_result="curl exit $curl_status"
    # curl exit 28 means a request timed out.
    if (( curl_status != 28 )); then
      echo "Could not check $METRIC_TYPE in $METRIC_PROJECT ($last_result)." >&2
      exit 1
    fi
  fi

  if (( deadline - SECONDS <= 5 )); then
    break
  fi
  sleep 5
done

echo "$METRIC_TYPE did not become visible in Cloud Monitoring in $METRIC_PROJECT within 10 minutes (last result: $last_result)." >&2
exit 1
