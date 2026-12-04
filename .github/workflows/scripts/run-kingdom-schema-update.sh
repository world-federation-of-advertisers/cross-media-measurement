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

job="kingdom-schema-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
deployment="gcp-kingdom-data-server-deployment"

kube() {
  kubectl --namespace=default --request-timeout=30s "$@"
}

current_deployment=$(kube get deployment "$deployment" --ignore-not-found -o json)
if [[ -z "$current_deployment" ]]; then
  # The initial deployment has no running server. Its init container applies the schema
  # before the first data-server pod can serve requests.
  echo "No existing Kingdom data server. The initial deployment will apply the schema."
  echo "deferred=true" >> "$GITHUB_OUTPUT"
  exit 0
fi

# Use the deployed updater's Spanner arguments, Workload Identity, and pod settings,
# but run the new image as a Job. Do not use the data server's Service selector.
job_spec=$(jq -e --arg job "$job" --arg tag "$IMAGE_TAG" '
    .spec.template.spec as $pod
    | first($pod.initContainers[] | select(.name == "update-kingdom-schema")) as $updater
    | ($updater.image | sub("(:[^/:@]+|@sha256:[[:xdigit:]]+)$"; "")) as $image
    | if ($image | endswith("/kingdom/spanner-update-schema")) and ($pod.serviceAccountName | length > 0)
      then {
        apiVersion: "batch/v1",
        kind: "Job",
        metadata: {name: $job},
        spec: {
          suspend: true,
          backoffLimit: 0,
          ttlSecondsAfterFinished: 3600,
          template: {
            spec: ($pod | {
              serviceAccountName, securityContext, nodeSelector, tolerations, imagePullSecrets,
              volumes: [.volumes[]? | select(.name == "java-config" or .name == "heap-dumps")]
            } | with_entries(select(.value != null)) | . + {
              restartPolicy: "Never",
              containers: [($updater | .image = ($image + ":" + $tag) |
                .volumeMounts = [.volumeMounts[]? | select(.name == "java-config" or .name == "heap-dumps")])]
            })
          }
        }
      } else error("Kingdom deployment does not provide the expected schema updater") end' <<< "$current_deployment")

uid=$(kube create -f - -o jsonpath='{.metadata.uid}' <<< "$job_spec")

# Start the Job only after its egress policy exists. The cluster policies already
# allow DNS and Workload Identity. The Job needs HTTPS for Spanner, and no ingress.
if ! jq -n --arg job "$job" --arg uid "$uid" '
  {
    apiVersion: "networking.k8s.io/v1",
    kind: "NetworkPolicy",
    metadata: {
      name: $job,
      ownerReferences: [{apiVersion: "batch/v1", kind: "Job", name: $job, uid: $uid}]
    },
    spec: {
      podSelector: {matchLabels: {"batch.kubernetes.io/job-name": $job}},
      policyTypes: ["Egress"],
      egress: [{ports: [{port: 443, protocol: "TCP"}]}]
    }
  }' | kube create -f -; then
  kube delete job "$job" --wait=false
  exit 1
fi
kube patch job "$job" --type=merge -p '{"spec":{"suspend":false}}'

deadline=$((SECONDS + 1800))
while (( SECONDS < deadline )); do
  status=$(kube get job "$job" -o json)
  if jq -e 'any(.status.conditions[]?; .type == "Complete" and .status == "True")' <<< "$status" >/dev/null; then
    echo "Kingdom schema updater completed."
    exit 0
  fi
  if jq -e 'any(.status.conditions[]?; .type == "Failed" and .status == "True")' <<< "$status" >/dev/null; then
    kube logs "job/$job" --tail=80 || true
    echo "::error::Kingdom schema updater failed."
    exit 1
  fi
  sleep 5
done

# Leave an in-flight migration running so it can finish and release its Liquibase lock.
echo "::error::Kingdom schema updater is still running after 30 minutes: job/$job."
exit 1
