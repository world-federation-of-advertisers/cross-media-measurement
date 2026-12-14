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
umask 077

case "${GCLOUD_PROJECT:?}" in
  halo-cmm-dev|halo-cmm-head) ;;
  *) echo "The synthetic deletion identity is only for Halo dev and Head" >&2; exit 2 ;;
esac
[[ "${GKE_CONFIG_SERVICE_ACCOUNT:?}" == "gke-configuration@$GCLOUD_PROJECT.iam.gserviceaccount.com" ]]

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
key_secret=edpa-deletion-submitter-tls-key
cert_secret=edpa-deletion-submitter-tls-pem

secret() {
  gcloud secrets "$@" --project="$GCLOUD_PROJECT" --quiet
}

ensure_secret() {
  local output
  if output=$(secret describe "$1" --format='value(name)' 2>&1); then
    return
  fi
  if [[ "$output" != *NOT_FOUND:* ]]; then
    printf '%s\n' "$output" >&2
    return 1
  fi
  secret create "$1" --replication-policy=automatic
}

has_version() {
  secret versions list "$1" --limit=1 --format='value(name)'
}

ensure_secret "$key_secret"
ensure_secret "$cert_secret"
key_version=$(has_version "$key_secret")
cert_version=$(has_version "$cert_secret")
if [[ -z "$key_version" ]]; then
  if [[ -n "$cert_version" ]]; then
    echo "The deletion fixture certificate exists without a private key" >&2
    exit 1
  fi
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$scratch/client.key"
  secret versions add "$key_secret" --data-file="$scratch/client.key"
else
  secret versions access latest --secret="$key_secret" --out-file="$scratch/client.key"
fi

if [[ -n "$cert_version" ]]; then
  secret versions access latest --secret="$cert_secret" --out-file="$scratch/client.pem"
  openssl pkey -in "$scratch/client.key" -pubout -out "$scratch/key.pub"
  openssl x509 -in "$scratch/client.pem" -pubkey -noout > "$scratch/cert.pub"
  if ! cmp -s "$scratch/key.pub" "$scratch/cert.pub"; then
    echo "The deletion fixture certificate and key do not match" >&2
    exit 1
  fi
fi

if [[ -z "$cert_version" ]] || ! openssl x509 -in "$scratch/client.pem" -checkend 1209600 -noout; then
  openssl req -x509 -new -sha256 -days 365 -key "$scratch/client.key" \
    -subj "/O=Halo CMM Testing/CN=$GCLOUD_PROJECT EDPA deletion fixture" \
    -addext 'basicConstraints=critical,CA:FALSE' \
    -addext 'keyUsage=critical,digitalSignature' \
    -addext 'extendedKeyUsage=clientAuth' \
    -out "$scratch/client.pem"
  secret versions add "$cert_secret" --data-file="$scratch/client.pem"
fi

# The deployment config reads the public certificate. The test runner uses the
# deployment's Terraform identity to read the separate private-key secret.
secret add-iam-policy-binding "$cert_secret" \
  --member="serviceAccount:$GKE_CONFIG_SERVICE_ACCOUNT" \
  --role=roles/secretmanager.secretAccessor --condition=None
