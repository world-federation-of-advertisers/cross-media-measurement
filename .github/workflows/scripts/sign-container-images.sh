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

primary_key=${GCP_KMS_KEY_RESOURCE_NAME:?Cloud KMS key version resource name required}
additional_key=${ADDITIONAL_GCP_KMS_KEY_RESOURCE_NAME:-}
if (( $# == 0 )); then
  printf 'At least one Bazel image signing target is required\n' >&2
  exit 1
fi

temp_dir=$(mktemp -d)
trap 'rm -rf "$temp_dir"' EXIT
signing_log="$temp_dir/signing.log"

# Retry only transient identity-token network failures.
token_transport_errors='(dial|read|write) (tcp|udp)|lookup [^:]+:'
token_transport_errors+='|timeout|context deadline exceeded|EOF'
token_transport_errors+='|connection (reset by peer|refused|aborted)|network is unreachable|no route to host'

sign_with_key() {
  local key_version=$1
  shift
  local algorithm signature_algorithm public_key encoded_public_key target attempt exit_code delay_seconds
  local -a signing_flags

  # Use the KMS algorithm, since the RSA public key alone does not specify padding.
  algorithm=$(gcloud kms keys versions describe "$key_version" --format='value(algorithm)')
  case "$algorithm" in
    EC_SIGN_P256_SHA256) signature_algorithm=ECDSA_P256_SHA256 ;;
    RSA_SIGN_PSS_4096_SHA256) signature_algorithm=RSASSA_PSS_SHA256 ;;
    *)
      printf 'Unsupported Cloud KMS algorithm for Halo image signing: %s\n' "$algorithm" >&2
      return 1
      ;;
  esac

  public_key=$(mktemp "$temp_dir/public.XXXXXX")
  gcloud kms keys versions get-public-key "$key_version" --output-file="$public_key"
  openssl pkey -pubin -in "$public_key" -noout

  # Confidential Space expects the PEM public key as unpadded base64.
  encoded_public_key=$(openssl base64 -in "$public_key" | tr -d '[:space:]' | tr -d '=')
  signing_flags=(
    "--tlog-upload=false"
    "--key=gcpkms://$key_version"
    "-a" "dev.cosignproject.cosign/sigalg=$signature_algorithm"
    "-a" "dev.cosignproject.cosign/pub=$encoded_public_key"
  )
  for target in "$@"; do
    for attempt in 1 2 3; do
      if bazelisk run "$target" -- "${signing_flags[@]}" 2>&1 | tee "$signing_log"; then
        break
      else
        exit_code=$?
      fi
      if (( attempt == 3 )) || ! grep -Eiq \
        "invalid response when retrieving subject token:.*(${token_transport_errors})" \
        "$signing_log"; then
        return "$exit_code"
      fi
      delay_seconds=$((15 * attempt))
      echo "::warning::Identity-token network failure signing $target; retrying in ${delay_seconds}s (attempt $((attempt + 1)) of 3)."
      sleep "$delay_seconds"
    done
  done
}

# Cosign appends to a signature list for each digest; wait before adding the next signature.
sign_with_key "$primary_key" "$@"
if [[ -n "$additional_key" && "$additional_key" != "$primary_key" ]]; then
  sign_with_key "$additional_key" "$@"
fi
