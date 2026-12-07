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

key_version=${1:?Cloud KMS key version resource name required}

# Use the KMS algorithm, since the RSA public key alone does not specify padding.
algorithm=$(gcloud kms keys versions describe "$key_version" --format='value(algorithm)')
case "$algorithm" in
  EC_SIGN_P256_SHA256) signature_algorithm=ECDSA_P256_SHA256 ;;
  RSA_SIGN_PSS_4096_SHA256) signature_algorithm=RSASSA_PSS_SHA256 ;;
  *)
    printf 'Unsupported Cloud KMS algorithm for Halo image signing: %s\n' "$algorithm" >&2
    exit 1
    ;;
esac

public_key=$(mktemp)
trap 'rm -f "$public_key"' EXIT
gcloud kms keys versions get-public-key "$key_version" --output-file="$public_key"
openssl pkey -pubin -in "$public_key" -noout

# Confidential Space expects the PEM public key as unpadded base64.
encoded_public_key=$(openssl base64 -in "$public_key" | tr -d '[:space:]' | tr -d '=')
printf 'signature_algorithm=%s\nencoded_public_key=%s\n' \
  "$signature_algorithm" "$encoded_public_key" >> "${GITHUB_OUTPUT:?GITHUB_OUTPUT is required}"
