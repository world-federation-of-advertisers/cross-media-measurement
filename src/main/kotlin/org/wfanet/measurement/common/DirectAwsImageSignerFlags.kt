// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.common

import com.google.crypto.tink.KmsClient
import com.google.gson.JsonParser
import org.wfanet.measurement.common.crypto.tink.ConfidentialSpaceToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.KmsClientFactory
import picocli.CommandLine

/** Selects which verified image signer IDs to request for each direct AWS IAM role. */
class DirectAwsImageSignerFlags {
  @CommandLine.Option(
    names = [OPTION_NAME],
    description = ["JSON object mapping each direct AWS role ARN to its image signer key IDs."],
  )
  private var signerIdsJson: String? = null

  /**
   * Applies the operator's selection before the AWS client requests attestation.
   *
   * When omitted, the delegate uses its default signer discovery. When configured, every direct AWS
   * role must have an explicit list. AWS IAM still decides which IDs that role trusts.
   */
  fun configure(
    delegate: KmsClientFactory<ConfidentialSpaceToAwsWifCredentials>
  ): KmsClientFactory<ConfidentialSpaceToAwsWifCredentials> {
    val json = signerIdsJson ?: return delegate
    val configObject = JsonParser.parseString(json)
    require(configObject.isJsonObject) { "$OPTION_NAME must be a JSON object." }
    val signerIdsByRole =
      configObject.asJsonObject.entrySet().associate { (roleArn, idsJson) ->
        require(AWS_ROLE_ARN.matches(roleArn)) { "$OPTION_NAME keys must be AWS IAM role ARNs." }
        require(idsJson.isJsonArray) { "$OPTION_NAME values must be arrays of signer key IDs." }
        val ids =
          idsJson.asJsonArray.map { id ->
            require(id.isJsonPrimitive && id.asJsonPrimitive.isString) {
              "$OPTION_NAME signer key IDs must be strings."
            }
            id.asString.also {
              require(SIGNER_KEY_ID.matches(it)) {
                "$OPTION_NAME signer key IDs must be lowercase SHA-256 fingerprints."
              }
            }
          }
        require(ids.size in 1..MAX_SIGNER_KEY_IDS && ids.size == ids.toSet().size) {
          "$OPTION_NAME requires between 1 and $MAX_SIGNER_KEY_IDS distinct signer key IDs per role."
        }
        roleArn to ids
      }

    return object : KmsClientFactory<ConfidentialSpaceToAwsWifCredentials> {
      override fun getKmsClient(config: ConfidentialSpaceToAwsWifCredentials): KmsClient {
        val ids =
          requireNotNull(signerIdsByRole[config.roleArn]) {
            "$OPTION_NAME is missing an entry for ${config.roleArn}."
          }
        return delegate.getKmsClient(config.copy(containerImageSignatureKeyIds = ids))
      }
    }
  }

  companion object {
    private const val OPTION_NAME = "--direct-aws-image-signer-ids"
    // Four 64-character fingerprints plus the separators exceed the 256-character AWS tag limit.
    private const val MAX_SIGNER_KEY_IDS = 3
    private val AWS_ROLE_ARN = Regex("arn:[^:]+:iam::[0-9]{12}:role/[^\\s]+")
    private val SIGNER_KEY_ID = Regex("[0-9a-f]{64}")
  }
}
