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

import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.KmsClient
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.crypto.tink.ConfidentialSpaceToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.KmsClientFactory
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import picocli.CommandLine

@RunWith(JUnit4::class)
class DirectAwsImageSignerFlagsTest {
  private val delegate = RecordingFactory()

  @Test
  fun `roles in the same workload can request different signer sets`() {
    val factory =
      configure(
        "--direct-aws-image-signer-ids",
        """{"$LATE_ROLE":["$OLD_KEY_ID","$TEST_KEY_ID"],"$EARLY_ROLE":["$NEW_KEY_ID"]}""",
      )

    factory.getKmsClient(credentials(LATE_ROLE))
    factory.getKmsClient(credentials(EARLY_ROLE))

    assertThat(delegate.requests)
      .containsExactly(
        credentials(LATE_ROLE)
          .copy(containerImageSignatureKeyIds = listOf(OLD_KEY_ID, TEST_KEY_ID)),
        credentials(EARLY_ROLE).copy(containerImageSignatureKeyIds = listOf(NEW_KEY_ID)),
      )
  }

  @Test
  fun `omitting the option preserves default signer discovery`() {
    val config = credentials(LATE_ROLE)

    configure().getKmsClient(config)

    assertThat(delegate.requests).containsExactly(config)
  }

  @Test
  fun `configured workload rejects an unmapped role before creating its KMS client`() {
    val factory = configure("--direct-aws-image-signer-ids", """{"$EARLY_ROLE":["$NEW_KEY_ID"]}""")

    assertFailsWith<IllegalArgumentException> { factory.getKmsClient(credentials(LATE_ROLE)) }
    assertThat(delegate.requests).isEmpty()
  }

  @Test
  fun `rejects an empty signer set instead of falling back to discovery`() {
    assertFailsWith<IllegalArgumentException> {
      configure("--direct-aws-image-signer-ids", """{"$EARLY_ROLE":[]}""")
    }
  }

  private fun configure(
    vararg args: String
  ): KmsClientFactory<ConfidentialSpaceToAwsWifCredentials> {
    val command = WorkerCommand()
    CommandLine(command).parseArgs(*args)
    return command.flags.configure(delegate)
  }

  private class WorkerCommand {
    @CommandLine.Mixin val flags = DirectAwsImageSignerFlags()
  }

  private class RecordingFactory : KmsClientFactory<ConfidentialSpaceToAwsWifCredentials> {
    val requests = mutableListOf<ConfidentialSpaceToAwsWifCredentials>()

    override fun getKmsClient(config: ConfidentialSpaceToAwsWifCredentials): KmsClient {
      requests += config
      return FakeKmsClient()
    }
  }

  companion object {
    private const val EARLY_ROLE = "arn:aws:iam::123456789012:role/early"
    private const val LATE_ROLE = "arn:aws:iam::123456789012:role/late"
    private val OLD_KEY_ID = "a".repeat(64)
    private val NEW_KEY_ID = "b".repeat(64)
    private val TEST_KEY_ID = "c".repeat(64)

    private fun credentials(roleArn: String) =
      ConfidentialSpaceToAwsWifCredentials(
        roleArn = roleArn,
        roleSessionName = "halo",
        region = "us-east-1",
        audience = "https://example.com",
      )
  }
}
