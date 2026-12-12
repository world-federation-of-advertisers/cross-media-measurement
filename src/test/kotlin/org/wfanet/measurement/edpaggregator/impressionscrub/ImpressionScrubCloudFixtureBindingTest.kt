// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import com.google.cloud.storage.BucketInfo
import com.google.common.truth.Truth.assertThat
import java.time.Duration
import java.util.Properties
import kotlin.test.assertFailsWith
import org.junit.Test

class ImpressionScrubCloudFixtureBindingTest {
  @Test
  fun `credentials only can target the provisioned dev deployment`() {
    val settings = ImpressionScrubCloudFixtureBinding.seedSettings(credentials())
    assertThat(settings.getProperty("deletion-submitter-cert-file")).isEqualTo("test.pem")
    assertThat(settings.getProperty("deletion-submitter-key-file")).isEqualTo("test.pem")
    assertThat(settings.getProperty("metadata-target"))
      .isEqualTo("system.edp-aggregator.dev.halo-cmm.org:8443")
    assertThat(settings.getProperty("secure-computation-target"))
      .isEqualTo("v1alpha.secure-computation.dev.halo-cmm.org:8443")
    assertThat(settings.getProperty("scrub-storage-config"))
      .isEqualTo("gs://edpa-configs-storage-dev-bucket/impression-scrub-fixture.properties")
  }

  @Test
  fun `preseeded data and destination overrides are rejected`() {
    val overrides =
      listOf(
        "data-provider",
        "raw-impressions-first",
        "seed-dev-fixture",
        "scrub-storage-config",
        "staging-prefix",
        "metadata-target",
        "secure-computation-target",
        "cert-host",
        "metadata-cert-host",
      )
    for (name in overrides) {
      assertFailsWith<IllegalArgumentException>(name) {
        ImpressionScrubCloudFixtureBinding.seedSettings(
          credentials().apply { setProperty(name, "override") }
        )
      }
    }
  }

  @Test
  fun `an altered worker configuration cannot widen the fixture scope`() {
    val provisioned =
      Properties().apply {
        setProperty("providers", "edpa-scrub-cloud-fixture")
        setProperty("input-prefix", "gs://halo-cmm-dev-edpa-scrub-fixture/requests")
        setProperty(
          "edpa-scrub-cloud-fixture.raw-prefix",
          "gs://halo-cmm-dev-edpa-scrub-fixture/raw",
        )
        setProperty(
          "edpa-scrub-cloud-fixture.private-stage",
          "gs://halo-cmm-dev-edpa-scrub-fixture/private-stage",
        )
        setProperty(
          "synthetic-fixture-kms-key",
          "gcp-kms://projects/halo-cmm-dev/locations/global/keyRings/edpa-impression-deletion-fixture/cryptoKeys/impressions",
        )
        setProperty(
          "edpa-scrub-cloud-fixture.rank-prefix",
          "gs://halo-cmm-dev-edpa-scrub-fixture/ranks",
        )
        setProperty(
          "edpa-scrub-cloud-fixture.archive-prefix",
          "gs://halo-cmm-dev-edpa-scrub-fixture/archive",
        )
      }
    ImpressionScrubCloudFixtureBinding.verifyWorkerStorageBinding(provisioned)
    for (name in provisioned.stringPropertyNames()) {
      assertFailsWith<IllegalStateException>(name) {
        ImpressionScrubCloudFixtureBinding.verifyWorkerStorageBinding(
          Properties().apply {
            putAll(provisioned)
            setProperty(name, "wrong")
          }
        )
      }
    }
  }

  @Test
  fun `a missing policy and a zero retention policy both mean soft delete is disabled`() {
    val bucket = BucketInfo.newBuilder("fixture").build()
    ImpressionScrubCloudFixtureBinding.requireSoftDeleteDisabled(bucket)
    ImpressionScrubCloudFixtureBinding.requireSoftDeleteDisabled(
      bucket
        .toBuilder()
        .setSoftDeletePolicy(
          BucketInfo.SoftDeletePolicy.newBuilder().setRetentionDuration(Duration.ZERO).build()
        )
        .build()
    )
  }

  @Test
  fun `an active soft delete policy is rejected`() {
    val bucket =
      BucketInfo.newBuilder("fixture")
        .setSoftDeletePolicy(
          BucketInfo.SoftDeletePolicy.newBuilder().setRetentionDuration(Duration.ofDays(7)).build()
        )
        .build()
    assertFailsWith<IllegalStateException> {
      ImpressionScrubCloudFixtureBinding.requireSoftDeleteDisabled(bucket)
    }
  }

  private fun credentials() =
    Properties().apply {
      for (name in
        listOf(
          "cert-file",
          "key-file",
          "cert-collection-file",
          "metadata-cert-collection-file",
          "deletion-submitter-cert-file",
          "deletion-submitter-key-file",
        )) {
        setProperty(name, "test.pem")
      }
    }
}
