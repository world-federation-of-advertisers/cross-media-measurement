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

import com.google.common.truth.Truth.assertThat
import com.google.devtools.build.runfiles.Runfiles
import java.io.File
import java.nio.file.Path
import java.util.Properties
import kotlin.test.assertFailsWith
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.common.crypto.readCertificateCollection
import org.wfanet.measurement.common.getRuntimePath

class ImpressionScrubCloudFixtureBindingTest {
  @get:Rule val temp = TemporaryFolder()

  @Test
  fun `CLI trust bundle loads roots for both public APIs`() {
    val controlPlaneRoot = rootCertificate("secure_computation_root.pem")
    val metadataRoot = rootCertificate("edp_aggregator_root.pem")
    val bundle = temp.newFile()
    ImpressionScrubCloudFixtureBinding.writeCliTrustBundle(bundle, controlPlaneRoot, metadataRoot)

    assertThat(readCertificateCollection(bundle))
      .containsExactlyElementsIn(
        readCertificateCollection(controlPlaneRoot) + readCertificateCollection(metadataRoot)
      )
  }

  private fun rootCertificate(name: String): File =
    checkNotNull(
        Runfiles.preload()
          .withSourceRepository("")
          .getRuntimePath(Path.of("wfa_measurement_system/src/main/k8s/testing/secretfiles", name))
      )
      .toFile()

  @Test
  fun `credentials only can target the provisioned dev deployment`() {
    val settings = ImpressionScrubCloudFixtureBinding.DEV.seedSettings(credentials())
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
  fun `head fixture binds catalog control plane and storage to head`() {
    val binding = ImpressionScrubCloudFixtureBinding.forEnvironment("head")
    val settings = binding.seedSettings(credentials())
    assertThat(binding.bucket).isEqualTo("halo-cmm-head-edpa-scrub-fixture")
    assertThat(settings.getProperty("metadata-target"))
      .isEqualTo("system.edp-aggregator.head.halo-cmm.org:8443")
    assertThat(settings.getProperty("secure-computation-target"))
      .isEqualTo("v1alpha.secure-computation.head.halo-cmm.org:8443")
    assertThat(settings.getProperty("scrub-storage-config"))
      .isEqualTo("gs://edpa-configs-storage-head-bucket/impression-scrub-fixture.properties")
  }

  @Test
  fun `qa fixture binds catalog storage and database to qa`() {
    val binding = ImpressionScrubCloudFixtureBinding.forEnvironment("qa")
    val settings = binding.seedSettings(credentials())
    assertThat(binding.bucket).isEqualTo("halo-cmm-qa-edpa-scrub-fixture")
    assertThat(binding.spannerInstance).isEqualTo("halo-cmms")
    assertThat(settings.getProperty("metadata-target"))
      .isEqualTo("system.edp-aggregator.qa.halo-cmm.org:8443")
    assertThat(settings.getProperty("secure-computation-target"))
      .isEqualTo("v1alpha.secure-computation.qa.halo-cmm.org:8443")
    assertThat(settings.getProperty("scrub-storage-config"))
      .isEqualTo("gs://edpa-configs-storage-qa-bucket/impression-scrub-fixture.properties")
    assertFailsWith<IllegalArgumentException> {
      ImpressionScrubCloudFixtureBinding.forEnvironment("prod")
    }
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
        ImpressionScrubCloudFixtureBinding.DEV.seedSettings(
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
          "edpa-scrub-cloud-fixture.synthetic-fixture-kms-key",
          "gcp-kms://projects/halo-cmm-dev/locations/global/keyRings/edpa-impression-deletion-fixture/cryptoKeys/impressions",
        )
        setProperty(
          "edpa-scrub-cloud-fixture.rank-prefix",
          "gs://halo-cmm-dev-edpa-scrub-fixture/ranks",
        )
      }
    ImpressionScrubCloudFixtureBinding.DEV.verifyWorkerStorageBinding(provisioned)
    for (name in provisioned.stringPropertyNames()) {
      assertFailsWith<IllegalStateException>(name) {
        ImpressionScrubCloudFixtureBinding.DEV.verifyWorkerStorageBinding(
          Properties().apply {
            putAll(provisioned)
            setProperty(name, "wrong")
          }
        )
      }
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
