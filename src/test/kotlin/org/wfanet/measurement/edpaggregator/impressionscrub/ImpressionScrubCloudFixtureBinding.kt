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

import java.io.File
import java.util.Properties

/** Restricts destructive cloud tests to the provisioned synthetic Halo fixtures. */
internal enum class ImpressionScrubCloudFixtureBinding(
  val environment: String,
  val spannerInstance: String,
) {
  DEV("dev", "dev-instance"),
  HEAD("head", "halo-cmms"),
  QA("qa", "halo-cmms");

  val project = "halo-cmm-$environment"
  val bucket = "$project-edpa-scrub-fixture"
  val kek =
    "gcp-kms://projects/$project/locations/global/keyRings/edpa-impression-deletion-fixture/cryptoKeys/impressions"
  val catalog = "system.edp-aggregator.$environment.halo-cmm.org:8443"
  val controlPlane = "v1alpha.secure-computation.$environment.halo-cmm.org:8443"
  val configBucket = "edpa-configs-storage-$environment-bucket"
  val configUri
    get() = "gs://$configBucket/$CONFIG_OBJECT"

  private val credentials =
    setOf(
      "cert-file",
      "key-file",
      "cert-collection-file",
      "metadata-cert-collection-file",
      "deletion-submitter-cert-file",
      "deletion-submitter-key-file",
    )

  fun seedSettings(input: Properties): Properties {
    require(input.stringPropertyNames() == credentials) {
      "Cloud acceptance accepts only TLS credential file paths for the provisioned synthetic fixture"
    }
    require(credentials.all { !input.getProperty(it).isNullOrBlank() }) {
      "Cloud acceptance requires all six TLS credential file paths"
    }
    return Properties().apply {
      for (name in credentials) setProperty(name, input.getProperty(name))
      setProperty("metadata-target", catalog)
      setProperty("secure-computation-target", controlPlane)
      setProperty("scrub-storage-config", configUri)
    }
  }

  fun verifyWorkerStorageBinding(config: Properties) {
    val required =
      mapOf(
        "providers" to PROVIDER_ID,
        "input-prefix" to "gs://$bucket/requests",
        "$PROVIDER_ID.raw-prefix" to "gs://$bucket/raw",
        "$PROVIDER_ID.private-stage" to "gs://$bucket/private-stage",
        "$PROVIDER_ID.synthetic-fixture-kms-key" to kek,
      )
    val optional = mapOf("$PROVIDER_ID.rank-prefix" to "gs://$bucket/ranks")
    for ((name, expected) in required + optional.filterKeys(config::containsKey)) {
      check(config.getProperty(name) == expected) {
        "Worker storage configuration has an unexpected $name for the synthetic fixture"
      }
    }
  }

  companion object {
    private const val PROVIDER_ID = "edpa-scrub-cloud-fixture"
    const val PROVIDER = "dataProviders/$PROVIDER_ID"
    const val CONFIG_OBJECT = "impression-scrub-fixture.properties"
    const val MODEL_LINE =
      "modelProviders/scrub-fixture/modelSuites/scrub-fixture/modelLines/scrub-target"

    fun writeCliTrustBundle(destination: File, controlPlaneRoots: File, metadataRoots: File) {
      // Conscrypt stops loading certificates at the first blank line.
      destination.writeText(
        sequenceOf(controlPlaneRoots, metadataRoots)
          .flatMap { it.readText().lineSequence() }
          .filter(String::isNotBlank)
          .joinToString(separator = "\n", postfix = "\n")
      )
    }

    fun forEnvironment(environment: String): ImpressionScrubCloudFixtureBinding =
      requireNotNull(entries.find { it.environment == environment }) {
        "Unknown synthetic deletion fixture environment: $environment"
      }
  }
}
