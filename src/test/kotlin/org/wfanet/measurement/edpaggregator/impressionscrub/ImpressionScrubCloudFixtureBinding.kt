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
import java.time.Duration
import java.util.Properties

/** The only deployment where this test is allowed to remove stored archives. */
internal object ImpressionScrubCloudFixtureBinding {
  const val BUCKET = "halo-cmm-dev-edpa-scrub-fixture"
  private const val PROVIDER_ID = "edpa-scrub-cloud-fixture"
  const val PROVIDER = "dataProviders/$PROVIDER_ID"
  const val MODEL_LINE =
    "modelProviders/scrub-fixture/modelSuites/scrub-fixture/modelLines/scrub-target"
  const val KEK =
    "gcp-kms://projects/halo-cmm-dev/locations/global/keyRings/edpa-impression-deletion-fixture/cryptoKeys/impressions"
  const val CATALOG = "system.edp-aggregator.dev.halo-cmm.org:8443"
  const val CONTROL_PLANE = "v1alpha.secure-computation.dev.halo-cmm.org:8443"
  const val CONFIG_BUCKET = "edpa-configs-storage-dev-bucket"
  const val CONFIG_OBJECT = "impression-scrub-fixture.properties"
  const val CONFIG_URI = "gs://$CONFIG_BUCKET/$CONFIG_OBJECT"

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
      "Cloud acceptance accepts only TLS credential file paths for the provisioned dev fixture"
    }
    require(credentials.all { !input.getProperty(it).isNullOrBlank() }) {
      "Cloud acceptance requires all six TLS credential file paths"
    }
    return Properties().apply {
      for (name in credentials) setProperty(name, input.getProperty(name))
      setProperty("metadata-target", CATALOG)
      setProperty("secure-computation-target", CONTROL_PLANE)
      setProperty("scrub-storage-config", CONFIG_URI)
    }
  }

  fun requireSoftDeleteDisabled(bucket: BucketInfo) {
    val policy = bucket.softDeletePolicy
    check(policy == null || policy.retentionDuration == Duration.ZERO) {
      "The synthetic fixture bucket must have soft delete disabled"
    }
  }

  fun verifyWorkerStorageBinding(config: Properties) {
    val required =
      mapOf(
        "providers" to PROVIDER_ID,
        "input-prefix" to "gs://$BUCKET/requests",
        "$PROVIDER_ID.raw-prefix" to "gs://$BUCKET/raw",
        "$PROVIDER_ID.private-stage" to "gs://$BUCKET/private-stage",
        "synthetic-fixture-kms-key" to KEK,
      )
    val optional =
      mapOf(
        "$PROVIDER_ID.rank-prefix" to "gs://$BUCKET/ranks",
        "$PROVIDER_ID.archive-prefix" to "gs://$BUCKET/archive",
      )
    for ((name, expected) in required + optional.filterKeys(config::containsKey)) {
      check(config.getProperty(name) == expected) {
        "Worker storage configuration has an unexpected $name for the synthetic fixture"
      }
    }
  }
}
