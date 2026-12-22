/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.integration.testing

/** Checks that catalog-referenced fixture objects still match their pinned generations. */
object EntityKeyFixtureObjects {
  fun verify(blobKey: String, generation: Long, storedGenerations: Map<String, Long>) {
    val stored =
      checkNotNull(storedGenerations[blobKey]) { "Shared fixture object is missing: $blobKey" }
    // Legacy, directly seeded catalog rows do not pin a generation.
    check(generation == 0L || generation == stored) {
      "Shared fixture object changed: $blobKey, expected generation $generation, found $stored"
    }
  }

  fun verifyImpressionUri(recordedUri: String, expectedUri: String) {
    check(recordedUri == expectedUri) {
      "Shared fixture metadata references unexpected impressions: $recordedUri; expected $expectedUri"
    }
  }
}
