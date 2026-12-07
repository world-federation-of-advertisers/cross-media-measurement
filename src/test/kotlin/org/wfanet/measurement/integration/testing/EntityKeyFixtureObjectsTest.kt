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

import kotlin.test.assertFailsWith
import org.junit.Test

class EntityKeyFixtureObjectsTest {
  @Test
  fun unchangedPinnedAndLegacyObjectsPass() {
    EntityKeyFixtureObjects.verify("metadata.binpb", 12, mapOf("metadata.binpb" to 12L))
    EntityKeyFixtureObjects.verify("impressions", 0, mapOf("impressions" to 34L))
  }

  @Test
  fun replacingAnObjectAtTheSameNameFailsPreflight() {
    assertFailsWith<IllegalStateException> {
      EntityKeyFixtureObjects.verify("metadata.binpb", 12, mapOf("metadata.binpb" to 13L))
    }
    assertFailsWith<IllegalStateException> {
      EntityKeyFixtureObjects.verify("impressions", 34, mapOf("impressions" to 35L))
    }
  }

  @Test
  fun missingPinnedAndLegacyObjectsFailPreflight() {
    for (generation in listOf(0L, 12L)) {
      assertFailsWith<IllegalStateException> {
        EntityKeyFixtureObjects.verify("metadata.binpb", generation, emptyMap())
      }
    }
  }

  @Test
  fun legacyMetadataWithExpectedImpressionUriPasses() {
    EntityKeyFixtureObjects.verifyImpressionUri(
      "gs://fixture/campaign-day/impressions",
      "gs://fixture/campaign-day/impressions",
    )
  }

  @Test
  fun legacyMetadataCannotSelectDifferentImpressionsWhileExpectedObjectExists() {
    val expected = "gs://fixture/campaign-day/impressions"
    for (recorded in listOf("gs://fixture/missing", "gs://other/campaign-day/impressions")) {
      EntityKeyFixtureObjects.verify(
        "campaign-day/impressions",
        0,
        mapOf("campaign-day/impressions" to 34L),
      )
      assertFailsWith<IllegalStateException> {
        EntityKeyFixtureObjects.verifyImpressionUri(recorded, expected)
      }
    }
  }
}
