// Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator

import java.time.Duration
import java.time.Instant
import java.util.UUID

/** Storage identity for one phase-1 rank object. The metadata API owns the publication window. */
data class RankAttemptObjectKey(
  val uploadId: String,
  val modelLineId: String,
  val publicationStart: Instant?,
) {
  companion object {
    val PUBLICATION_WINDOW: Duration = Duration.ofHours(24)
    val CLOCK_MARGIN: Duration = Duration.ofMinutes(5)

    private const val ID = "[A-Za-z0-9._-]+"
    private const val UUID_PATTERN = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
    private val pattern =
      Regex(
        "/?(?:[^/]+/)*?upload/($ID)/modelLine/($ID)/(?:snapshot|dayOnly)/subpoolOffset/-?[0-9]+/" +
          "(?:attempt/|attempt-v2/([0-9]{1,12})-)($UUID_PATTERN)"
      )

    fun parse(key: String): RankAttemptObjectKey? {
      val match = pattern.matchEntire(key) ?: return null
      val time = match.groups[3]?.value?.toLongOrNull()?.let(Instant::ofEpochSecond)
      return RankAttemptObjectKey(match.groupValues[1], match.groupValues[2], time)
    }

    fun versionedAttemptSuffix(start: Instant, attemptId: UUID): String =
      "attempt-v2/${start.epochSecond}-$attemptId"

    /** Returns the object key for a stored GCS URI, or the stored key itself. */
    fun objectKey(uriOrKey: String): String =
      if (uriOrKey.startsWith("gs://")) uriOrKey.removePrefix("gs://").substringAfter('/', "")
      else uriOrKey
  }
}
