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

import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.StagingState

/** Shares manifest and writer state across attempts in process. */
class MemoryImpressionDeletionManifestObjects : ImpressionDeletionManifests.Objects {
  private val content = mutableMapOf<String, ByteArray>()
  private val writers = mutableMapOf<String, StagingState>()

  val readKeys = mutableListOf<String>()
  var expectNoPayloadReads = false

  override suspend fun read(key: String): ByteArray? {
    check(!expectNoPayloadReads) { "Unexpected payload read for $key" }
    return synchronized(content) {
      readKeys += key
      content[key]
    }
  }

  override suspend fun exists(key: String): Boolean = synchronized(content) { key in content }

  override suspend fun create(key: String, value: ByteArray): ByteArray =
    synchronized(content) { content.getOrPut(key) { value } }

  override suspend fun updateStagingState(
    key: String,
    update: (StagingState) -> StagingState,
  ): StagingState =
    synchronized(writers) { update(writers[key] ?: StagingState()).also { writers[key] = it } }
}
