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

package org.wfanet.measurement.integration.testing

import io.grpc.Status
import io.grpc.StatusException
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequestKt.filter
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markImpressionMetadataDeletedRequest

/** Retires old registrations that duplicate the current managed output of a synthetic fixture. */
class LegacyManagedFixtureCleanup(
  private val metadataStub: ImpressionMetadataServiceCoroutineStub
) {
  /** Directories identify the old and new locations for one fixture's model line and date. */
  suspend fun retireAliases(
    parent: String,
    modelLine: String,
    legacyDirectory: String,
    managedDirectory: String,
  ) {
    require(legacyDirectory.trimEnd('/') != managedDirectory.trimEnd('/'))
    val legacyAliases = listManagedMetadata(parent, modelLine, legacyDirectory)
    if (legacyAliases.isEmpty()) return

    val replacements = listManagedMetadata(parent, modelLine, managedDirectory)
    for ((filename, alias) in legacyAliases) {
      val replacement = replacements[filename] ?: continue
      if (alias.interval != replacement.interval) continue
      // The managed writer uses a stable, per-output filename. Leave pre-labeled test data and
      // legacy files without a matching active replacement alone.
      try {
        metadataStub
          .withDeadlineAfter(RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
          .markImpressionMetadataDeleted(
            markImpressionMetadataDeletedRequest {
              name = alias.name
              etag = alias.etag
            }
          )
        logger.info("Retired duplicate fixture metadata at ${alias.blobUri}.")
      } catch (e: StatusException) {
        if (e.status.code != Status.Code.NOT_FOUND) throw e
      }
    }
  }

  private suspend fun listManagedMetadata(
    parent: String,
    modelLine: String,
    directory: String,
  ): Map<String, ImpressionMetadata> {
    val prefix = "${directory.trimEnd('/')}/"
    val byFilename = mutableMapOf<String, ImpressionMetadata>()
    var pageToken = ""
    do {
      val response =
        metadataStub
          .withDeadlineAfter(RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
          .listImpressionMetadata(
            listImpressionMetadataRequest {
              this.parent = parent
              this.pageToken = pageToken
              filter = filter {
                this.modelLine = modelLine
                blobUriPrefix = prefix
                state = ImpressionMetadata.State.ACTIVE
              }
            }
          )
      for (entry in response.impressionMetadataList) {
        if (!entry.blobUri.startsWith(prefix)) continue
        val filename = entry.blobUri.removePrefix(prefix)
        if (
          entry.state == ImpressionMetadata.State.ACTIVE &&
            entry.modelLine == modelLine &&
            MANAGED_METADATA_FILENAME.matches(filename)
        ) {
          byFilename[filename] = entry
        }
      }
      pageToken = response.nextPageToken
    } while (pageToken.isNotEmpty())
    return byFilename
  }

  companion object {
    private val logger = Logger.getLogger(LegacyManagedFixtureCleanup::class.java.name)
    private const val RPC_TIMEOUT_SECONDS = 30L
    private val MANAGED_METADATA_FILENAME = Regex("[0-9a-f]{64}\\.metadata\\.binpb")
  }
}
