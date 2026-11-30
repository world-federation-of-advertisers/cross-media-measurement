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

import com.google.common.truth.Truth.assertThat
import io.grpc.Status
import io.grpc.StatusException
import kotlin.test.assertFailsWith
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import org.junit.Rule
import org.junit.Test
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.MarkImpressionMetadataDeletedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataResponse

class DuplicateFixtureRegistrationCleanupTest {
  private val deleted = mutableListOf<MarkImpressionMetadataDeletedRequest>()
  private var deleteError: Status? = null

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(
      object : ImpressionMetadataServiceCoroutineImplBase(Dispatchers.Unconfined) {
        override suspend fun listImpressionMetadata(
          request: ListImpressionMetadataRequest
        ): ListImpressionMetadataResponse {
          assertThat(request.parent).isEqualTo(PARENT)
          assertThat(request.filter.modelLine).isEqualTo(MODEL_LINE)
          assertThat(request.filter.state).isEqualTo(ImpressionMetadata.State.ACTIVE)
          return listImpressionMetadataResponse {
            when (request.filter.blobUriPrefix) {
              "$LEGACY/" -> {
                if (request.pageToken.isEmpty()) {
                  impressionMetadata += metadata("pre-labeled", "$LEGACY/metadata.binpb")
                  impressionMetadata +=
                    metadata("unmatched", "$LEGACY/${"b".repeat(64)}.metadata.binpb")
                  nextPageToken = "next"
                } else {
                  impressionMetadata += ALIAS
                }
              }
              "$MANAGED/" -> {
                impressionMetadata += metadata("active", "$MANAGED/$MATCHED_FILE")
              }
              else -> error("Requested an unrelated fixture directory")
            }
          }
        }

        override suspend fun markImpressionMetadataDeleted(
          request: MarkImpressionMetadataDeletedRequest
        ): ImpressionMetadata {
          deleteError?.let { throw it.asException() }
          deleted += request
          return ALIAS.copy { state = ImpressionMetadata.State.DELETED }
        }
      }
    )
  }

  @Test
  fun `retires only the observed legacy version with an active managed replacement`() = runTest {
    cleanup().retireAliases(PARENT, MODEL_LINE, LEGACY, MANAGED)

    val request = deleted.single()
    assertThat(request.name).isEqualTo(ALIAS.name)
    assertThat(request.etag).isEqualTo(ALIAS.etag)
  }

  @Test
  fun `an alias rewritten after listing is not deleted`() = runTest {
    deleteError = Status.ABORTED
    val error =
      assertFailsWith<StatusException> {
        cleanup().retireAliases(PARENT, MODEL_LINE, LEGACY, MANAGED)
      }
    assertThat(error.status.code).isEqualTo(Status.Code.ABORTED)
    assertThat(deleted).isEmpty()
  }

  private fun cleanup() =
    LegacyManagedFixtureCleanup(ImpressionMetadataServiceCoroutineStub(grpcTestServerRule.channel))

  companion object {
    private const val PARENT = "dataProviders/edp7"
    private const val MODEL_LINE = "modelProviders/provider/modelSuites/suite/modelLines/line"
    private const val LEGACY = "gs://fixtures/edp/edp7/model-line/line/2021-03-21"
    private const val MANAGED =
      "gs://fixtures/vid-labeled-impressions/edp/edp7/model-line/line/2021-03-21"
    private val MATCHED_FILE = "${"a".repeat(64)}.metadata.binpb"
    private val ALIAS = metadata("old", "$LEGACY/$MATCHED_FILE")

    private fun metadata(id: String, uri: String) = impressionMetadata {
      name = "$PARENT/impressionMetadata/$id"
      blobUri = uri
      modelLine = MODEL_LINE
      state = ImpressionMetadata.State.ACTIVE
      etag = "$id-version"
    }
  }
}
