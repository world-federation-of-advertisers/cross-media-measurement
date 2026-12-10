/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.edpaggregator.service.v1alpha

import com.google.common.truth.Truth.assertThat
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationKt.objectVersion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationKt.raw
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.finalizeImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.impressionScrubPublication
import org.wfanet.measurement.edpaggregator.v1alpha.lookupPendingImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.prepareImpressionScrubPublicationRequest
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub as InternalStub

class ImpressionScrubPublicationServiceTest {
  @Test
  fun `public validation returns the invalid field in ErrorInfo`() {
    val name = InProcessServerBuilder.generateName()
    val channel = InProcessChannelBuilder.forName(name).build()
    val service = ImpressionScrubPublicationService(InternalStub(channel), authorizeProvider = {})
    val server = InProcessServerBuilder.forName(name).addService(service).build().start()
    val client = ImpressionScrubPublicationServiceCoroutineStub(channel)
    try {
      val invalidId =
        assertFailsWith<StatusException> {
          runBlocking {
            client.lookupPendingImpressionScrubPublication(
              lookupPendingImpressionScrubPublicationRequest {
                parent = "dataProviders/test"
                evictionOperationId = "not-a-uuid"
                etag = "fence-etag"
              }
            )
          }
        }
      val invalidToken =
        assertFailsWith<StatusException> {
          runBlocking {
            client.finalizeImpressionScrubPublication(
              finalizeImpressionScrubPublicationRequest {
                parent = "dataProviders/test"
                evictionOperationId = "2dad4cd7-007b-4e64-a59b-e3b2ecad109e"
                etag = "fence-etag"
                publicationToken = "not-a-token"
              }
            )
          }
        }
      for ((error, field) in
        listOf(invalidId to "eviction_operation_id", invalidToken to "publication_token")) {
        assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        val detail = checkNotNull(error.errorInfo)
        assertThat(detail.domain).isEqualTo("edpaggregator.halo-cmm.org")
        assertThat(detail.reason).isEqualTo("INVALID_FIELD_VALUE")
        assertThat(detail.metadataMap).containsEntry("fieldName", field)
      }
    } finally {
      channel.shutdownNow()
      server.shutdownNow()
    }
  }

  @Test
  fun `prepare rejects malformed storage locations before writing the journal`() = runBlocking {
    val name = InProcessServerBuilder.generateName()
    val channel = InProcessChannelBuilder.forName(name).build()
    val service = ImpressionScrubPublicationService(InternalStub(channel), authorizeProvider = {})
    val server = InProcessServerBuilder.forName(name).addService(service).build().start()
    val client = ImpressionScrubPublicationServiceCoroutineStub(channel)
    try {
      val originalUri = "gs://raw-impressions/source.parquet"
      val stagedUri = "gs://staging-impressions/replacement.parquet"
      for ((source, replacement, field) in
        listOf(
          Triple("gs:// /source.parquet", stagedUri, "publication.original.uri"),
          Triple(originalUri, "gs://bad bucket/replacement.parquet", "publication.staged.uri"),
          Triple(originalUri, "gs:///replacement.parquet", "publication.staged.uri"),
          Triple(originalUri, "gs://staging-impressions/", "publication.staged.uri"),
          Triple("https://raw-impressions/source.parquet", stagedUri, "publication.original.uri"),
        )) {
        val error =
          assertFailsWith<StatusException> {
            client.prepareImpressionScrubPublication(
              prepareImpressionScrubPublicationRequest {
                parent = "dataProviders/test"
                evictionOperationId = "2dad4cd7-007b-4e64-a59b-e3b2ecad109e"
                etag = "fence-etag"
                publication = impressionScrubPublication {
                  original = objectVersion {
                    uri = source
                    generation = 1L
                  }
                  staged = objectVersion {
                    uri = replacement
                    generation = 2L
                  }
                  raw = raw {}
                }
              }
            )
          }
        assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        val detail = checkNotNull(error.errorInfo)
        assertThat(detail.reason).isEqualTo("INVALID_FIELD_VALUE")
        assertThat(detail.metadataMap).containsEntry("fieldName", field)
      }
    } finally {
      channel.shutdownNow()
      server.shutdownNow()
    }
  }
}
