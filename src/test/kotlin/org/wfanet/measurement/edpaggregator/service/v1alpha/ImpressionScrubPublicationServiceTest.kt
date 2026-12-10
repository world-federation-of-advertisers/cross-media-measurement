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
import com.google.rpc.ErrorInfo
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Test
import org.wfanet.measurement.common.grpc.asRuntimeException
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationKt.objectVersion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationKt.raw
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.finalizeImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.impressionScrubPublication
import org.wfanet.measurement.edpaggregator.v1alpha.lookupPendingImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.prepareImpressionScrubPublicationRequest
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineImplBase as InternalService
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub as InternalStub
import org.wfanet.measurement.internal.edpaggregator.LookupPendingImpressionScrubPublicationRequest as InternalLookupRequest
import org.wfanet.measurement.internal.edpaggregator.LookupPendingImpressionScrubPublicationResponse as InternalLookupResponse
import org.wfanet.measurement.internal.edpaggregator.PrepareImpressionScrubPublicationRequest as InternalPrepareRequest
import org.wfanet.measurement.internal.edpaggregator.PrepareImpressionScrubPublicationResponse as InternalPrepareResponse

class ImpressionScrubPublicationServiceTest {
  @Test
  fun `public validation returns the invalid field in ErrorInfo`() = runBlocking {
    withClient { client ->
      val invalidId =
        assertFailsWith<StatusException> {
          client.lookupPendingImpressionScrubPublication(lookupRequest(operationId = "not-a-uuid"))
        }
      val invalidToken =
        assertFailsWith<StatusException> {
          client.finalizeImpressionScrubPublication(
            finalizeImpressionScrubPublicationRequest {
              parent = PARENT
              evictionOperationId = OPERATION_ID
              etag = ETAG
              publicationToken = "not-a-token"
            }
          )
        }
      for ((error, field) in
        listOf(invalidId to "eviction_operation_id", invalidToken to "publication_token")) {
        assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        val detail = checkNotNull(error.errorInfo)
        assertThat(detail.domain).isEqualTo("edpaggregator.halo-cmm.org")
        assertThat(detail.reason).isEqualTo("INVALID_FIELD_VALUE")
        assertThat(detail.metadataMap).containsEntry("fieldName", field)
      }
    }
  }

  @Test
  fun `prepare rejects malformed storage locations before writing the journal`() = runBlocking {
    withClient { client ->
      for ((source, replacement, field) in
        listOf(
          Triple("gs:// /source.parquet", STAGED_URI, "publication.original.uri"),
          Triple(ORIGINAL_URI, "gs://bad bucket/replacement.parquet", "publication.staged.uri"),
          Triple(ORIGINAL_URI, "gs:///replacement.parquet", "publication.staged.uri"),
          Triple(ORIGINAL_URI, "gs://staging-impressions/", "publication.staged.uri"),
          Triple("https://raw-impressions/source.parquet", STAGED_URI, "publication.original.uri"),
        )) {
        val error =
          assertFailsWith<StatusException> {
            client.prepareImpressionScrubPublication(prepareRequest(source, replacement))
          }
        assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        val detail = checkNotNull(error.errorInfo)
        assertThat(detail.reason).isEqualTo("INVALID_FIELD_VALUE")
        assertThat(detail.metadataMap).containsEntry("fieldName", field)
      }
    }
  }

  @Test
  fun `prepare retries an unavailable journal with the same input and fence`() = runBlocking {
    val requests = CopyOnWriteArrayList<InternalPrepareRequest>()
    val journal =
      object : InternalService() {
        override suspend fun prepareImpressionScrubPublication(
          request: InternalPrepareRequest
        ): InternalPrepareResponse {
          requests += request
          if (requests.size == 1) throw unavailable()
          return InternalPrepareResponse.newBuilder().setPublicationToken("prepared").build()
        }
      }

    withClient(journal) { client ->
      val response = client.prepareImpressionScrubPublication(prepareRequest())
      assertThat(response.publicationToken).isEqualTo("prepared")
    }

    assertThat(requests).hasSize(2)
    assertThat(requests[1]).isEqualTo(requests[0])
    assertThat(requests[0].operation.etag).isEqualTo(ETAG)
  }

  @Test
  fun `lookup returns a sanitized internal error after repeated unavailability`() = runBlocking {
    val calls = AtomicInteger()
    val journal =
      object : InternalService() {
        override suspend fun lookupPendingImpressionScrubPublication(
          request: InternalLookupRequest
        ): InternalLookupResponse {
          calls.incrementAndGet()
          throw unavailable()
        }
      }

    withClient(journal) { client ->
      val error =
        assertFailsWith<StatusException> {
          client.lookupPendingImpressionScrubPublication(lookupRequest())
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INTERNAL)
      assertThat(error.status.description).isEqualTo("Unable to access impression publications")
      assertThat(error.errorInfo).isNull()
    }
    assertThat(calls.get()).isEqualTo(3)
  }

  @Test
  fun `lookup stops retrying when the fence is superseded`() = runBlocking {
    val calls = AtomicInteger()
    val journal =
      object : InternalService() {
        override suspend fun lookupPendingImpressionScrubPublication(
          request: InternalLookupRequest
        ): InternalLookupResponse {
          if (calls.incrementAndGet() == 1) throw unavailable()
          throw Status.ABORTED.asRuntimeException(
            ErrorInfo.newBuilder()
              .setDomain("edpaggregator.halo-cmm.org")
              .setReason("FENCE_ETAG_MISMATCH")
              .build()
          )
        }
      }

    withClient(journal) { client ->
      val error =
        assertFailsWith<StatusException> {
          client.lookupPendingImpressionScrubPublication(lookupRequest())
        }
      assertThat(error.status.code).isEqualTo(Status.Code.ABORTED)
      assertThat(error.errorInfo?.reason).isEqualTo("FENCE_ETAG_MISMATCH")
    }
    assertThat(calls.get()).isEqualTo(2)
  }

  @Test
  fun `retry window cancels a stalled journal call`() = runBlocking {
    val calls = AtomicInteger()
    val cancelled = CompletableDeferred<Unit>()
    val journal =
      object : InternalService() {
        override suspend fun lookupPendingImpressionScrubPublication(
          request: InternalLookupRequest
        ): InternalLookupResponse {
          if (calls.incrementAndGet() == 1) throw unavailable()
          try {
            awaitCancellation()
          } finally {
            cancelled.complete(Unit)
          }
        }
      }

    withClient(journal) { client ->
      val error =
        assertFailsWith<StatusException> {
          client.lookupPendingImpressionScrubPublication(lookupRequest())
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INTERNAL)
      withTimeout(10_000) { cancelled.await() }
    }
    assertThat(calls.get()).isEqualTo(2)
  }

  private suspend fun withClient(
    journal: InternalService? = null,
    block: suspend (ImpressionScrubPublicationServiceCoroutineStub) -> Unit,
  ) {
    val name = InProcessServerBuilder.generateName()
    val channel = InProcessChannelBuilder.forName(name).build()
    val service = ImpressionScrubPublicationService(InternalStub(channel), authorizeProvider = {})
    val builder = InProcessServerBuilder.forName(name).addService(service)
    if (journal != null) builder.addService(journal)
    val server = builder.build().start()
    try {
      block(
        ImpressionScrubPublicationServiceCoroutineStub(channel)
          .withDeadlineAfter(10, TimeUnit.SECONDS)
      )
    } finally {
      channel.shutdownNow()
      server.shutdownNow()
    }
  }

  companion object {
    private const val PARENT = "dataProviders/test"
    private const val OPERATION_ID = "2dad4cd7-007b-4e64-a59b-e3b2ecad109e"
    private const val ETAG = "fence-etag"
    private const val ORIGINAL_URI = "gs://raw-impressions/source.parquet"
    private const val STAGED_URI = "gs://staging-impressions/replacement.parquet"

    private fun lookupRequest(operationId: String = OPERATION_ID) =
      lookupPendingImpressionScrubPublicationRequest {
        parent = PARENT
        evictionOperationId = operationId
        etag = ETAG
      }

    private fun prepareRequest(source: String = ORIGINAL_URI, replacement: String = STAGED_URI) =
      prepareImpressionScrubPublicationRequest {
        parent = PARENT
        evictionOperationId = OPERATION_ID
        etag = ETAG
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

    private fun unavailable() =
      Status.UNAVAILABLE.withDescription("Private backend address and diagnostic")
        .asRuntimeException(
          ErrorInfo.newBuilder().setDomain("internal").setReason("JOURNAL_DOWN").build()
        )
  }
}
