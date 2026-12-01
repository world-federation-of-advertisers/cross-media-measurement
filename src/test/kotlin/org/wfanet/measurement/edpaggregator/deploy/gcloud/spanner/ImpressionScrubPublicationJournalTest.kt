// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner

import com.google.cloud.Date
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Value
import com.google.common.truth.Truth.assertThat
import io.grpc.Status
import io.grpc.StatusRuntimeException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.grpc.testing.GrpcCleanupRule
import java.util.UUID
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Failure
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Labeled
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.ObjectVersion
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Publication
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.PublicationFailure
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Raw
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.edpaggregator.impressionscrub.GrpcImpressionScrubPublicationStore
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubRequest
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubScope
import org.wfanet.measurement.edpaggregator.impressionscrub.ScrubObjectVersion
import org.wfanet.measurement.edpaggregator.service.v1alpha.Services
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.gcloud.spanner.insertMutation
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataState
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
import org.wfanet.measurement.internal.edpaggregator.releaseRawImpressionUploadEvictionFenceRequest

class ImpressionScrubPublicationJournalTest {
  @get:Rule
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(emulator, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)

  @get:Rule val grpcCleanup = GrpcCleanupRule()

  private val database
    get() = spannerDatabase.databaseClient

  private val operation = UUID.randomUUID().toString()

  @Test
  fun `worker enters and releases the provider fence through the real service`() = runBlocking {
    val serverName = InProcessServerBuilder.generateName()
    grpcCleanup.register(
      InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(SpannerRawImpressionUploadService(database))
        .build()
        .start()
    )
    val channel =
      grpcCleanup.register(InProcessChannelBuilder.forName(serverName).directExecutor().build())
    val publicServerName = InProcessServerBuilder.generateName()
    grpcCleanup.register(
      InProcessServerBuilder.forName(publicServerName)
        .directExecutor()
        .addService(Services.build(channel).rawImpressionUpload)
        .build()
        .start()
    )
    val publicChannel =
      grpcCleanup.register(
        InProcessChannelBuilder.forName(publicServerName).directExecutor().build()
      )
    val store =
      GrpcImpressionScrubPublicationStore(
        ImpressionScrubPublicationServiceCoroutineStub(publicChannel),
        RawImpressionUploadServiceCoroutineStub(publicChannel),
      ) {
        object : GrpcImpressionScrubPublicationStore.Inventory {
          override val eventIdColumns = setOf("event_id")

          override fun admitsPublication(original: ScrubObjectVersion, staged: ScrubObjectVersion) =
            error("No publications expected")

          override suspend fun plannedFiles() = error("No files expected")

          override suspend fun retiredOnlyFiles() = error("No files expected")

          override suspend fun exactSizeBytes(published: ScrubObjectVersion) =
            error("No files expected")
        }
      }
    suspend fun readFence() =
      database.readOnlyTransaction().use { it.getVidLabelingEvictionFence(PROVIDER) }
    val request =
      ImpressionScrubRequest(
        ImpressionScrubScope.ReferenceBuckets("dataProviders/$PROVIDER", "reference_bucket"),
        ScrubObjectVersion("gs://test/ids.csv", 1L),
        InputFormat.PLAINTEXT,
      )
    store.withFencedScope(request) {
      assertThat(readFence()?.state)
        .isEqualTo(VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING)
    }
    assertThat(readFence()).isNull()
  }

  @Test
  fun `raw cutover advances exact registered versions and cannot release a pending fence`(): Unit =
    runBlocking {
      seedFence()
      database.write(
        listOf(
          insertMutation("RawImpressionUpload") {
            set("DataProviderResourceId").to(PROVIDER)
            set("RawImpressionUploadId").to(1L)
            set("RawImpressionUploadResourceId").to("upload")
            set("DoneBlobUri").to("gs://data/raw/done")
            set("RegistrationComplete").to(true)
            set("State")
              .to(Value.protoEnum(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE))
            set("CreateTime").to(Value.COMMIT_TIMESTAMP)
            set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
          },
          rawFile(id = 4L, uri = RAW_URI, generation = 7L),
          rawFile(id = 5L, uri = "gs://data/raw/unrelated.parquet", generation = 8L),
        )
      )
      val publication = Publication(ObjectVersion(RAW_URI, 7L), STAGED, Raw)
      val service = SpannerRawImpressionUploadService(database)
      val release = releaseRawImpressionUploadEvictionFenceRequest {
        dataProviderResourceId = PROVIDER
        evictionOperationId = operation
        requestId = UUID.randomUUID().toString()
        etag = ETAG
      }

      val token =
        ImpressionScrubPublicationJournal(database).prepare(PROVIDER, operation, publication)
      val resumed = ImpressionScrubPublicationJournal(database)
      assertThat(resumed.prepare(PROVIDER, operation, publication)).isEqualTo(token)
      assertThat(
          assertFailsWith<PublicationFailure> {
              resumed.prepare(
                PROVIDER,
                operation,
                publication.copy(staged = STAGED.copy(generation = 19L)),
              )
            }
            .reason
        )
        .isEqualTo(Failure.PUBLICATION_REPLAY_MISMATCH)
      assertThat(resumed.pending(PROVIDER, operation)).containsExactly(publication)
      assertThat(
          assertFailsWith<StatusRuntimeException> {
              service.releaseRawImpressionUploadEvictionFence(release)
            }
            .status
            .code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)

      resumed.commit(PROVIDER, operation, token, 14L, 67L)
      resumed.commit(PROVIDER, operation, token, 14L, 67L)
      assertThat(
          assertFailsWith<PublicationFailure> {
              resumed.commit(PROVIDER, operation, token, 14L, 68L)
            }
            .reason
        )
        .isEqualTo(Failure.PUBLICATION_REPLAY_MISMATCH)
      assertThat(
          assertFailsWith<PublicationFailure> {
              resumed.commit(PROVIDER, operation, "A".repeat(43), 14L, 67L)
            }
            .reason
        )
        .isEqualTo(Failure.PUBLICATION_NOT_PREPARED)
      assertThat(resumed.pending(PROVIDER, operation)).isEmpty()
      service.releaseRawImpressionUploadEvictionFence(release)

      database.readOnlyTransaction().use { txn ->
        val cols = listOf("BlobGeneration", "SizeBytes")
        val scrubbed =
          checkNotNull(txn.readRow("RawImpressionUploadFile", Key.of(PROVIDER, 1L, 4L), cols))
        assertThat(scrubbed.getLong("BlobGeneration")).isEqualTo(14L)
        assertThat(scrubbed.getLong("SizeBytes")).isEqualTo(67L)
        val other =
          checkNotNull(txn.readRow("RawImpressionUploadFile", Key.of(PROVIDER, 1L, 5L), cols))
        assertThat(other.getLong("BlobGeneration")).isEqualTo(8L)
        assertThat(other.getLong("SizeBytes")).isEqualTo(50L)
      }
    }

  @Test
  fun `labeled cutover preserves sidecars and rejects references in another model line`(): Unit =
    runBlocking {
      seedFence()
      val selected = ObjectVersion("gs://data/labeled/metadata", 5L)
      val other = ObjectVersion("gs://data/other-model/metadata", 6L)
      database.write(
        listOf(
          impressionMetadata(1L, selected, MODEL_LINE),
          impressionMetadata(2L, other, OTHER_MODEL_LINE),
        )
      )
      val original = ObjectVersion("gs://data/labeled/impressions", 11L)
      val journal = ImpressionScrubPublicationJournal(database)

      assertFailsWith<IllegalStateException> {
        journal.prepare(
          PROVIDER,
          operation,
          Publication(original, STAGED, Labeled(MODEL_LINE, listOf(selected, other))),
        )
      }
      assertFailsWith<IllegalStateException> {
        journal.prepare(
          PROVIDER,
          UUID.randomUUID().toString(),
          Publication(original, STAGED, Labeled(MODEL_LINE, listOf(selected))),
        )
      }

      val publication = Publication(original, STAGED, Labeled(MODEL_LINE, listOf(selected)))
      journal.prepare(PROVIDER, operation, publication)
      assertThat(journal.pending(PROVIDER, operation)).containsExactly(publication)
      journal.commit(PROVIDER, operation, publication.token, 14L, 67L)

      database.readOnlyTransaction().use { txn ->
        val cols = listOf("BlobUri", "MetadataBlobGeneration", "ImpressionsBlobGeneration")
        val scrubbed = checkNotNull(txn.readRow("ImpressionMetadata", Key.of(PROVIDER, 1L), cols))
        assertThat(scrubbed.getString("BlobUri")).isEqualTo(selected.uri)
        assertThat(scrubbed.getLong("MetadataBlobGeneration")).isEqualTo(selected.generation)
        assertThat(scrubbed.getLong("ImpressionsBlobGeneration")).isEqualTo(14L)
        val untouched = checkNotNull(txn.readRow("ImpressionMetadata", Key.of(PROVIDER, 2L), cols))
        assertThat(untouched.getLong("ImpressionsBlobGeneration")).isEqualTo(11L)
      }
    }

  private suspend fun seedFence() {
    database.write(
      listOf(
        insertMutation("VidLabelingEvictionFence") {
          set("DataProviderResourceId").to(PROVIDER)
          set("EvictionOperationId").to(operation)
          set("State")
            .to(
              Value.protoEnum(
                VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
              )
            )
          set("Etag").to(ETAG)
          set("CreateTime").to(Value.COMMIT_TIMESTAMP)
        }
      )
    )
  }

  private fun rawFile(id: Long, uri: String, generation: Long) =
    insertMutation("RawImpressionUploadFile") {
      set("DataProviderResourceId").to(PROVIDER)
      set("RawImpressionUploadId").to(1L)
      set("FileId").to(id)
      set("FileResourceId").to("file-$id")
      set("BlobUri").to(uri)
      set("BlobGeneration").to(generation)
      set("SizeBytes").to(50L)
      set("EventDate").to(Date.fromYearMonthDay(2026, 1, 1))
      set("CreateTime").to(Value.COMMIT_TIMESTAMP)
      set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    }

  private fun impressionMetadata(id: Long, sidecar: ObjectVersion, line: String) =
    insertMutation("ImpressionMetadata") {
      set("DataProviderResourceId").to(PROVIDER)
      set("ImpressionMetadataId").to(id)
      set("ImpressionMetadataResourceId").to("impressions-$id")
      set("BlobUri").to(sidecar.uri)
      set("BlobTypeUrl").to("test-type")
      set("EventGroupReferenceId").to("test-group")
      set("CmmsModelLine").to(line)
      set("IntervalStartTime").to(com.google.cloud.Timestamp.ofTimeSecondsAndNanos(1L, 0))
      set("IntervalEndTime").to(com.google.cloud.Timestamp.ofTimeSecondsAndNanos(2L, 0))
      set("State").to(Value.protoEnum(ImpressionMetadataState.IMPRESSION_METADATA_STATE_ACTIVE))
      set("MetadataBlobGeneration").to(sidecar.generation)
      set("ImpressionsBlobGeneration").to(11L)
      set("CreateTime").to(Value.COMMIT_TIMESTAMP)
      set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    }

  companion object {
    @get:ClassRule @JvmStatic val emulator = SpannerEmulatorRule()
    private const val PROVIDER = "synthetic-edp"
    private const val ETAG = "test-etag"
    private const val RAW_URI = "gs://data/raw/source.parquet"
    private const val MODEL_LINE = "modelProviders/testing/modelSuites/test/modelLines/scrub"
    private const val OTHER_MODEL_LINE = "modelProviders/testing/modelSuites/test/modelLines/other"
    private val STAGED = ObjectVersion("gs://stage/verified", 81L)
  }
}
