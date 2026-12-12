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

package org.wfanet.measurement.edpaggregator.vidlabeler

import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.protobuf.util.Timestamps
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.nio.file.Files
import java.security.GeneralSecurityException
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.Base64
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.max
import kotlin.test.assertFailsWith
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeout
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.schema.MessageTypeParser
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.PopulationSpecKt
import org.wfanet.measurement.api.v2alpha.event_templates.testing.Person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.testEvent
import org.wfanet.measurement.api.v2alpha.populationSpec
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.crypto.tink.withEnvelopeEncryption
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.impressionscrub.EncryptedRankMapScrubber
import org.wfanet.measurement.edpaggregator.impressionscrub.ParquetReferenceBucketScrubber
import org.wfanet.measurement.edpaggregator.rawimpressions.DigestedEvent
import org.wfanet.measurement.edpaggregator.rawimpressions.ParquetDigestedEvent
import org.wfanet.measurement.edpaggregator.rawimpressions.ParquetRawEvent
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.rawimpressions.RankUserIdColumn
import org.wfanet.measurement.edpaggregator.rawimpressions.RawImpressionFileMetadata
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigestExtractor
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpressionKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob.BlobType.DAY_ONLY
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.labelerInputFieldMapping
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexMap
import org.wfanet.measurement.edpaggregator.v1alpha.scalarColumn
import org.wfanet.measurement.edpaggregator.vidlabeler.utils.ActiveWindow
import org.wfanet.measurement.edpaggregator.vidlabeler.utils.Bytes12IntMap
import org.wfanet.measurement.loadtest.dataprovider.EntityKey
import org.wfanet.measurement.loadtest.dataprovider.EntityKeyedLabeledEventDateShard
import org.wfanet.measurement.loadtest.dataprovider.EntityKeysWithLabeledEvents
import org.wfanet.measurement.loadtest.dataprovider.LabeledEvent
import org.wfanet.measurement.loadtest.edpaggregator.testing.RawImpressionColumns
import org.wfanet.measurement.loadtest.edpaggregator.testing.RawImpressionsWriter
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetKmsClient
import org.wfanet.measurement.storage.ParquetStorageClient
import org.wfanet.measurement.storage.ParquetValue
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.testing.InMemoryStorageClient
import org.wfanet.virtualpeople.common.LabelerInput
import org.wfanet.virtualpeople.common.LabelerOutput
import org.wfanet.virtualpeople.common.ProfileInfo
import org.wfanet.virtualpeople.common.UserInfo
import org.wfanet.virtualpeople.common.VirtualPersonActivity

@RunWith(JUnit4::class)
class VidLabelingSinkTest {
  @get:Rule val tempFolder = TemporaryFolder()

  private val kekUri = FakeKmsClient.KEY_URI_PREFIX + "vid-labeling-key"
  private val kmsClient =
    FakeKmsClient().apply {
      val handle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      setAead(kekUri, handle.getPrimitive(Aead::class.java))
    }
  private val outputStorageParams =
    VidLabelerParams.StorageParams.newBuilder()
      .setGcsProjectId("test-project")
      .setImpressionsBlobPrefix("file:///labeled")
      .build()

  private val metricReader = InMemoryMetricReader.create()
  private val testMetrics =
    VidLabelerMetrics(
      SdkMeterProvider.builder().registerMetricReader(metricReader).build().get("test")
    )

  private fun sink(
    contexts: List<ModelLineContext>,
    converter: ImpressionConverter = FakeImpressionConverter(),
    fileMetadata: RawImpressionFileMetadata =
      RawImpressionFileMetadata(eventDate = LocalDate.parse("2026-06-30")),
    outputStorageParams: VidLabelerParams.StorageParams = this.outputStorageParams,
    encryptKmsClient: KmsClient = kmsClient,
    encryptionKeySemaphore: Semaphore =
      Semaphore(BaseVidLabelingSink.DEFAULT_ENCRYPTION_KEY_PARALLELISM),
    publicationObserver: (LabeledOutputPublication) -> Unit = {},
    nullableColumns: Set<String> = fileMetadata.nullableColumns,
    storageClientFactory: (String) -> ConditionalOperationStorageClient = { uri ->
      SelectedStorageClient(SelectedStorageClient.parseBlobUri(uri), tempFolder.root)
    },
  ) =
    MemoizedVidLabelingSink(
      inputBlobUri = "file:///raw/file-1.parquet",
      modelLineContexts = contexts,
      impressionConverter = converter,
      fileMetadata = fileMetadata.copy(nullableColumns = nullableColumns),
      encryptKmsClient = encryptKmsClient,
      encryptKekUri = kekUri,
      outputStorageParams = outputStorageParams,
      storageConfig = StorageConfig(rootDirectory = tempFolder.root),
      dataProvider = DATA_PROVIDER,
      metrics = testMetrics,
      encryptionKeySemaphore = encryptionKeySemaphore,
      publicationObserver = publicationObserver,
      storageClientFactory = storageClientFactory,
    )

  /** Sum of a long counter's points matching [attributes] exactly. */
  private fun counterValue(name: String, attributes: Attributes): Long {
    val metric = metricReader.collectAllMetrics().find { it.name == name } ?: return 0L
    return metric.longSumData.points.filter { it.attributes == attributes }.sumOf { it.value }
  }

  private fun labelAttrs(modelLine: String = MODEL_LINE): Attributes =
    Attributes.of(
      VidLabelerMetrics.DATA_PROVIDER_KEY,
      DATA_PROVIDER,
      VidLabelerMetrics.MODEL_LINE_KEY,
      modelLine,
    )

  private fun dropAttrs(reason: String, modelLine: String = MODEL_LINE): Attributes =
    Attributes.builder()
      .put(VidLabelerMetrics.DATA_PROVIDER_KEY, DATA_PROVIDER)
      .put(VidLabelerMetrics.MODEL_LINE_KEY, modelLine)
      .put(VidLabelerMetrics.DROP_REASON_KEY, reason)
      .build()

  private fun context(
    activeWindow: ActiveWindow,
    assigner: VidAssigner = FixedVidAssigner(VID),
    modelLine: String = MODEL_LINE,
    rankIndex: MemoizedRankIndex? = null,
  ) =
    ModelLineContext(
      modelLine = modelLine,
      activeWindow = activeWindow,
      assigner = assigner,
      config = VidLabelerParams.ModelLineConfig.getDefaultInstance(),
      rankIndex = rankIndex,
    )

  @Test
  fun `competing sink commits retain one sidecar and its decryptable data`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val publications = java.util.concurrent.CopyOnWriteArrayList<LabeledOutputPublication>()
      val contexts = listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L)))
      val first =
        sink(
          contexts,
          fileMetadata = RawImpressionFileMetadata(LocalDate.of(1970, 1, 1)),
          publicationObserver = { publications += it },
        )
      val second =
        sink(
          contexts,
          fileMetadata = RawImpressionFileMetadata(LocalDate.of(1970, 1, 1)),
          publicationObserver = { publications += it },
        )
      val input = listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1))
      first.processBatch(input)
      second.processBatch(input)
      listOf(first, second)
        .map { candidate -> async(Dispatchers.IO) { candidate.commit() } }
        .awaitAll()
      val details = readSoleBlobDetails()
      assertThat(readImpressions(details)).hasSize(1)
      assertThat(readImpressions(details).single().vid).isEqualTo(VID)
      val files = tempFolder.root.walkTopDown().filter { it.isFile }.toList()
      assertThat(files.filter { it.name.endsWith(".metadata.binpb") }).hasSize(1)
      assertThat(files.filter { ".attempt-" in it.name && !it.name.endsWith(".metadata.binpb") })
        .hasSize(2)
      assertThat(
          publications.count {
            it.type == LabeledOutputPublication.Type.METADATA_SIDECAR &&
              it.outcome == "already_completed"
          }
        )
        .isEqualTo(1)
      first.close()
      second.close()
    }

  @Test
  fun `sidecar collision adopts existing winning data without reading its payload`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val contexts = listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L)))
      val input = listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1))
      val metadata = RawImpressionFileMetadata(LocalDate.of(1970, 1, 1))
      val first = sink(contexts, fileMetadata = metadata)
      first.processBatch(input)
      first.commit()
      first.close()
      val original = readSoleBlobDetails()
      var winningGets = 0
      var winningReads = 0
      val factory: (String) -> ConditionalOperationStorageClient = { uri ->
        val delegate =
          SelectedStorageClient(SelectedStorageClient.parseBlobUri(uri), tempFolder.root)
        if (uri != original.blobUri) delegate
        else
          object : ConditionalOperationStorageClient by delegate {
            override suspend fun getBlob(blobKey: String): StorageClient.Blob? {
              winningGets++
              val blob = delegate.getBlob(blobKey)
              return if (blob == null) null
              else
                object : StorageClient.Blob by blob {
                  override fun read(): Flow<ByteString> = flow {
                    winningReads++
                    error("The winning labeled payload must not be read during collision recovery")
                  }
                }
            }
          }
      }
      val retry = sink(contexts, fileMetadata = metadata, storageClientFactory = factory)
      try {
        retry.processBatch(input)
        retry.commit()
      } finally {
        retry.close()
      }
      assertThat(winningGets).isEqualTo(1)
      assertThat(winningReads).isEqualTo(0)
      assertThat(readSoleBlobDetails()).isEqualTo(original)
      assertThat(readImpressions(original)).hasSize(1)
    }

  @Test
  fun `retry adopts a completed sidecar while missing winning data remains a failure`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val contexts = listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L)))
      val input = listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1))
      val first = sink(contexts, fileMetadata = RawImpressionFileMetadata(LocalDate.of(1970, 1, 1)))
      first.processBatch(input)
      first.commit()
      first.close()
      val original = readSoleBlobDetails()
      val retry = sink(contexts, fileMetadata = RawImpressionFileMetadata(LocalDate.of(1970, 1, 1)))
      retry.processBatch(input)
      retry.commit()
      retry.close()
      assertThat(readSoleBlobDetails()).isEqualTo(original)
      assertThat(readImpressions(original)).hasSize(1)
      val dataLocation = SelectedStorageClient.parseBlobUri(original.blobUri)
      checkNotNull(SelectedStorageClient(dataLocation, tempFolder.root).getBlob(dataLocation.key))
        .delete()
      val incomplete =
        sink(contexts, fileMetadata = RawImpressionFileMetadata(LocalDate.of(1970, 1, 1)))
      incomplete.processBatch(input)
      assertFailsWith<IllegalStateException> { incomplete.commit() }
      incomplete.close()
      assertThat(readSoleBlobDetails()).isEqualTo(original)
    }

  @Test
  fun `retry rejects malformed winning metadata and accepts legacy selectors`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val contexts = listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L)))
      val publications = mutableListOf<LabeledOutputPublication>()
      fun candidate() =
        sink(
          contexts,
          fileMetadata = RawImpressionFileMetadata(LocalDate.of(1970, 1, 1)),
          publicationObserver = { publications += it },
        )
      val input = listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1))
      val first = candidate()
      first.processBatch(input)
      first.commit()
      first.close()
      val original = readSoleBlobDetails()
      val metadataFile =
        tempFolder.root.walkTopDown().single { it.isFile && it.name.endsWith(".metadata.binpb") }
      val invalid =
        listOf(
          original.toBuilder().clearInterval().build(),
          original.toBuilder().setInterval(original.interval.toBuilder().clearStartTime()).build(),
          original.toBuilder().setInterval(original.interval.toBuilder().clearEndTime()).build(),
          original
            .toBuilder()
            .setInterval(
              original.interval
                .toBuilder()
                .setStartTime(Timestamps.fromSeconds(86400L))
                .setEndTime(Timestamps.fromSeconds(86401L))
            )
            .build(),
          original
            .toBuilder()
            .setInterval(original.interval.toBuilder().setEndTime(original.interval.startTime))
            .build(),
          original.toBuilder().clearEntityKeys().clearEventGroupReferenceId().build(),
          original.toBuilder().setModelLine(MODEL_LINE + "-other").build(),
          original.toBuilder().setBlobUri("file:///labeled/foreign").build(),
          original.toBuilder().clearEncryptedDek().build(),
          original
            .toBuilder()
            .setEntityKeys(0, original.entityKeysList[0].toBuilder().clearEntityType())
            .build(),
          original
            .toBuilder()
            .setEntityKeys(0, original.entityKeysList[0].toBuilder().setEntityType(" "))
            .build(),
          original
            .toBuilder()
            .setEntityKeys(0, original.entityKeysList[0].toBuilder().clearEntityIds())
            .build(),
          original
            .toBuilder()
            .setEntityKeys(
              0,
              original.entityKeysList[0].toBuilder().clearEntityIds().addEntityIds(""),
            )
            .build(),
          original.toBuilder().addEntityKeys(original.entityKeysList[0]).build(),
          original
            .toBuilder()
            .setEntityKeys(
              0,
              original.entityKeysList[0]
                .toBuilder()
                .addEntityIds(original.entityKeysList[0].entityIdsList[0]),
            )
            .build(),
        )
      for (metadata in invalid) {
        metadataFile.writeBytes(metadata.toByteArray())
        publications.clear()
        val retry = candidate()
        retry.processBatch(input)
        assertFailsWith<IllegalArgumentException> { retry.commit() }
        retry.close()
        assertThat(publications.none { it.outcome == "already_completed" }).isTrue()
        assertThat(BlobDetails.parseFrom(metadataFile.readBytes())).isEqualTo(metadata)
        assertThat(readImpressions(original)).hasSize(1)
      }
      val legacy =
        original
          .toBuilder()
          .clearEntityKeys()
          .setEventGroupReferenceId("legacy-event-group")
          .build()
      metadataFile.writeBytes(legacy.toByteArray())
      val retry = candidate()
      retry.processBatch(input)
      retry.commit()
      retry.close()
      assertThat(readSoleBlobDetails()).isEqualTo(legacy)
    }

  @Test
  fun `retry completes multiple groups after one sidecar publication fails`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val secondModel = MODEL_LINE.substringBeforeLast('/') + "/other-model"
      val contexts =
        listOf(
          context(ActiveWindow(1_000L, 2_000L)),
          context(ActiveWindow(1_000L, 2_000L), modelLine = secondModel),
        )
      val date = LocalDate.of(1970, 1, 1)
      val blockedUri =
        LabeledImpressionsBlobKeys.forInputUri(
          "file:///labeled",
          "file:///raw/file-1.parquet",
          secondModel,
          date,
        ) + ".metadata.binpb"
      val location = SelectedStorageClient.parseBlobUri(blockedUri)
      val block = tempFolder.root.resolve(location.bucket).resolve(location.key)
      block.mkdirs()
      fun candidate() = sink(contexts, fileMetadata = RawImpressionFileMetadata(date))
      val input = listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1))
      val first = candidate()
      first.processBatch(input)
      assertFailsWith<Exception> { first.commit() }
      first.close()
      val winner = readSoleBlobDetails()
      val retainedBytes =
        tempFolder.root
          .walkTopDown()
          .single { it.isFile && it.name.endsWith(".metadata.binpb") }
          .readBytes()
      block.delete()
      val retry = candidate()
      retry.processBatch(input)
      retry.commit()
      retry.close()
      val metadataFiles =
        tempFolder.root
          .walkTopDown()
          .filter { it.isFile && it.name.endsWith(".metadata.binpb") }
          .toList()
      assertThat(metadataFiles).hasSize(2)
      assertThat(metadataFiles.map { BlobDetails.parseFrom(it.readBytes()).modelLine })
        .containsExactly(MODEL_LINE, secondModel)
      assertThat(
          metadataFiles
            .single { BlobDetails.parseFrom(it.readBytes()).modelLine == MODEL_LINE }
            .readBytes()
        )
        .isEqualTo(retainedBytes)
      for (file in metadataFiles) assertThat(
          readImpressions(BlobDetails.parseFrom(file.readBytes()))
        )
        .hasSize(1)
      assertThat(readImpressions(winner)).hasSize(1)
    }

  @Test
  fun `writer failure releases producers before the bounded channel fills`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").writeText("not a directory")
      val broken = sink(listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))))
      val failure =
        assertFailsWith<Exception> {
          withTimeout(5_000) {
            broken.processBatch((1..500).map { rawEvent(eventTimeMicros = 1_500L, idByte = it) })
            broken.commit()
          }
        }
      assertThat(failure)
        .isNotInstanceOf(kotlinx.coroutines.TimeoutCancellationException::class.java)
      broken.close()
    }

  @Test
  fun `commit preserves every hierarchy key from encrypted Parquet`() =
    runBlocking<Unit> {
      val keysByImpression =
        listOf(
          listOf(
            EntityKey("person", "p-1"),
            EntityKey("campaign", "campaign-1"),
            EntityKey("adset-id", "adset-1"),
            EntityKey("ad-id", "ad-1"),
            EntityKey("account-id", "account-1"),
            EntityKey("creative-id", "creative-1"),
          ),
          listOf(
            EntityKey("person", "p-2"),
            EntityKey("campaign", "campaign-1"),
            EntityKey("adset-id", "adset-2"),
            EntityKey("ad-id", "ad-2"),
            EntityKey("account-id", "account-1"),
            EntityKey("creative-id", "creative-2"),
          ),
        )

      val blobDetails =
        labelRawImpressions(keysByImpression, requiredEntityTypes = setOf("campaign"))
      val impressions = readImpressions(blobDetails)

      assertThat(impressions).hasSize(2)
      assertThat(impressions.map { it.entityKeysCount }).containsExactly(6, 6)
      assertThat(impressions.map { it.vid }.toSet()).containsExactly(VID)
      assertThat(
          impressions.map { impression ->
            impression.entityKeysList.map { EntityKey(it.entityType, it.entityId) }.toSet()
          }
        )
        .containsExactlyElementsIn(keysByImpression.map { it.toSet() })
      assertThat(impressions.map { it.eventGroupReferenceId }.toSet()).containsExactly("")
      assertThat(blobDetails.modelLine).isEqualTo(MODEL_LINE)
      assertThat(blobDetails.eventGroupReferenceId).isEmpty()
      assertThat(blobDetails.entityKeysList.associate { it.entityType to it.entityIdsList.toSet() })
        .containsExactly(
          "person",
          setOf("p-1", "p-2"),
          "campaign",
          setOf("campaign-1"),
          "adset-id",
          setOf("adset-1", "adset-2"),
          "ad-id",
          setOf("ad-1", "ad-2"),
          "account-id",
          setOf("account-1"),
          "creative-id",
          setOf("creative-1", "creative-2"),
        )
      assertThat(blobDetails.entityKeysList).hasSize(6)
    }

  @Test
  fun `commit reads person-only Parquet with optional hierarchy mappings`() =
    runBlocking<Unit> {
      val blobDetails =
        labelRawImpressions(
          listOf(listOf(EntityKey("person", "p-1"))),
          requiredEntityTypes = setOf("person"),
        )
      val impressions = readImpressions(blobDetails)

      assertThat(impressions).hasSize(1)
      assertThat(impressions.single().entityKeysList)
        .containsExactly(
          LabeledImpressionKt.entityKey {
            entityType = "person"
            entityId = "p-1"
          }
        )
      assertThat(blobDetails.entityKeysList).hasSize(1)
      assertThat(blobDetails.entityKeysList.single().entityType).isEqualTo("person")
      assertThat(blobDetails.entityKeysList.single().entityIdsList).containsExactly("p-1")
    }

  @Test
  fun `commit writes in-window labeled impressions and skips out-of-window`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val publications = mutableListOf<LabeledOutputPublication>()
      val sink =
        sink(
          listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))),
          publicationObserver = { publications += it },
        )

      sink.processBatch(
        listOf(
          rawEvent(eventTimeMicros = 1_000L, idByte = 1), // in [1000, 2000)
          rawEvent(eventTimeMicros = 1_999L, idByte = 2), // in
          rawEvent(eventTimeMicros = 2_000L, idByte = 3), // out (end exclusive)
          rawEvent(eventTimeMicros = 500L, idByte = 4), // out (before start)
        )
      )
      sink.commit()
      sink.close()

      val blobDetails = readSoleBlobDetails()
      assertThat(blobDetails.modelLine).isEqualTo(MODEL_LINE)
      assertThat(blobDetails.interval.startTime).isEqualTo(Timestamps.fromMicros(1_000L))
      assertThat(blobDetails.interval.endTime).isEqualTo(Timestamps.fromMicros(2_000L))
      // The pipeline no longer carries event_group_reference_id; the per-blob entity-key union
      // identifies the blob for DataAvailabilitySync instead.

      val impressions = readImpressions(blobDetails)
      assertThat(impressions).hasSize(2)
      assertThat(impressions.map { it.vid }.toSet()).containsExactly(VID)
      for (impression in impressions) {
        assertThat(Timestamps.compare(impression.eventTime, blobDetails.interval.startTime))
          .isAtLeast(0)
        assertThat(Timestamps.compare(impression.eventTime, blobDetails.interval.endTime))
          .isLessThan(0)
      }

      // Each impression carries its source row's entity keys verbatim (idBytes 1 and 2 survive).
      assertThat(impressions.map { it.entityKeysList.toSet() })
        .containsExactly(
          setOf(
            LabeledImpressionKt.entityKey {
              entityType = "household"
              entityId = "hh-1"
            },
            LabeledImpressionKt.entityKey {
              entityType = "person"
              entityId = "p-shared"
            },
          ),
          setOf(
            LabeledImpressionKt.entityKey {
              entityType = "household"
              entityId = "hh-2"
            },
            LabeledImpressionKt.entityKey {
              entityType = "person"
              entityId = "p-shared"
            },
          ),
        )

      // BlobDetails.entity_keys is the deduplicated union grouped by entity_type: one group per
      // type, household ids unioned, and the shared person id collapsed to a single entry.
      assertThat(blobDetails.entityKeysList.map { it.entityType })
        .containsExactly("household", "person")
      val unionByType = blobDetails.entityKeysList.associate { it.entityType to it.entityIdsList }
      assertThat(unionByType.getValue("household")).containsExactly("hh-1", "hh-2")
      assertThat(unionByType.getValue("person")).containsExactly("p-shared")
      assertThat(publications.map { it.type })
        .containsExactly(
          LabeledOutputPublication.Type.LABELED_OUTPUT,
          LabeledOutputPublication.Type.METADATA_SIDECAR,
        )
        .inOrder()
      assertThat(publications.map { it.outcome }).containsExactly("written", "written")
      assertThat(publications[0].uri).isEqualTo(blobDetails.blobUri)
      assertThat(publications[1].uri)
        .isEqualTo("${blobDetails.blobUri.substringBeforeLast(".attempt-")}.metadata.binpb")
    }

  @Test
  fun `commit writes a nonempty exclusive interval for one impression`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val sink = sink(listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))))

      sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1)))
      sink.commit()
      sink.close()

      val interval = readSoleBlobDetails().interval
      assertThat(interval.startTime).isEqualTo(Timestamps.fromMicros(1_500L))
      assertThat(interval.endTime).isEqualTo(Timestamps.fromMicros(1_501L))
    }

  @Test
  fun `commit compares timestamps without overflowing nanoseconds`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val earlierMicros = Long.MAX_VALUE / 1_000L
      val laterMicros = earlierMicros + 1L
      val sink =
        sink(
          listOf(
            context(ActiveWindow(startMicros = earlierMicros - 1L, endMicros = laterMicros + 1L))
          )
        )

      sink.processBatch(
        listOf(
          rawEvent(eventTimeMicros = earlierMicros, idByte = 1),
          rawEvent(eventTimeMicros = laterMicros, idByte = 2),
        )
      )
      sink.commit()
      sink.close()

      val interval = readSoleBlobDetails().interval
      assertThat(interval.startTime).isEqualTo(Timestamps.fromMicros(earlierMicros))
      assertThat(interval.endTime).isEqualTo(Timestamps.fromMicros(laterMicros + 1L))
    }

  @Test
  fun `commit writes no output when every impression is filtered out`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val sink = sink(listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))))

      sink.processBatch(listOf(rawEvent(eventTimeMicros = 2_000L, idByte = 1)))
      sink.commit()
      sink.close()

      assertThat(tempFolder.root.walkTopDown().filter { it.isFile }.toList()).isEmpty()
    }

  @Test
  fun `commit fails without metadata when the exclusive interval end is unrepresentable`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val maxTimestampMicros = Timestamps.toMicros(Timestamps.MAX_VALUE)
      val sink =
        sink(
          listOf(
            context(
              ActiveWindow(
                startMicros = maxTimestampMicros - 1L,
                endMicros = maxTimestampMicros + 1L,
              )
            )
          )
        )
      sink.processBatch(listOf(rawEvent(eventTimeMicros = maxTimestampMicros, idByte = 1)))

      val exception = assertFailsWith<IllegalStateException> { sink.commit() }
      sink.close()

      assertThat(exception).hasMessageThat().contains("exclusive interval end")
      assertThat(
          tempFolder.root
            .walkTopDown()
            .filter { it.isFile && it.name.endsWith(".metadata.binpb") }
            .toList()
        )
        .isEmpty()
    }

  @Test
  fun `emitted event carries the assigned VID's population attributes, not the projected ones`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      // The converter projects a MALE / 18-34 / A_B_C1 event from the raw row -- the shape an EDP
      // uploads. The model assigns VID 42, which the PopulationSpec places in the
      // FEMALE / 35-54 / C2_D_E subpopulation. The written event must describe the VID.
      val sink =
        sink(
          contexts = listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))),
          converter =
            ImpressionConverter { event, _ ->
              ConvertedImpression(
                labelerInput =
                  LabelerInput.newBuilder()
                    .setTimestampUsec(event.row.getValue(EVENT_TIME_COLUMN).int64Value)
                    .build(),
                buildEvent = {
                  testEvent {
                    person = person {
                      gender = Person.Gender.MALE
                      ageGroup = Person.AgeGroup.YEARS_18_TO_34
                      socialGradeGroup = Person.SocialGradeGroup.A_B_C1
                    }
                  }
                },
                entityKeys =
                  listOf(
                    LabeledImpressionKt.entityKey {
                      entityType = "person"
                      entityId = "p-1"
                    }
                  ),
                populationAttributeWriter = POPULATION_ATTRIBUTE_WRITER,
              )
            },
        )

      sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_000L, idByte = 1)))
      sink.commit()
      sink.close()

      val impressions = readImpressions(readSoleBlobDetails())
      assertThat(impressions).hasSize(1)
      assertThat(impressions.single().vid).isEqualTo(VID)

      val event = impressions.single().event.unpack(TestEvent::class.java)
      assertThat(event.person.gender).isEqualTo(Person.Gender.FEMALE)
      assertThat(event.person.ageGroup).isEqualTo(Person.AgeGroup.YEARS_35_TO_54)
      // Every population attribute is taken from the subpopulation, including ones an EDP might
      // not map at all.
      assertThat(event.person.socialGradeGroup).isEqualTo(Person.SocialGradeGroup.C2_D_E)
    }

  @Test
  fun `commit normalizes trailing slash in output prefix`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val sink =
        sink(
          listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))),
          outputStorageParams =
            outputStorageParams.toBuilder().setImpressionsBlobPrefix("file:///labeled/").build(),
        )

      sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1)))
      sink.commit()
      sink.close()

      assertThat(readSoleBlobDetails().blobUri).startsWith("file:///labeled/model-line/")
    }

  @Test
  fun `memoized path attaches rank assignments on a hit and leaves the input untouched on a miss`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      // Rank index holds a rank only for the hit event's fingerprint (idByte 1 -> high=1, low=1).
      val subpoolMap = Bytes12IntMap().apply { put(1L, 1, 7) }
      val rankIndex = MemoizedRankIndex.fromMaps(mapOf(POOL_OFFSET to subpoolMap))
      val assigner = CapturingVidAssigner(VID)
      val sink =
        sink(
          listOf(
            context(
              ActiveWindow(startMicros = 0L, endMicros = 10_000L),
              assigner = assigner,
              rankIndex = rankIndex,
            )
          )
        )

      sink.processBatch(
        listOf(
          rawEvent(eventTimeMicros = 1_000L, idByte = 1), // hit
          rawEvent(eventTimeMicros = 1_000L, idByte = 2), // miss
        )
      )
      sink.commit()
      sink.close()

      // Labeling runs on concurrent workers, so assert on the set rather than on order.
      assertThat(assigner.inputs).hasSize(2)
      val withRanks = assigner.inputs.filter { it.rankAssignmentsList.isNotEmpty() }
      assertThat(withRanks).hasSize(1)
      assertThat(withRanks.single().rankAssignmentsList.map { it.poolOffset to it.localRank })
        .containsExactly(POOL_OFFSET to 7L)
      // The miss leaves its LabelerInput untouched (no rank assignments attached).
      assertThat(assigner.inputs.count { it.rankAssignmentsList.isEmpty() }).isEqualTo(1)
    }

  @Test
  fun `memoized path skips the rank lookup for an impression without a user id`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      // A zero digest is ranked, so a lookup with a placeholder key would attach this rank.
      val subpoolMap = Bytes12IntMap().apply { put(0L, 0, 7) }
      val rankIndex = MemoizedRankIndex.fromMaps(mapOf(POOL_OFFSET to subpoolMap))
      val assigner = CapturingVidAssigner { FixedVidAssigner(VID).assign(it) }
      val sink =
        sink(
          listOf(
            context(
              ActiveWindow(startMicros = 0L, endMicros = 10_000L),
              assigner = assigner,
              rankIndex = rankIndex,
            )
          )
        )

      sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_000L, idByte = 0).copy(digest = null)))
      sink.commit()
      sink.close()

      assertThat(assigner.inputs.single().rankAssignmentsList).isEmpty()
    }

  @Test
  fun `missing and empty reference IDs are independently randomized and bypass existing ranks`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val ranks = Bytes12IntMap().apply { for (i in 1..4) put(i.toLong(), i, i + 10) }
      val coViewing = MultiVidAssigner(VID, VID + 1)
      val singleViewer = FixedVidAssigner(VID)
      val assigner = CapturingVidAssigner { input ->
        when (input.eventId.id) {
          "event-1" -> coViewing.assign(input)
          "event-4" -> LabelerOutput.getDefaultInstance()
          else -> singleViewer.assign(input)
        }
      }
      val userInfoFields =
        listOf(
          "email_user_info",
          "phone_user_info",
          "logged_in_id_user_info",
          "logged_out_id_user_info",
        ) + (1..10).map { "proprietary_id_space_${it}_user_info" }
      fun userInfo(input: LabelerInput, field: String): UserInfo =
        input.profileInfo.getField(ProfileInfo.getDescriptor().findFieldByName(field)) as UserInfo

      val config =
        VidLabelerParamsKt.modelLineConfig {
          eventTemplateVersion = 1
          requiredEntityKeyFieldMapping["campaign"] = "campaign"
          optionalEntityKeyFieldMapping["person"] = "reference"
          labelerInputFieldMapping += labelerInputFieldMapping {
            fieldPath = "event_id.id"
            scalar = scalarColumn { column = "event_id" }
          }
          labelerInputFieldMapping += labelerInputFieldMapping {
            fieldPath = "timestamp_usec"
            scalar = scalarColumn { column = EVENT_TIME_COLUMN }
          }
          for (field in userInfoFields) {
            labelerInputFieldMapping += labelerInputFieldMapping {
              fieldPath = "profile_info.$field.user_id"
              scalar = scalarColumn { column = "reference" }
            }
          }
        }
      val sink =
        sink(
          listOf(
            context(
                ActiveWindow(startMicros = 0L, endMicros = 10_000L),
                assigner = assigner,
                rankIndex = MemoizedRankIndex.fromMaps(mapOf(POOL_OFFSET to ranks)),
              )
              .copy(config = config)
          ),
          converter =
            ParquetImpressionConverter(TestEvent.getDescriptor(), POPULATION_ATTRIBUTE_WRITER),
          nullableColumns = setOf("reference"),
        )
      val rows =
        listOf(
            ParquetValue.getDefaultInstance(),
            stringValue(""),
            stringValue("0"),
            stringValue(""),
          )
          .mapIndexed { index, reference ->
            val i = index + 1
            DigestedEvent(
              row =
                mapOf(
                  EVENT_TIME_COLUMN to ParquetValue.newBuilder().setInt64Value(1_000L * i).build(),
                  "event_id" to stringValue("event-$i"),
                  "campaign" to stringValue("campaign-1"),
                  "reference" to reference,
                ),
              digest = UserIdDigest(high = i.toLong(), low = i),
            )
          }
      try {
        sink.processBatch(rows)
        assertThat(
            counterValue(
              "edpa.vid_labeler.impressions_labeled_with_random_reference_id",
              labelAttrs(),
            )
          )
          .isEqualTo(0)
        sink.commit()
      } finally {
        sink.close()
      }

      val inputs = assigner.inputs.associateBy { it.eventId.id }
      assertThat(inputs.keys).containsExactly("event-1", "event-2", "event-3", "event-4")
      val missing = listOf("event-1", "event-2", "event-4").map(inputs::getValue)
      val randomIds = missing.flatMap { input -> userInfoFields.map { userInfo(input, it).userId } }
      assertThat(randomIds.toSet()).hasSize(missing.size * userInfoFields.size)
      for (id in randomIds) {
        assertThat(Base64.getUrlDecoder().decode(id)).hasLength(16)
      }
      assertThat(missing.flatMap { it.rankAssignmentsList }).isEmpty()
      val real = inputs.getValue("event-3")
      assertThat(userInfoFields.map { userInfo(real, it).userId }.toSet()).containsExactly("0")
      assertThat(real.rankAssignmentsList.map { it.localRank }).containsExactly(13L)

      val impressions = readImpressions(readSoleBlobDetails()).sortedBy { it.eventTime.nanos }
      assertThat(impressions).hasSize(4)
      assertThat(
          impressions.take(3).map { impression -> impression.entityKeysList.map { it.entityType } }
        )
        .containsExactly(listOf("campaign"), listOf("campaign"), listOf("campaign"))
      assertThat(impressions.last().entityKeysList.map { it.entityType to it.entityId })
        .containsExactly("campaign" to "campaign-1", "person" to "0")

      assertThat(
          counterValue(
            "edpa.vid_labeler.impressions_labeled_with_random_reference_id",
            labelAttrs(),
          )
        )
        .isEqualTo(2)
      assertThat(counterValue("edpa.vid_labeler.impressions_labeled", labelAttrs())).isEqualTo(4)
      assertThat(
          counterValue(
            "edpa.vid_labeler.impressions_dropped",
            dropAttrs(VidLabelerMetrics.DROP_REASON_NO_ASSIGNMENT),
          )
        )
        .isEqualTo(1)
    }

  @Test
  fun `fallback fills all mapped identity slots only when no usable identity remains`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val assigner = CapturingVidAssigner { FixedVidAssigner(VID).assign(it) }
      val config =
        VidLabelerParamsKt.modelLineConfig {
          eventTemplateVersion = 1
          requiredEntityKeyFieldMapping["campaign"] = "campaign"
          val sources =
            mapOf(
              "event_id.id" to "event_id",
              "timestamp_usec" to EVENT_TIME_COLUMN,
              "profile_info.email_user_info.user_id" to "email",
              "profile_info.phone_user_info.user_id_fingerprint" to "phone_fp",
            )
          for ((path, name) in sources) {
            labelerInputFieldMapping += labelerInputFieldMapping {
              fieldPath = path
              scalar = scalarColumn { column = name }
            }
          }
        }
      val ranks = Bytes12IntMap().apply { for (i in 1..4) put(i.toLong(), i, i) }
      val sink =
        sink(
          listOf(
            context(
                ActiveWindow(startMicros = 0L, endMicros = 10_000L),
                assigner = assigner,
                rankIndex = MemoizedRankIndex.fromMaps(mapOf(POOL_OFFSET to ranks)),
              )
              .copy(config = config)
          ),
          converter =
            ParquetImpressionConverter(TestEvent.getDescriptor(), POPULATION_ATTRIBUTE_WRITER),
          nullableColumns = setOf("email", "phone_fp"),
        )

      try {
        val rows =
          listOf(
              ParquetValue.getDefaultInstance(),
              uint64Value(0L),
              uint64Value(-1L),
              ParquetValue.getDefaultInstance(),
            )
            .mapIndexed { index, fingerprint ->
              val i = index + 1
              DigestedEvent(
                row =
                  mapOf(
                    "event_id" to stringValue("event-$i"),
                    EVENT_TIME_COLUMN to
                      ParquetValue.newBuilder().setInt64Value(1_000L * i).build(),
                    "campaign" to stringValue("campaign-1"),
                    "email" to
                      if (i == 1) stringValue("real-email") else ParquetValue.getDefaultInstance(),
                    "phone_fp" to fingerprint,
                  ),
                digest = UserIdDigest(i.toLong(), i),
              )
            }
        sink.processBatch(rows)
        sink.commit()
      } finally {
        sink.close()
      }

      val inputs = assigner.inputs.associateBy { it.eventId.id }
      val email = inputs.getValue("event-1")
      assertThat(email.profileInfo.emailUserInfo.userId).isEqualTo("real-email")
      assertThat(email.profileInfo.phoneUserInfo.hasUserIdFingerprint()).isFalse()
      assertThat(email.rankAssignmentsList.map { it.localRank }).containsExactly(1L)
      val zero = inputs.getValue("event-2")
      assertThat(zero.profileInfo.phoneUserInfo.hasUserIdFingerprint()).isTrue()
      assertThat(zero.profileInfo.phoneUserInfo.userIdFingerprint).isEqualTo(0L)
      assertThat(zero.rankAssignmentsList.map { it.localRank }).containsExactly(2L)
      val present = inputs.getValue("event-3")
      assertThat(present.profileInfo.phoneUserInfo.userIdFingerprint).isEqualTo(-1L)
      assertThat(present.rankAssignmentsList.map { it.localRank }).containsExactly(3L)
      assertThat(zero.profileInfo.emailUserInfo.userId).isEmpty()
      assertThat(present.profileInfo.emailUserInfo.userId).isEmpty()
      val missing = inputs.getValue("event-4")
      assertThat(Base64.getUrlDecoder().decode(missing.profileInfo.emailUserInfo.userId))
        .hasLength(16)
      assertThat(missing.profileInfo.phoneUserInfo.hasUserIdFingerprint()).isTrue()
      assertThat(missing.rankAssignmentsList).isEmpty()
      assertThat(inputs.values.any { it.profileInfo.hasLoggedInIdUserInfo() }).isFalse()
    }

  @Test
  fun `fallback never fills an identity from a required Parquet column`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val assigner = CapturingVidAssigner { FixedVidAssigner(VID).assign(it) }
      val config =
        VidLabelerParamsKt.modelLineConfig {
          eventTemplateVersion = 1
          requiredEntityKeyFieldMapping["campaign"] = "campaign"
          val sources =
            mapOf(
              "event_id.id" to "event_id",
              "timestamp_usec" to EVENT_TIME_COLUMN,
              "profile_info.email_user_info.user_id" to "required_email",
              "profile_info.logged_in_id_user_info.user_id" to "nullable_id",
              "profile_info.phone_user_info.user_id_fingerprint" to "nullable_phone",
            )
          for ((path, name) in sources) {
            labelerInputFieldMapping += labelerInputFieldMapping {
              fieldPath = path
              scalar = scalarColumn { column = name }
            }
          }
        }
      val context =
        context(ActiveWindow(startMicros = 0L, endMicros = 10_000L), assigner = assigner)
          .copy(config = config)
      val conf = Configuration()
      val file = tempFolder.root.resolve("identity-nullability.parquet")
      val schema =
        MessageTypeParser.parseMessageType(
          """
          message impression {
            required binary event_id (STRING);
            required int64 $EVENT_TIME_COLUMN;
            required binary campaign (STRING);
            required binary required_email (STRING);
            optional int32 nullable_id;
            optional int64 nullable_phone (UINT_64);
          }
          """
            .trimIndent()
        )
      val groups = SimpleGroupFactory(schema)
      fun impression(event: String, micros: Long) =
        groups
          .newGroup()
          .append("event_id", event)
          .append(EVENT_TIME_COLUMN, micros)
          .append("campaign", "campaign-1")
          .append("required_email", "")
      ExampleParquetWriter.builder(Path(file.toURI()))
        .withConf(conf)
        .withType(schema)
        .withExtraMetaData(mapOf(RawImpressionFileMetadata.EVENT_DATE_KEY to "2026-06-30"))
        .build()
        .use {
          it.write(impression("all-blank", 1_000L))
          it.write(impression("zero-is-present", 2_000L).append("nullable_phone", 0L))
          it.write(impression("integer-is-present", 3_000L).append("nullable_id", 123))
        }
      val reader = ParquetStorageClient(conf, Path(tempFolder.root.toURI()))
      val blob = checkNotNull(reader.getBlob(file.name))
      val footer = reader.readFooter(file.name)
      val rows = blob.readRows().toList().map { DigestedEvent(row = it, digest = null) }
      val sink =
        sink(
          listOf(context),
          converter =
            ParquetImpressionConverter(TestEvent.getDescriptor(), POPULATION_ATTRIBUTE_WRITER),
          fileMetadata =
            RawImpressionFileMetadata.fromFooterMetadata(
              footer.keyValueMetadata,
              footer.nullableColumns,
            ),
        )
      try {
        sink.processBatch(rows)
        sink.commit()
      } finally {
        sink.close()
      }

      val inputs = assigner.inputs.associateBy { it.eventId.id }
      val blank = inputs.getValue("all-blank").profileInfo
      assertThat(blank.emailUserInfo.userId).isEmpty()
      assertThat(Base64.getUrlDecoder().decode(blank.loggedInIdUserInfo.userId)).hasLength(16)
      assertThat(blank.phoneUserInfo.hasUserIdFingerprint()).isTrue()
      assertThat(blank.phoneUserInfo.userIdFingerprint).isNotEqualTo(0L)
      val populated = inputs.getValue("zero-is-present").profileInfo
      assertThat(populated.emailUserInfo.userId).isEmpty()
      assertThat(populated.loggedInIdUserInfo.userId).isEmpty()
      assertThat(populated.phoneUserInfo.hasUserIdFingerprint()).isTrue()
      assertThat(populated.phoneUserInfo.userIdFingerprint).isEqualTo(0L)
      val integerId = inputs.getValue("integer-is-present").profileInfo
      assertThat(integerId.loggedInIdUserInfo.userId).isEqualTo("123")
      assertThat(integerId.phoneUserInfo.hasUserIdFingerprint()).isFalse()
      assertThat(integerId.emailUserInfo.userId).isEmpty()
      assertThat(readImpressions(readSoleBlobDetails())).hasSize(3)
      assertThat(
          counterValue(
            "edpa.vid_labeler.impressions_labeled_with_random_reference_id",
            labelAttrs(),
          )
        )
        .isEqualTo(1L)
    }

  @Test
  fun `compiled memoized model labels and counts a Parquet row with a cleared reference bucket`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val assigner = memoizedReferenceAssigner()
      val config =
        VidLabelerParamsKt.modelLineConfig {
          eventTemplateVersion = 1
          requiredEntityKeyFieldMapping["campaign"] = "campaign"
          optionalEntityKeyFieldMapping["person"] = "reference"
          val identityPath = "profile_info.proprietary_id_space_1_user_info"
          val demoPath = "$identityPath.demo.demo_bucket"
          val sources =
            mapOf(
              "event_id.id" to "event_id",
              "timestamp_usec" to EVENT_TIME_COLUMN,
              "$identityPath.user_id" to "reference",
              "$demoPath.gender" to "gender",
              "$demoPath.age.min_age" to "min_age",
              "$demoPath.age.max_age" to "max_age",
            )
          for ((path, name) in sources) {
            labelerInputFieldMapping += labelerInputFieldMapping {
              fieldPath = path
              scalar = scalarColumn { column = name }
            }
          }
        }
      val digest = UserIdDigest(10L, 10)
      val rankIndex =
        MemoizedRankIndex.fromMaps(
          (10_000L until 10_600L step 100L).associateWith {
            Bytes12IntMap().apply { put(digest.high, digest.low, 1) }
          }
        )
      val population = memoizedReferencePopulation()
      val sink =
        sink(
          listOf(
            context(
                ActiveWindow(startMicros = 0L, endMicros = 10_000L),
                assigner = assigner,
                rankIndex = rankIndex,
              )
              .copy(config = config)
          ),
          converter = ParquetImpressionConverter(TestEvent.getDescriptor(), population),
          nullableColumns = setOf("reference"),
        )

      // A cleared Parquet field arrives as KIND_NOT_SET, with the event and population data
      // intact.
      val clearedRow =
        DigestedEvent(
          row =
            mapOf(
              "event_id" to stringValue("retained-event"),
              EVENT_TIME_COLUMN to ParquetValue.newBuilder().setInt64Value(1_000L).build(),
              "campaign" to stringValue("campaign-1"),
              "reference" to ParquetValue.getDefaultInstance(),
              "gender" to stringValue("GENDER_MALE"),
              "min_age" to ParquetValue.newBuilder().setInt32Value(16).build(),
              "max_age" to ParquetValue.newBuilder().setInt32Value(34).build(),
            ),
          digest = digest,
        )
      try {
        sink.processBatch(listOf(clearedRow))
        sink.commit()
      } finally {
        sink.close()
      }

      val impression = readImpressions(readSoleBlobDetails()).single()
      assertThat(impression.vid).isIn(10_000L..10_599L)
      // Each of the six demographic pools reserves its final ten VIDs for the unranked path.
      assertThat(impression.vid % 100L).isAtLeast(90L)
      assertThat(impression.entityKeysList.map { it.entityType to it.entityId })
        .containsExactly("campaign" to "campaign-1")
      assertThat(counterValue("edpa.vid_labeler.impressions_labeled", labelAttrs())).isEqualTo(1)
      assertThat(
          counterValue(
            "edpa.vid_labeler.impressions_labeled_with_random_reference_id",
            labelAttrs(),
          )
        )
        .isEqualTo(1)
    }

  @Test
  fun `deletion removes the rank and serving counts the impression using the surviving ID`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val assigner = memoizedReferenceAssigner()
      val config =
        VidLabelerParamsKt.modelLineConfig {
          eventTemplateVersion = 1
          requiredEntityKeyFieldMapping["campaign"] = "campaign"
          val identityPath = "profile_info.proprietary_id_space_1_user_info"
          val demoPath = "$identityPath.demo.demo_bucket"
          val sources =
            mapOf(
              "event_id.id" to "event_id",
              "timestamp_usec" to EVENT_TIME_COLUMN,
              "$identityPath.user_id" to "rank_user",
              "profile_info.phone_user_info.user_id_fingerprint" to "reference",
              "$demoPath.gender" to "gender",
              "$demoPath.age.min_age" to "min_age",
              "$demoPath.age.max_age" to "max_age",
            )
          for ((path, name) in sources) {
            labelerInputFieldMapping += labelerInputFieldMapping {
              fieldPath = path
              scalar = scalarColumn { column = name }
            }
          }
        }
      val source = Path(tempFolder.root.resolve("before.parquet").toURI())
      val cleared = Path(tempFolder.root.resolve("after.parquet").toURI())
      val conf =
        Configuration().apply {
          set("parquet.encryption.uniform.key", kekUri)
          setBoolean("parquet.encryption.plaintext.footer", true)
        }
      ParquetKmsClient.register(conf, ParquetEncryptionConfig(kmsProvider = { kmsClient }))
      val schema =
        MessageTypeParser.parseMessageType(
          "message impressions { required binary event_id (STRING); required int64 " +
            EVENT_TIME_COLUMN +
            "; required binary campaign (STRING); required binary rank_user " +
            "(STRING); optional int64 reference (UINT_64); required binary gender " +
            "(STRING); required int32 min_age; required int32 max_age; }"
        )
      ExampleParquetWriter.builder(source).withType(schema).withConf(conf).build().use {
        it.write(
          SimpleGroupFactory(schema)
            .newGroup()
            .append("event_id", "impression-1")
            .append(EVENT_TIME_COLUMN, 1_000L)
            .append("campaign", "campaign-1")
            .append("rank_user", "rank-user-1")
            .append("reference", 42L)
            .append("gender", "GENDER_MALE")
            .append("min_age", 16)
            .append("max_age", 34)
        )
      }
      val key = RankUserIdColumn.require(config.labelerInputFieldMappingList)
      val rankDigest = UserIdDigestExtractor().extract(ByteString.copyFromUtf8("rank-user-1"))
      val unaffectedDigest = UserIdDigestExtractor().extract(ByteString.copyFromUtf8("rank-user-2"))
      fun bytes(digest: UserIdDigest) =
        ByteString.copyFrom(
          java.nio.ByteBuffer.allocate(12).putLong(digest.high).putInt(digest.low).array()
        )
      val store = InMemoryStorageClient()
      val rankStore = RankIndexStore(store, kmsClient)
      val dek = rankStore.generateDek(kekUri)
      val rankMap = rankIndexMap {
        poolOffset = 10_000L
        rankedSize = 90
        fingerprints = bytes(rankDigest).concat(bytes(unaffectedDigest))
        ranks += listOf(1, 2)
      }
      val originalChecksum = rankStore.writeBlob("ranks-original", dek, flowOf(rankMap))
      val scrubber = ParquetReferenceBucketScrubber(conf, conf)
      val fingerprints = mutableSetOf<UserIdDigest>()
      scrubber.collectRankFingerprints(source, "reference", setOf("42"), setOf(key)) { _, digest ->
        fingerprints += digest
      }
      assertThat(fingerprints).containsExactly(rankDigest)
      assertThat(scrubber.stage(source, cleared, "reference", setOf("42"))).isTrue()
      val cleanedChecksum =
        checkNotNull(
          EncryptedRankMapScrubber(kmsClient)
            .stage(
              store,
              "ranks-original",
              originalChecksum,
              store,
              "ranks-cleared",
              dek,
              fingerprints,
              outputKey = "ranks-cleared",
            )
        )
      val rankIndex =
        MemoizedRankIndex.buildFrom(
          rankStore,
          DATA_PROVIDER,
          "modelProviders/mp/modelSuites/ms/modelLines/ml",
          listOf(
            rankIndexBlob {
              blobType = DAY_ONLY
              poolOffset = 10_000L
              encryptedDek = dek
              blobUri = "ranks-cleared"
              blobChecksum = cleanedChecksum
            }
          ),
        )
      assertThat(rankIndex.lookup(rankDigest)).isEmpty()
      assertThat(rankIndex.lookup(unaffectedDigest).single().localRank).isEqualTo(2L)
      val population = memoizedReferencePopulation()
      val sink =
        sink(
          listOf(
            context(
                ActiveWindow(startMicros = 0L, endMicros = 10_000L),
                assigner = assigner,
                rankIndex = rankIndex,
              )
              .copy(config = config)
          ),
          converter = ParquetImpressionConverter(TestEvent.getDescriptor(), population),
        )

      val output =
        ParquetStorageClient(conf, Path(tempFolder.root.toURI())).getBlob("after.parquet")
      val row = checkNotNull(output).readRows().toList().single()
      assertThat((row["reference"] ?: ParquetValue.getDefaultInstance()).kindCase)
        .isEqualTo(ParquetValue.KindCase.KIND_NOT_SET)
      assertThat(row.getValue(key).stringValue).isEqualTo("rank-user-1")
      val clearedRow = DigestedEvent(row = row, digest = rankDigest)
      try {
        sink.processBatch(listOf(clearedRow))
        sink.commit()
      } finally {
        sink.close()
      }

      val impression = readImpressions(readSoleBlobDetails()).single()
      assertThat(impression.vid).isIn(10_000L..10_599L)
      // Each of the six demographic pools reserves its final ten VIDs for the unranked path.
      assertThat(impression.vid % 100L).isAtLeast(90L)
      assertThat(impression.entityKeysList.map { it.entityType to it.entityId })
        .containsExactly("campaign" to "campaign-1")
      assertThat(counterValue("edpa.vid_labeler.impressions_labeled", labelAttrs())).isEqualTo(1)
      assertThat(
          counterValue(
            "edpa.vid_labeler.impressions_labeled_with_random_reference_id",
            labelAttrs(),
          )
        )
        .isEqualTo(0)
    }

  private fun memoizedReferenceAssigner(): VidAssigner {
    val model =
      java.nio.file.Path.of(
        Runfiles.preload()
          .unmapped()
          .rlocation(
            "_main/src/main/resources/testing/labeler/memoized_reference_test_model_riegeli_list"
          )
      )
    val modelBytes = ByteString.copyFrom(Files.readAllBytes(model))
    return VirtualPeopleVidAssigner.fromCompiledNodeBlob(modelBytes)
  }

  private fun memoizedReferencePopulation(): PopulationAttributeWriter =
    PopulationAttributeWriter(
      TestEvent.getDescriptor(),
      populationSpec {
        val genders = listOf(Person.Gender.MALE, Person.Gender.FEMALE)
        val ageGroups =
          listOf(
            Person.AgeGroup.YEARS_18_TO_34,
            Person.AgeGroup.YEARS_35_TO_54,
            Person.AgeGroup.YEARS_55_PLUS,
          )
        for ((genderIndex, gender) in genders.withIndex()) {
          for ((ageIndex, ageGroup) in ageGroups.withIndex()) {
            val poolStart = 10_000L + (3 * genderIndex + ageIndex) * 100L
            subpopulations +=
              PopulationSpecKt.subPopulation {
                attributes +=
                  Any.pack(
                    person {
                      this.gender = gender
                      this.ageGroup = ageGroup
                      socialGradeGroup = Person.SocialGradeGroup.C2_D_E
                    }
                  )
                vidRanges +=
                  PopulationSpecKt.vidRange {
                    startVid = poolStart
                    endVidInclusive = poolStart + 99L
                  }
              }
          }
        }
      },
    )

  private fun uint64Value(value: Long): ParquetValue =
    ParquetValue.newBuilder().setUint64Value(value).build()

  private fun stringValue(value: String): ParquetValue =
    ParquetValue.newBuilder().setStringValue(value).build()

  @Test
  fun `compiled ranked model retains a zero fingerprint and randomizes a null fingerprint`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val model =
        java.nio.file.Path.of(
          Runfiles.preload()
            .unmapped()
            .rlocation("_main/src/main/resources/testing/labeler/ranked_model_riegeli_list")
        )
      val compiled =
        VirtualPeopleVidAssigner.fromCompiledNodeBlob(
          ByteString.copyFrom(Files.readAllBytes(model))
        )
      val assigner = CapturingVidAssigner(compiled::assign)
      val config =
        VidLabelerParamsKt.modelLineConfig {
          eventTemplateVersion = 1
          requiredEntityKeyFieldMapping["campaign"] = "campaign"
          val sources =
            mapOf(
              "event_id.id" to "event_id",
              "timestamp_usec" to EVENT_TIME_COLUMN,
              "profile_info.phone_user_info.user_id_fingerprint" to "phone_fp",
            )
          for ((path, name) in sources) {
            labelerInputFieldMapping += labelerInputFieldMapping {
              fieldPath = path
              scalar = scalarColumn { column = name }
            }
          }
        }
      val poolStart = 1_000L
      val population =
        PopulationAttributeWriter(
          TestEvent.getDescriptor(),
          populationSpec {
            subpopulations +=
              PopulationSpecKt.subPopulation {
                attributes +=
                  Any.pack(
                    person {
                      gender = Person.Gender.FEMALE
                      ageGroup = Person.AgeGroup.YEARS_18_TO_34
                      socialGradeGroup = Person.SocialGradeGroup.A_B_C1
                    }
                  )
                vidRanges +=
                  PopulationSpecKt.vidRange {
                    startVid = poolStart
                    endVidInclusive = poolStart + 99L
                  }
              }
          },
        )
      val digest = UserIdDigest(10L, 10)
      val ranks = Bytes12IntMap().apply { put(digest.high, digest.low, 2) }
      val sink =
        sink(
          listOf(
            context(
                ActiveWindow(startMicros = 0L, endMicros = 10_000L),
                assigner = assigner,
                rankIndex = MemoizedRankIndex.fromMaps(mapOf(poolStart to ranks)),
              )
              .copy(config = config)
          ),
          converter = ParquetImpressionConverter(TestEvent.getDescriptor(), population),
          nullableColumns = setOf("phone_fp"),
        )
      fun row(event: String, timestamp: Long, fingerprint: ParquetValue) =
        DigestedEvent(
          row =
            mapOf(
              "event_id" to stringValue(event),
              EVENT_TIME_COLUMN to ParquetValue.newBuilder().setInt64Value(timestamp).build(),
              "campaign" to stringValue(event),
              "phone_fp" to fingerprint,
            ),
          digest = digest,
        )

      try {
        sink.processBatch(
          listOf(
            row("zero", 1_000L, uint64Value(0L)),
            row("null", 2_000L, ParquetValue.getDefaultInstance()),
          )
        )
        sink.commit()
      } finally {
        sink.close()
      }

      val inputs = assigner.inputs.associateBy { it.eventId.id }
      val zero = inputs.getValue("zero").profileInfo.phoneUserInfo
      assertThat(zero.hasUserIdFingerprint()).isTrue()
      assertThat(zero.userIdFingerprint).isEqualTo(0L)
      val missing = inputs.getValue("null").profileInfo.phoneUserInfo
      assertThat(missing.hasUserIdFingerprint()).isTrue()
      assertThat(missing.userIdFingerprint).isNotEqualTo(0L)
      val impressions =
        readImpressions(readSoleBlobDetails()).associateBy { it.entityKeysList.single().entityId }
      assertThat(impressions.getValue("zero").vid).isIn(poolStart until poolStart + 80L)
      assertThat(impressions.getValue("null").vid).isIn(poolStart + 80L until poolStart + 100L)
      assertThat(
          counterValue(
            "edpa.vid_labeler.impressions_labeled_with_random_reference_id",
            labelAttrs(),
          )
        )
        .isEqualTo(1)
    }

  @Test
  fun `commit emits one labeled impression per assigned virtual person for co-viewing`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val sink =
        sink(
          listOf(
            context(
              ActiveWindow(startMicros = 1_000L, endMicros = 2_000L),
              assigner = MultiVidAssigner(101L, 102L, 103L),
            )
          )
        )

      sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1)))
      sink.commit()
      sink.close()

      val impressions = readImpressions(readSoleBlobDetails())
      // One incoming impression maps to three co-viewers → one labeled impression per VID, all
      // sharing the same impression time.
      assertThat(impressions).hasSize(3)
      assertThat(impressions.map { it.vid }).containsExactly(101L, 102L, 103L)
      // The output event_time is derived from labelerInput.timestamp_usec via
      // Timestamps.fromMicros.
      assertThat(impressions.map { it.eventTime }.toSet())
        .containsExactly(Timestamps.fromMicros(1_500L))
    }

  @Test
  fun `close without commit publishes no output`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val sink = sink(listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))))

      sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_000L, idByte = 1)))
      sink.close() // no commit()

      // A partially written data blob may survive: close() cancels the writer scope without
      // joining it, so the streaming write may already have created the object. That is the
      // documented contract -- see close()'s KDoc and the withdrawn review thread on #3990:
      // "consumers discover blobs only via the metadata sidecar", and commit() (which writes the
      // sidecar) never runs on the cancel path. The blob is deliberately NOT deleted here: the
      // output key is deterministic, so on Pub/Sub redelivery a delete could remove a sibling
      // VM's committed output (TODO(#3999) tracks write-if-absent as the real fix).
      val files = tempFolder.root.walkTopDown().filter { it.isFile }.toList()
      assertThat(files.filter { it.name.endsWith(".metadata.binpb") }).isEmpty()
    }

  @Test
  fun `commit reports output identity when encryption setup fails`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val publications = mutableListOf<LabeledOutputPublication>()
      // Keep the writer from closing its channel before processBatch can enqueue the impression.
      val encryptionKeySemaphore = Semaphore(permits = 1, acquiredPermits = 1)
      val sink =
        sink(
          contexts = listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))),
          encryptKmsClient = FakeKmsClient(),
          encryptionKeySemaphore = encryptionKeySemaphore,
          publicationObserver = { publications += it },
        )
      try {
        sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1)))
      } finally {
        encryptionKeySemaphore.release()
      }

      assertFailsWith<GeneralSecurityException> { sink.commit() }

      val failure = publications.single()
      assertThat(failure.type).isEqualTo(LabeledOutputPublication.Type.LABELED_OUTPUT)
      assertThat(failure.modelLine).isEqualTo(MODEL_LINE)
      assertThat(failure.uri).contains("model-line")
      assertThat(failure.outcome).isEqualTo("failed")
      assertThat(failure.error).isNotNull()
    }

  @Test
  fun `processBatch rejects an impression with empty entity keys`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      // A converter that drops entity keys must fail loudly: an empty `entityKeys` would otherwise
      // silently strip both LabeledImpression.entity_keys and the BlobDetails.entity_keys union.
      // ConvertedImpression's init guard rejects it, so the failure propagates out of processBatch
      // before any labeled impression or blob details are emitted.
      val sink =
        sink(
          contexts = listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))),
          converter =
            ImpressionConverter { event, _ ->
              ConvertedImpression(
                labelerInput =
                  LabelerInput.newBuilder()
                    .setTimestampUsec(event.row.getValue(EVENT_TIME_COLUMN).int64Value)
                    .build(),
                buildEvent = { TestEvent.getDefaultInstance() },
                entityKeys = emptyList(),
                populationAttributeWriter = POPULATION_ATTRIBUTE_WRITER,
              )
            },
        )

      assertFailsWith<IllegalArgumentException> {
        sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_000L, idByte = 1)))
      }
    }

  @Test
  fun `writer failure excludes processed values while preserving publication failure`() =
    runBlocking {
      val marker = "SYNTHETIC_PRIVATE_VALUE"
      val cause = IllegalArgumentException(marker)
      val failure =
        IllegalStateException(marker, cause).apply {
          addSuppressed(IllegalArgumentException(marker))
        }
      val failingAead =
        object : Aead {
          override fun encrypt(plaintext: ByteArray?, associatedData: ByteArray?): ByteArray =
            throw failure

          override fun decrypt(ciphertext: ByteArray?, associatedData: ByteArray?): ByteArray =
            throw failure
        }
      val failingKms = FakeKmsClient().apply { setAead(kekUri, failingAead) }
      val encryptionKeySemaphore = Semaphore(permits = 1, acquiredPermits = 1)
      val output = CopyOnWriteArrayList<String>()
      val handler =
        object : java.util.logging.Handler() {
          override fun publish(record: java.util.logging.LogRecord) {
            output += java.util.logging.SimpleFormatter().format(record)
          }

          override fun flush() {}

          override fun close() {}
        }
      val logger = java.util.logging.Logger.getLogger(BaseVidLabelingSink::class.java.name)
      logger.addHandler(handler)
      val publications = CopyOnWriteArrayList<LabeledOutputPublication>()
      tempFolder.root.resolve("labeled").mkdirs()
      val sink =
        sink(
          contexts = listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))),
          encryptKmsClient = failingKms,
          encryptionKeySemaphore = encryptionKeySemaphore,
          publicationObserver = { publications += it },
        )
      try {
        try {
          sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1)))
        } finally {
          encryptionKeySemaphore.release()
        }
        assertFailsWith<Exception> { sink.commit() }
        assertThat(output.joinToString("\n")).doesNotContain(marker)
        assertThat(output.joinToString("\n")).contains("java.lang.IllegalStateException")
        assertThat(output.joinToString("\n"))
          .contains("Caused by: java.lang.IllegalArgumentException")
        val publication = publications.single()
        assertThat(publication.outcome).isEqualTo("failed")
        assertThat(generateSequence(publication.error) { it.cause }.toList()).contains(failure)
        assertThat(failure.message).isEqualTo(marker)
      } finally {
        sink.close()
        logger.removeHandler(handler)
      }
    }

  @Test
  fun `metrics - labeled impressions, outside-window drops, and blobs written are counted`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val sink = sink(listOf(context(ActiveWindow(startMicros = 1_000L, endMicros = 2_000L))))

      sink.processBatch(
        listOf(
          rawEvent(eventTimeMicros = 1_500L, idByte = 1), // labeled
          rawEvent(eventTimeMicros = 2_500L, idByte = 2), // outside window
        )
      )
      sink.commit()
      sink.close()

      assertThat(counterValue("edpa.vid_labeler.impressions_labeled", labelAttrs())).isEqualTo(1)
      assertThat(
          counterValue(
            "edpa.vid_labeler.impressions_dropped",
            dropAttrs(VidLabelerMetrics.DROP_REASON_OUTSIDE_WINDOW),
          )
        )
        .isEqualTo(1)
      assertThat(counterValue("edpa.vid_labeler.blobs_written", labelAttrs())).isEqualTo(1)
    }

  @Test
  fun `metrics - co-viewing counts one labeled impression per assigned VID`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()
      val sink =
        sink(
          listOf(
            context(
              ActiveWindow(startMicros = 1_000L, endMicros = 2_000L),
              assigner = MultiVidAssigner(101L, 102L, 103L),
            )
          )
        )

      sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1)))

      assertThat(counterValue("edpa.vid_labeler.impressions_labeled", labelAttrs())).isEqualTo(3)
    }

  @Test
  fun `metrics - no_assignment and converter_skip drops are counted by reason`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()

      // no_assignment: the assigner returns zero virtual people.
      sink(listOf(context(ActiveWindow(startMicros = 0L, endMicros = 10_000L), MultiVidAssigner())))
        .processBatch(listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1)))

      // converter_skip: the converter returns null for the row.
      sink(
          contexts = listOf(context(ActiveWindow(startMicros = 0L, endMicros = 10_000L))),
          converter = ImpressionConverter { _, _ -> null },
        )
        .processBatch(listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 2)))

      assertThat(
          counterValue(
            "edpa.vid_labeler.impressions_dropped",
            dropAttrs(VidLabelerMetrics.DROP_REASON_NO_ASSIGNMENT),
          )
        )
        .isEqualTo(1)
      assertThat(
          counterValue(
            "edpa.vid_labeler.impressions_dropped",
            dropAttrs(VidLabelerMetrics.DROP_REASON_CONVERTER_SKIP),
          )
        )
        .isEqualTo(1)
    }

  @Test
  fun `commit bounds concurrent KMS key setup with the shared semaphore`() =
    runBlocking<Unit> {
      tempFolder.root.resolve("labeled").mkdirs()

      // An Aead that wraps the real one and records how many wrap (encrypt) calls are in flight at
      // once. The brief sleep widens the overlap window so an unbounded fan-out would be observed.
      val realAead =
        KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM")).getPrimitive(Aead::class.java)
      val inFlight = AtomicInteger(0)
      val maxInFlight = AtomicInteger(0)
      val totalEncrypts = AtomicInteger(0)
      val recordingAead =
        object : Aead {
          override fun encrypt(plaintext: ByteArray?, associatedData: ByteArray?): ByteArray {
            totalEncrypts.incrementAndGet()
            val now = inFlight.incrementAndGet()
            maxInFlight.getAndUpdate { max(it, now) }
            try {
              Thread.sleep(100)
              return realAead.encrypt(plaintext, associatedData)
            } finally {
              inFlight.decrementAndGet()
            }
          }

          override fun decrypt(ciphertext: ByteArray?, associatedData: ByteArray?): ByteArray =
            realAead.decrypt(ciphertext, associatedData)
        }
      val recordingKms = FakeKmsClient().apply { setAead(kekUri, recordingAead) }

      // One WorkItem fanning out to 8 output groups (8 model lines x this 1 file), all wrapping
      // their DEK against the same KEK, but capped at 2 permits.
      val window = ActiveWindow(startMicros = 0L, endMicros = 10_000L)
      val contexts =
        (1..8).map { i -> context(activeWindow = window, modelLine = "$MODEL_LINE-$i") }
      val sink =
        sink(
          contexts = contexts,
          encryptKmsClient = recordingKms,
          encryptionKeySemaphore = Semaphore(2),
        )

      sink.processBatch(listOf(rawEvent(eventTimeMicros = 1_500L, idByte = 1)))
      sink.commit()

      // Every group wraps its own DEK (8 KMS calls), but the shared semaphore holds concurrency to
      // the 2 permits -- without it the forced-overlap sleep would let all 8 run at once.
      assertThat(totalEncrypts.get()).isEqualTo(8)
      assertThat(maxInFlight.get()).isAtMost(2)
      assertThat(inFlight.get()).isEqualTo(0)
    }

  /** Writes encrypted raw Parquet, then labels its decrypted rows with the production converter. */
  private suspend fun labelRawImpressions(
    keysByImpression: List<List<EntityKey>>,
    requiredEntityTypes: Set<String>,
  ): BlobDetails {
    tempFolder.root.resolve("labeled").mkdirs()
    val eventDate = LocalDate.parse("2020-01-01")
    val start = eventDate.atStartOfDay(ZoneOffset.UTC).toInstant()
    val entityTypes = keysByImpression.flatten().map { it.entityType }.toSet()
    val writer =
      RawImpressionsWriter(
        blobKeyId = "hierarchy",
        kekUri = kekUri,
        kmsClient = kmsClient,
        storageConfiguration = Configuration(),
        rootPath = Path(tempFolder.root.toURI()),
        requiredEntityKeyColumns =
          RawImpressionColumns.ENTITY_KEY_COLUMNS.filterKeys { it in entityTypes },
      )
    val shards =
      sequenceOf(
        EntityKeyedLabeledEventDateShard(
          localDate = eventDate,
          entityKeysWithLabeledEvents =
            keysByImpression.asSequence().mapIndexed { index, keys ->
              EntityKeysWithLabeledEvents(
                entityKeys = keys,
                labeledEvents =
                  sequenceOf(
                    LabeledEvent(
                      timestamp = start.plusSeconds(index.toLong()),
                      vid = 1L,
                      message = TestEvent.getDefaultInstance(),
                    )
                  ),
              )
            },
        )
      )
    val rawBlobKey = writer.writeRawImpressions(shards, "raw") { emptyMap() }.single()
    val reader =
      ParquetStorageClient(
        Configuration(),
        Path(tempFolder.root.toURI()),
        encryptionConfig = ParquetEncryptionConfig(kmsProvider = { kmsClient }),
      )
    val rows = checkNotNull(reader.getBlob(rawBlobKey)).readRows().toList()
    val config =
      VidLabelerParamsKt.modelLineConfig {
        eventTemplateVersion = 1
        requiredEntityKeyFieldMapping.putAll(
          RawImpressionColumns.ENTITY_KEY_COLUMNS.filterKeys { it in requiredEntityTypes }
        )
        optionalEntityKeyFieldMapping.putAll(
          RawImpressionColumns.ENTITY_KEY_COLUMNS.filterKeys { it !in requiredEntityTypes }
        )
        labelerInputFieldMapping += labelerInputFieldMapping {
          fieldPath = "event_id.id"
          scalar = scalarColumn { column = RawImpressionColumns.EVENT_ID }
        }
        labelerInputFieldMapping += labelerInputFieldMapping {
          fieldPath = "timestamp_usec"
          scalar = scalarColumn { column = RawImpressionColumns.EVENT_TIME_USEC }
        }
      }
    val startMicros = start.epochSecond * 1_000_000L
    val sink =
      sink(
        contexts =
          listOf(
            context(
                ActiveWindow(startMicros = startMicros, endMicros = startMicros + 86_400_000_000L)
              )
              .copy(config = config)
          ),
        converter =
          ParquetImpressionConverter(TestEvent.getDescriptor(), POPULATION_ATTRIBUTE_WRITER),
        fileMetadata = RawImpressionFileMetadata(eventDate),
      )
    try {
      sink.processBatch(
        rows.mapIndexed { index, row ->
          DigestedEvent(row, UserIdDigest(high = index.toLong(), low = index))
        }
      )
      sink.commit()
    } finally {
      sink.close()
    }
    return readSoleBlobDetails()
  }

  /** Reads back the labeled impressions from an output blob via its [BlobDetails]. */
  private suspend fun readImpressions(blobDetails: BlobDetails): List<LabeledImpression> {
    val parsed = SelectedStorageClient.parseBlobUri(blobDetails.blobUri)
    val decryptionClient =
      SelectedStorageClient(parsed, tempFolder.root, null)
        .withEnvelopeEncryption(kmsClient, kekUri, blobDetails.encryptedDek.ciphertext)
    return MesosRecordIoStorageClient(decryptionClient).getBlob(parsed.key)!!.read().toList().map {
      LabeledImpression.parseFrom(it)
    }
  }

  /** Finds and parses the single `*.metadata.binpb` blob written under [tempFolder]. */
  private fun readSoleBlobDetails(): BlobDetails {
    val metadataFile =
      tempFolder.root.walkTopDown().single { it.isFile && it.name.endsWith(".metadata.binpb") }
    return BlobDetails.parseFrom(metadataFile.readBytes())
  }

  /**
   * Projects the test rows: reads event time from a fixed column, and tags each impression with a
   * per-row `household` key plus a shared `person` key (so the per-blob union exercises both
   * multi-type grouping and cross-impression deduplication).
   */
  private class FakeImpressionConverter : ImpressionConverter {
    override fun convert(
      event: ParquetRawEvent,
      config: VidLabelerParams.ModelLineConfig,
    ): ConvertedImpression =
      ConvertedImpression(
        labelerInput =
          LabelerInput.newBuilder()
            .setTimestampUsec(event.row.getValue(EVENT_TIME_COLUMN).int64Value)
            .build(),
        buildEvent = { TestEvent.getDefaultInstance() },
        populationAttributeWriter = POPULATION_ATTRIBUTE_WRITER,
        entityKeys =
          listOf(
            LabeledImpressionKt.entityKey {
              entityType = "household"
              entityId = "hh-${event.row.getValue(HOUSEHOLD_ID_COLUMN).int64Value}"
            },
            LabeledImpressionKt.entityKey {
              entityType = "person"
              entityId = "p-shared"
            },
          ),
      )
  }

  /** Assigns a fixed VID regardless of input. */
  private class FixedVidAssigner(private val vid: Long) : VidAssigner {
    override fun assign(input: LabelerInput): LabelerOutput =
      LabelerOutput.newBuilder()
        .addPeople(VirtualPersonActivity.newBuilder().setVirtualPersonId(vid).build())
        .build()
  }

  /** Assigns multiple co-viewing VIDs to every impression. */
  private class MultiVidAssigner(private vararg val vids: Long) : VidAssigner {
    override fun assign(input: LabelerInput): LabelerOutput =
      LabelerOutput.newBuilder()
        .apply {
          for (vid in vids) {
            addPeople(VirtualPersonActivity.newBuilder().setVirtualPersonId(vid).build())
          }
        }
        .build()
  }

  /**
   * Records every [LabelerInput] it receives (thread-safe: labeling runs on concurrent workers).
   */
  private class CapturingVidAssigner(private val assigner: (LabelerInput) -> LabelerOutput) :
    VidAssigner {
    constructor(vid: Long) : this(FixedVidAssigner(vid)::assign)

    val inputs = CopyOnWriteArrayList<LabelerInput>()

    override fun assign(input: LabelerInput): LabelerOutput {
      inputs.add(input)
      return assigner(input)
    }
  }

  private fun rawEvent(eventTimeMicros: Long, idByte: Int): ParquetDigestedEvent =
    DigestedEvent(
      row =
        mapOf(
          EVENT_TIME_COLUMN to ParquetValue.newBuilder().setInt64Value(eventTimeMicros).build(),
          HOUSEHOLD_ID_COLUMN to ParquetValue.newBuilder().setInt64Value(idByte.toLong()).build(),
        ),
      digest = UserIdDigest(high = idByte.toLong(), low = idByte),
    )

  companion object {
    init {
      AeadConfig.register()
      StreamingAeadConfig.register()
    }

    private const val DATA_PROVIDER = "dataProviders/edp-1"
    private const val MODEL_LINE = "modelProviders/mp1/modelSuites/ms1/modelLines/ml1"
    private const val VID = 42L
    private const val POOL_OFFSET = 10L
    private const val EVENT_TIME_COLUMN = "event_time_micros"

    /**
     * A writer whose PopulationSpec puts [VID] in a FEMALE / 35-54 / social-grade C2_D_E
     * subpopulation, so a test can assert the emitted event carries the VID's demo rather than
     * whatever the converter projected from the raw row.
     */
    private val POPULATION_ATTRIBUTE_WRITER =
      PopulationAttributeWriter(
        TestEvent.getDescriptor(),
        populationSpec {
          subpopulations +=
            PopulationSpecKt.subPopulation {
              attributes +=
                Any.pack(
                  person {
                    gender = Person.Gender.FEMALE
                    ageGroup = Person.AgeGroup.YEARS_35_TO_54
                    socialGradeGroup = Person.SocialGradeGroup.C2_D_E
                  }
                )
              vidRanges +=
                PopulationSpecKt.vidRange {
                  startVid = 1L
                  endVidInclusive = 1_000L
                }
            }
        },
      )
    private const val HOUSEHOLD_ID_COLUMN = "household_id"
  }
}
