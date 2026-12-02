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

import com.google.cloud.ReadChannel
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.aead.AeadConfig
import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.protobuf.Message
import com.google.protobuf.Parser
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.time.Instant
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.apache.parquet.schema.MessageTypeParser
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.securecomputation.QueuesConfigKt.queueInfo
import org.wfanet.measurement.config.securecomputation.queuesConfig
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.rawimpressions.EventIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.impressionScrubParams
import org.wfanet.measurement.edpaggregator.v1alpha.labeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexMap
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.queue.MessageConsumer
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.Services
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttempt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.ensureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.listWorkItemAttemptsRequest
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.InternalApiServices
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.securecomputation.service.internal.QueueMapping
import org.wfanet.measurement.securecomputation.service.internal.WorkItemPublisher
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetKmsClient
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

class InProcessImpressionScrubTest {
  private val queue = LocalTransport()
  private val database =
    SpannerEmulatorDatabaseRule(spanner, Schemata.SECURECOMPUTATION_CHANGELOG_PATH)
  private val services by lazy {
    InternalApiServices(
      queue,
      database.databaseClient,
      QueueMapping(
        queuesConfig {
          queueInfos += queueInfo {
            queueResourceId = ImpressionScrubWorkItems.QUEUE
            appParamsTypeUrl = Any.pack(WorkItem.WorkItemParams.getDefaultInstance()).typeUrl
          }
        }
      ),
    )
  }
  private val internalApi =
    GrpcTestServerRule(logAllRequests = false) {
      services.build(EmptyCoroutineContext).toList().forEach { addService(it) }
    }
  private val api =
    GrpcTestServerRule(logAllRequests = false) {
      Services.build(internalApi.channel, EmptyCoroutineContext).toList().forEach { addService(it) }
    }
  private val temp = TemporaryFolder()

  @get:Rule val rules = chainRulesSequentially(temp, database, internalApi, api)

  @Test
  fun `only encrypted opt-in request removes ranks across maps and leaves labeled impressions intact`() =
    exerciseScrub(remainingVersions = 0L)

  @Test
  fun `recoverable old generation fails the leased attempt and nacks the delivery`() =
    exerciseScrub(remainingVersions = 1L)

  private fun exerciseScrub(remainingVersions: Long) =
    runBlocking<Unit> {
      val rawVersion = ScrubObjectVersion("gs://fixtures/raw/part.parquet", 5)
      val targetVersion = ScrubObjectVersion("gs://fixtures/labeled/target", 7)
      val raw = Path(temp.root.toPath().resolve("raw.parquet").toUri())
      val replacement = Path(temp.root.toPath().resolve("scrubbed.parquet").toUri())
      val rawScope =
        ImpressionScrubScope.ReferenceBuckets(
          PROVIDER,
          "bucket",
          false,
          ArchivedFilesAction.PURGE_ARCHIVED_FILES,
        )
      val rankScope =
        ImpressionScrubScope.ReferenceBuckets(
          PROVIDER,
          "bucket",
          true,
          ArchivedFilesAction.DELETE_ARCHIVED_FILES,
        )
      val originals =
        listOf(
          labeledImpression {
            vid = 42
            eventGroupReferenceId = "first"
          },
          labeledImpression {
            vid = 19
            eventGroupReferenceId = "second"
          },
        )
      val kms = FakeKmsClient()
      AeadConfig.register()
      val aead =
        KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
          .getPrimitive(RegistryConfiguration.get(), Aead::class.java)
      kms.setAead(KEY, aead)
      val conf =
        Configuration().apply {
          set("parquet.encryption.uniform.key", KEY)
          setBoolean("parquet.encryption.plaintext.footer", true)
        }
      ParquetKmsClient.register(conf, ParquetEncryptionConfig(kmsProvider = { kms }))
      val schema =
        MessageTypeParser.parseMessageType(
          "message rows { required int64 bucket; required binary event_id (STRING); " +
            "required binary event_id_alt (STRING); }"
        )
      val groupFactory = SimpleGroupFactory(schema)
      ExampleParquetWriter.builder(raw).withConf(conf).withType(schema).build().use {
        it.write(
          groupFactory
            .newGroup()
            .append("bucket", 42L)
            .append("event_id", "a")
            .append("event_id_alt", "b")
        )
        it.write(
          groupFactory
            .newGroup()
            .append("bucket", 19L)
            .append("event_id", "b")
            .append("event_id_alt", "a")
        )
      }
      val storage = InMemoryStorageClient()
      val rankStore = RankIndexStore(storage, kms)
      val dek = rankStore.generateDek(KEY)
      val recordIo = EncryptedStorage.buildEncryptedMesosStorageClient(storage, kms, KEY, dek)
      fun ScrubObjectVersion.localRecordKey() = uri.substringAfterLast('/')
      fun ScrubObjectVersion.stagedRecordKey() = "staged/" + localRecordKey() + "-" + generation
      fun fingerprint(eventId: String) =
        ByteString.copyFrom(
          MessageDigest.getInstance("SHA-256").digest(eventId.encodeToByteArray()),
          0,
          12,
        )
      val originalMap = rankIndexMap {
        poolOffset = 100L
        rankedSize = 10
        fingerprints = fingerprint("a").concat(fingerprint("b"))
        ranks += listOf(3, 9)
        lastSeenDays = ByteString.copyFrom(byteArrayOf(0, 10, 0, 20))
      }
      val eventIdColumns =
        mapOf(
          "modelProviders/models/modelSuites/suite/modelLines/first" to "event_id",
          "modelProviders/models/modelSuites/suite/modelLines/second" to "event_id_alt",
        )
      val seededRanks =
        eventIdColumns.flatMap { (modelLine, column) ->
          listOf("day-only", "snapshot").map { type ->
            val key = "$column-$type"
            ScrubRankMap(
              ScrubObjectVersion("gs://fixtures/ranks/$key", 9),
              rankStore.writeBlob(key, dek, listOf(originalMap).asFlow()),
              dek,
              modelLine,
            )
          }
        }
      val catalog =
        LocalCatalog(rawVersion, seededRanks, remainingVersions) { _, staged ->
          val ciphertext = checkNotNull(storage.getBlob(staged.version.stagedRecordKey()))
          storage.writeBlob(staged.destinationUri.substringAfterLast('/'), ciphertext.read())
        }
      val recordBytes = originals.map { it.toByteString() }
      recordIo.writeBlob(targetVersion.localRecordKey(), recordBytes.asFlow())
      val inputStorage: Storage = mock()
      stageInput(inputStorage, "raw-input", 1L, "reference_bucket\n999\n".encodeToByteArray())
      stageInput(
        inputStorage,
        "rank-input",
        2L,
        aead.encrypt("reference_bucket\n42\n".encodeToByteArray(), byteArrayOf()),
      )
      val inputs = StagedImpressionScrubIdFile(inputStorage, "fixtures", "submissions", kms, KEY)
      val parquet = ParquetReferenceBucketScrubber(conf, conf)
      val rankScrubber = EncryptedRankMapScrubber(kms)
      val files =
        object : ImpressionScrubFiles {
          override suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray =
            inputs.read(request)

          override suspend fun stageParquet(
            original: ScrubObjectVersion,
            scope: ImpressionScrubScope.ReferenceBuckets,
            buckets: Set<String>,
            attempt: ImpressionScrubAttempt,
          ): ScrubObjectVersion? {
            check(original == rawVersion)
            return if (parquet.stage(raw, replacement, scope.column, buckets))
              rawVersion.copy(generation = 15)
            else null
          }

          override suspend fun collectRankFingerprints(
            original: RawFingerprintSource,
            scope: ImpressionScrubScope.ReferenceBuckets,
            buckets: Set<String>,
            eventIdColumns: Set<String>,
            emit: (String, EventIdDigest) -> Unit,
          ) {
            check(original.version == rawVersion)
            parquet.collectRankFingerprints(
              raw,
              scope.column,
              buckets,
              eventIdColumns,
              original.archived,
              emit,
            )
          }

          override suspend fun stageRankMap(
            original: ScrubRankMap,
            scope: ImpressionScrubScope.ReferenceBuckets,
            fingerprints: Set<EventIdDigest>,
            attempt: ImpressionScrubAttempt,
          ): StagedRankMap? {
            val next = ScrubObjectVersion(original.version.uri + "-cleaned", 17)
            val checksum =
              rankScrubber.stage(
                storage,
                original.version.localRecordKey(),
                original.checksum,
                storage,
                next.stagedRecordKey(),
                original.encryptedDek,
                fingerprints,
                outputKey = next.localRecordKey(),
              ) ?: return null
            return StagedRankMap(next, checksum, next.uri)
          }
        }
      val workItems = WorkItemsCoroutineStub(api.channel)
      val app =
        ImpressionScrubApp(
          ImpressionScrubWorkItems.QUEUE,
          queue,
          workItems,
          WorkItemAttemptsCoroutineStub(api.channel),
          catalog,
          files,
          referenceBucketColumnsByProvider = mapOf(PROVIDER to setOf(rawScope.column)),
          rankEventIdColumnsByProvider = mapOf(PROVIDER to eventIdColumns),
          checkSubmission = { name, request, _ ->
            assertThat(name).isEqualTo("workItems/" + request.idFile.uri.substringAfterLast('/'))
          },
        )
      val publisher = launch { services.workItemPublicationRunner.run() }
      val worker = launch { app.run() }
      try {
        submit(
          workItems,
          "raw-input",
          1L,
          impressionScrubParams {
            dataProvider = PROVIDER
            inputFormat = ImpressionScrubParams.InputFormat.PLAINTEXT
            referenceBucketColumn = rawScope.column
          },
          ArchivedFilesAction.PURGE_ARCHIVED_FILES,
        )
        assertThat(catalog.active).isEqualTo(rawVersion)
        assertThat(catalog.ranks.values).containsExactlyElementsIn(seededRanks)
        for (rank in seededRanks) {
          assertThat(rankStore.readBlob(rank.version.localRecordKey(), dek, rank.checksum).toList())
            .containsExactly(originalMap)
        }

        submit(
          workItems,
          "rank-input",
          2L,
          impressionScrubParams {
            dataProvider = PROVIDER
            inputFormat = ImpressionScrubParams.InputFormat.EDP_KMS
            referenceBucketColumn = rankScope.column
            purgeRankMaps = true
          },
          ArchivedFilesAction.DELETE_ARCHIVED_FILES,
          expectSuccess = remainingVersions == 0L,
        )
        assertThat(catalog.active).isEqualTo(rawVersion.copy(generation = 15))
        ParquetReader.builder(GroupReadSupport(), replacement).withConf(conf).build().use {
          val first = it.read()
          assertThat(first.getFieldRepetitionCount("bucket")).isEqualTo(0)
          assertThat(first.getString("event_id", 0)).isEqualTo("a")
          assertThat(it.read().getLong("bucket", 0)).isEqualTo(19L)
          assertThat(it.read()).isNull()
        }
        if (remainingVersions != 0L) return@runBlocking
        assertThat(catalog.ranks.keys)
          .containsExactlyElementsIn(seededRanks.map { it.version.uri + "-cleaned" })
        for (rank in catalog.ranks.values) {
          // The matched row has event_id=a and event_id_alt=b. Each other fingerprint is
          // an unrelated impression in that map and must survive.
          val usesPrimaryColumn = eventIdColumns.getValue(rank.modelLine) == "event_id"
          val expected =
            originalMap
              .toBuilder()
              .setFingerprints(fingerprint(if (usesPrimaryColumn) "b" else "a"))
              .clearRanks()
              .addRanks(if (usesPrimaryColumn) 9 else 3)
              .setLastSeenDays(
                ByteString.copyFrom(byteArrayOf(0, if (usesPrimaryColumn) 20 else 10))
              )
              .build()
          assertThat(rank.version.generation).isEqualTo(17)
          assertThat(rankStore.readBlob(rank.version.localRecordKey(), dek, rank.checksum).toList())
            .containsExactly(expected)
        }
        assertThat(checkNotNull(recordIo.getBlob(targetVersion.localRecordKey())).read().toList())
          .isEqualTo(recordBytes)
        assertThat(catalog.rewrittenArchiveScopes).containsExactly(rawScope)
        assertThat(catalog.deletedArchiveScopes).containsExactly(rankScope)
      } finally {
        worker.cancelAndJoin()
        publisher.cancelAndJoin()
        app.close()
      }
    }

  private fun stageInput(storage: Storage, key: String, generation: Long, bytes: ByteArray) {
    val reader: ReadChannel = mock()
    var read = false
    whenever(reader.read(any<ByteBuffer>())).thenAnswer {
      if (read) -1
      else {
        read = true
        it.getArgument<ByteBuffer>(0).put(bytes)
        bytes.size
      }
    }
    val id = BlobId.of("fixtures", "submissions/edp/" + key, generation)
    whenever(storage.reader(id, Storage.BlobSourceOption.generationMatch())).thenReturn(reader)
  }

  private suspend fun submit(
    workItems: WorkItemsCoroutineStub,
    key: String,
    generation: Long,
    params: ImpressionScrubParams,
    archiveAction: ArchivedFilesAction,
    expectSuccess: Boolean = true,
  ) {
    val request =
      ImpressionScrubWorkItems.createRequest(
        key,
        params,
        ScrubObjectVersion("gs://fixtures/submissions/edp/" + key, generation),
        Instant.now().toProtoTime(),
        archiveAction,
      )
    val submitted =
      workItems.ensureWorkItem(
        ensureWorkItemRequest {
          workItemId = request.workItemId
          workItem = request.workItem
        }
      )
    val acknowledged = withTimeout(30_000L) { queue.acknowledgements.receive() }
    assertThat(acknowledged).isEqualTo(submitted.name to expectSuccess)
    val workItem = workItems.getWorkItem(getWorkItemRequest { name = submitted.name })
    assertThat(workItem.state)
      .isEqualTo(if (expectSuccess) WorkItem.State.SUCCEEDED else WorkItem.State.RUNNING)
    val attempt =
      WorkItemAttemptsCoroutineStub(api.channel)
        .listWorkItemAttempts(listWorkItemAttemptsRequest { parent = submitted.name })
        .workItemAttemptsList
        .single()
    assertThat(attempt.state)
      .isEqualTo(
        if (expectSuccess) WorkItemAttempt.State.SUCCEEDED else WorkItemAttempt.State.FAILED
      )
    assertThat(attempt.hasLeaseExpirationTime()).isTrue()
    assertThat(attempt.workItemGeneration).isEqualTo(workItem.generation)
  }

  private class LocalCatalog(
    initial: ScrubObjectVersion,
    initialRanks: List<ScrubRankMap>,
    private val remainingVersions: Long,
    private val onRankPublication: suspend (ScrubRankMap, StagedRankMap) -> Unit,
  ) : ImpressionScrubCatalog {
    var active = initial
    val ranks = initialRanks.associateBy { it.version.uri }.toMutableMap()
    val rewrittenArchiveScopes = mutableListOf<ImpressionScrubScope>()
    val deletedArchiveScopes = mutableListOf<ImpressionScrubScope>()

    override suspend fun withScope(
      request: ImpressionScrubRequest,
      attempt: ImpressionScrubAttempt,
      block: suspend (ImpressionScrubCatalog.Session) -> Unit,
    ) {
      check(attempt.number == 1)
      block(
        object : ImpressionScrubCatalog.Session {
          override val eventIdColumns = setOf("event_id", "event_id_alt")

          override fun activeFiles() = listOf(active).asFlow()

          override fun rankMaps() = ranks.values.toList().asFlow()

          override suspend fun publishRankMap(original: ScrubRankMap, replacement: StagedRankMap) {
            onRankPublication(original, replacement)
            check(ranks.remove(original.version.uri) == original)
            ranks[replacement.destinationUri] =
              original.copy(version = replacement.version, checksum = replacement.checksum)
          }

          override suspend fun purgeRetiredRankMaps() = 0L

          override suspend fun publish(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ) {
            check(active == original)
            active = replacement
          }

          override suspend fun clearArchivedRawFiles(
            stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?
          ): Long {
            rewrittenArchiveScopes += request.scope
            return 0L
          }

          override suspend fun purgeRetiredVersions(): Long {
            deletedArchiveScopes += request.scope
            return remainingVersions
          }
        }
      )
    }
  }

  private class LocalTransport : QueueSubscriber, WorkItemPublisher {
    private val deliveries = Channel<QueueSubscriber.QueueMessage<WorkItem>>(Channel.UNLIMITED)
    val acknowledgements = Channel<Pair<String, Boolean>>(Channel.UNLIMITED)

    override suspend fun publishMessage(queueName: String, message: Message) {
      require(queueName == ImpressionScrubWorkItems.QUEUE)
      val workItem = WorkItem.parseFrom(message.toByteString())
      val consumer =
        object : MessageConsumer {
          override fun ack() {
            acknowledgements.trySend(workItem.name to true).getOrThrow()
          }

          override fun nack() {
            acknowledgements.trySend(workItem.name to false).getOrThrow()
          }
        }
      deliveries.send(QueueSubscriber.QueueMessage(workItem, workItem.name, consumer))
    }

    @Suppress("UNCHECKED_CAST")
    override fun <T : Message> subscribe(
      subscriptionId: String,
      parser: Parser<T>,
    ): ReceiveChannel<QueueSubscriber.QueueMessage<T>> {
      require(subscriptionId == ImpressionScrubWorkItems.QUEUE)
      return deliveries as ReceiveChannel<QueueSubscriber.QueueMessage<T>>
    }

    override fun close() {
      deliveries.close()
      acknowledgements.close()
    }
  }

  companion object {
    @ClassRule @JvmField val spanner = SpannerEmulatorRule()
    private const val PROVIDER = "dataProviders/edp"
    private const val KEY = "fake-kms://fixtures/edp"
  }
}
