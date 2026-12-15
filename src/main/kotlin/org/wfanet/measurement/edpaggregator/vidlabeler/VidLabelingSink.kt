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

import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.protobuf.Descriptors.FieldDescriptor
import com.google.protobuf.Timestamp
import com.google.protobuf.util.Durations
import com.google.protobuf.util.Timestamps
import com.google.type.interval
import io.opentelemetry.api.common.Attributes
import java.security.SecureRandom
import java.time.Instant
import java.time.ZoneOffset
import java.util.Base64
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import java.util.logging.Logger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.consumeAsFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import org.wfanet.measurement.common.ExceptionDiagnostics
import org.wfanet.measurement.common.crypto.tink.withEnvelopeEncryption
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.rawimpressions.ParquetDigestedEvent
import org.wfanet.measurement.edpaggregator.rawimpressions.ParquetRawEvent
import org.wfanet.measurement.edpaggregator.rawimpressions.ParquetUndigestedEvent
import org.wfanet.measurement.edpaggregator.rawimpressions.RawImpressionFileMetadata
import org.wfanet.measurement.edpaggregator.rawimpressions.RawImpressionSource
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.LabelerInputFieldMapping
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.blobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.encryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.entityKeyGroup
import org.wfanet.measurement.edpaggregator.v1alpha.labeledImpression
import org.wfanet.measurement.edpaggregator.vidlabeler.utils.ActiveWindow
import org.wfanet.measurement.storage.BlobChangedException
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.virtualpeople.common.LabelerInput
import org.wfanet.virtualpeople.common.ProfileInfo
import org.wfanet.virtualpeople.common.UserInfo

/** One durable labeled-output or metadata-sidecar publication attempt. */
data class LabeledOutputPublication(
  val type: Type,
  val uri: String,
  val modelLine: String,
  val outcome: String,
  val error: Throwable? = null,
) {
  enum class Type(val telemetryValue: String) {
    LABELED_OUTPUT("labeled_output"),
    METADATA_SIDECAR("metadata_sidecar"),
  }
}

/**
 * Per-input-file [RawImpressionSource.BlobSink] that labels one raw-impression file's
 * shard-filtered events and writes the encrypted labeled output for that file.
 *
 * One instance is minted per input blob by [VidLabeler]. [processBatch] is called concurrently by
 * the reader's CPU pool, so labeling happens in parallel; each labeled record is streamed into its
 * output group's [GroupWriter], which drains a bounded channel straight into a single streaming
 * `writeBlob`. The full labeled output is never accumulated in memory — channel backpressure bounds
 * the heap regardless of input size, which is what lets a single large input file (tens of GB of
 * labeled output, amplified by co-viewing) be processed without OOM. There is one encrypted output
 * blob per model line, each with its own DEK.
 *
 * Each data object has an immutable attempt URI. A canonical per-input sidecar selects its data URI
 * and encrypted DEK with a conditional write, so retries cannot replace the selected bytes.
 *
 * **Failure semantics.** [commit] writes each group's `.metadata.binpb` sidecar only after that
 * group's data blob has been fully written. This ordering is load-bearing: consumers
 * (`DataAvailabilitySync`, then the ResultsFulfiller) discover impressions blobs *only* through
 * their metadata sidecars, never by listing the impressions directory. So if labeling fails partway
 * through, the partially written data blob has no sidecar, is invisible to every consumer, and is
 * left unreferenced on retry. [close] simply cancels the open writers; no partial output can leak
 * into a measurement.
 *
 * **Concurrency contract.** The [RawImpressionSource.BlobSink] protocol guarantees [commit] and
 * [close] run only after every [processBatch] call for this blob has returned. That quiescence is
 * what makes the weakly-consistent [writers] (`ConcurrentHashMap`) iteration in [commit] safe: no
 * [processBatch] can add a new writer while [commit] is iterating.
 *
 * **KMS fan-out.** Each output group performs its own KMS round trips (DEK generation + envelope
 * bind) when its writer starts, with no cross-group cap. At the current operating scale — one input
 * file at a time, a handful of model lines — this stays well within KMS quota. A consumer that fans
 * this sink out at higher concurrency (e.g. many input files in parallel) must bound the aggregate
 * KMS concurrency itself; the batched-file path that needs this adds the cap (see #4072).
 *
 * @param inputBlobUri URI of the raw-impression file this sink consumes.
 * @param modelLineContexts model lines to label with, each with its [ActiveWindow] and
 *   [VidAssigner].
 * @param impressionConverter converts a Parquet row into a [ConvertedImpression] (schema seam).
 * @param fileMetadata this file's per-file metadata (event date), read from its plaintext Parquet
 *   footer and used to place the labeled output under `model-line/<id>/<YYYY-MM-DD>/`.
 * @param encryptKmsClient encrypt/decrypt KMS client for the labeled output.
 * @param encryptKekUri KEK URI for generating per-output DEKs.
 * @param outputStorageParams GCS project + blob prefix for labeled output.
 * @param storageConfig storage configuration built from [outputStorageParams].
 * @param dataProvider resource name of the `DataProvider`, used for metric attribution.
 * @param storageClientFactory builds the storage client for each data or metadata URI.
 * @param metrics OpenTelemetry instruments for labeling rate, drops, and errors.
 * @param encryptionKeySemaphore bounds concurrent per-group KMS key-setup work. It must be **shared
 *   across all sinks of one WorkItem** (one model line generates one output group per file, and the
 *   non-memoized path bundles many model lines, so a WorkItem fans out `nModelLines * nFiles`
 *   groups — each doing a KMS roundtrip to wrap its output DEK). Because every file in a WorkItem
 *   belongs to the same `DataProvider` and therefore wraps against the same KEK, an unbounded
 *   fan-out would burst that one KEK past Cloud KMS's per-project rate limits. [VidLabeler] owns
 *   the per-WorkItem instance (one `VidLabeler.label()` call per WorkItem) and passes it to every
 *   sink; the permit covers only the short key-setup phase, never the long streaming write, so it
 *   can never stall a started blob stream.
 */
abstract class BaseVidLabelingSink<E : ParquetRawEvent>(
  private val inputBlobUri: String,
  private val modelLineContexts: List<ModelLineContext>,
  private val impressionConverter: ImpressionConverter,
  private val fileMetadata: RawImpressionFileMetadata,
  private val encryptKmsClient: KmsClient,
  private val encryptKekUri: String,
  private val outputStorageParams: VidLabelerParams.StorageParams,
  private val storageConfig: StorageConfig,
  private val dataProvider: String,
  private val metrics: VidLabelerMetrics,
  private val encryptionKeySemaphore: Semaphore,
  private val publicationObserver: (LabeledOutputPublication) -> Unit = {},
  private val storageClientFactory: (String) -> ConditionalOperationStorageClient = { uri ->
    SelectedStorageClient(
      SelectedStorageClient.parseBlobUri(uri),
      storageConfig.rootDirectory,
      storageConfig.projectId,
    )
  },
) : RawImpressionSource.BlobSink<E> {

  /**
   * Sink-owned scope for the per-group writer coroutines.
   *
   * Its lifecycle matches this sink: writers are launched lazily as groups first appear in
   * [processBatch], awaited in [commit], and torn down in [close]. A [SupervisorJob] keeps one
   * group's write failure from cancelling its siblings before [commit] can observe it via
   * [awaitAll].
   */
  private val writerScope = CoroutineScope(Dispatchers.IO + SupervisorJob())

  /** One streaming writer per model-line output group, created on the group's first record. */
  private val writers = ConcurrentHashMap<OutputGroupKey, GroupWriter>()

  private val referenceIdFallbacks =
    modelLineContexts.associate { context ->
      context.modelLine to
        ReferenceIdFallback(
          context.config.labelerInputFieldMappingList,
          fileMetadata.nullableColumns,
        )
    }

  override suspend fun processBatch(events: List<E>) {
    // Label (CPU work; the canonical Labeler is stateless) and stream each produced record straight
    // into its group's writer. processBatch is invoked concurrently for this blob. Iterating model
    // lines in the OUTER loop lets each context precompute its metric Attributes and resolve its
    // GroupWriter once per batch (rather than per row) and stream records inline (no batch-wide
    // buffer of produced impressions). Per-writer record order within a batch is preserved — events
    // stream in order into each context's single writer — while order across concurrent batches is
    // non-deterministic, exactly as before (records go to a per-model-line writer, so swapping the
    // loop nesting cannot change any one blob's contents). Each writer's blob is independently
    // ordered by event; there is NO cross-writer ordering guarantee (before or after this change),
    // so nothing may rely on how the writers' outputs interleave.
    for (context in modelLineContexts) {
      val referenceIdFallback = referenceIdFallbacks.getValue(context.modelLine)
      // Attributes depend only on (modelLine, reason), fixed for this context: build them once.
      val labelAttrs = labelAttributes(context.modelLine)
      val converterSkipAttrs =
        dropAttributes(context.modelLine, VidLabelerMetrics.DROP_REASON_CONVERTER_SKIP)
      val outsideWindowAttrs =
        dropAttributes(context.modelLine, VidLabelerMetrics.DROP_REASON_OUTSIDE_WINDOW)
      val noAssignmentAttrs =
        dropAttributes(context.modelLine, VidLabelerMetrics.DROP_REASON_NO_ASSIGNMENT)
      // Resolved lazily on this context's first produced record, then reused for the batch, so a
      // context that produces nothing opens no output blob (an empty blob would fail commit()).
      var writer: GroupWriter? = null
      for (rawEvent in events) {
        try {
          val converted = impressionConverter.convert(rawEvent, context.config)
          if (converted == null) {
            metrics.impressionsDroppedCounter.add(1, converterSkipAttrs)
            continue
          }
          if (!context.activeWindow.contains(converted.labelerInput.timestampUsec)) {
            metrics.impressionsDroppedCounter.add(1, outsideWindowAttrs)
            continue
          }

          // Memoized vs. hash-only labeling differ ONLY here (see the subclasses'
          // resolveLabelerInput). Everything else — convert, window filter, assign, stream-write —
          // is identical and lives in this base, so neither subclass duplicates it.
          // A replacement ID has no saved rank and must use the model's unranked path.
          val randomizedInput = referenceIdFallback.replaceMissingIds(converted.labelerInput)
          val labelerInput = randomizedInput ?: resolveLabelerInput(rawEvent, converted, context)

          val output = context.assigner.assign(labelerInput)
          if (output.peopleCount == 0) {
            metrics.impressionsDroppedCounter.add(1, noAssignmentAttrs)
            continue
          }

          // computeIfAbsent is atomic per key, so concurrent processBatch calls for different
          // groups never block each other; send() then suspends on the group's channel if it is
          // full, applying backpressure that bounds the heap.
          val groupWriter =
            writer
              ?: writers
                .computeIfAbsent(OutputGroupKey(context.modelLine)) { GroupWriter(it) }
                .also { writer = it }
          // Projected here, after assign(): the event is built once per impression and each
          // assigned person's population attributes are written onto a copy of it, so no event
          // carrying the DataProvider's uploaded demographics is ever produced.
          val projectedEvent = converted.buildEvent()
          // A LabelerOutput can assign multiple virtual people to a single impression; emit one
          // LabeledImpression per assigned VID rather than only the first.
          for (person in output.peopleList) {
            groupWriter.send(
              labeledImpression {
                eventTime = Timestamps.fromMicros(converted.labelerInput.timestampUsec)
                vid = person.virtualPersonId
                // The model may assign this person a different demo than the DataProvider
                // uploaded, and the VID above was drawn from that demo's pool. Write the
                // PopulationSpec's attributes for the VID onto the event so ResultsFulfiller
                // groups the impression into the bucket its VID came from.
                event =
                  converted.populationAttributeWriter.apply(projectedEvent, person.virtualPersonId)
                entityKeys += converted.entityKeys
              }
            )
          }
          metrics.impressionsLabeledCounter.add(output.peopleList.size.toLong(), labelAttrs)
          if (randomizedInput != null) {
            // Count the source impression once, even if several identities or viewers are present.
            groupWriter.recordRandomReferenceIdImpression()
          }
        } catch (e: CancellationException) {
          // Cooperative cancellation is not a labeling error; rethrow without inflating the metric.
          throw e
        } catch (e: Exception) {
          metrics.labelingErrorsCounter.add(1, labelAttrs)
          throw e
        }
      }
    }
  }

  /**
   * Resolves the [LabelerInput] to label for [event]. The memoized subclass appends the event's
   * pre-computed ranks — it is typed to a
   * [org.wfanet.measurement.edpaggregator.rawimpressions.DigestedEvent], so the digest is proven
   * present at compile time; the hash-only subclass returns [converted]'s input unchanged.
   */
  protected abstract fun resolveLabelerInput(
    event: E,
    converted: ConvertedImpression,
    context: ModelLineContext,
  ): LabelerInput

  override suspend fun commit() {
    // Signal end-of-input to every writer, then await them so each data blob is fully written
    // before we publish any metadata sidecar. Writing the sidecar strictly after the data blob
    // succeeds is the invariant that makes a failed/partial data blob inert (see the class KDoc):
    // consumers discover impressions only via the sidecar. awaitAll surfaces the first writer
    // failure, in which case no sidecars are written and the work item is retried.
    for (writer in writers.values) {
      writer.finish()
    }
    writers.values.map { it.deferred }.awaitAll()
    for (writer in writers.values) {
      writer.writeMetadata()
    }
  }

  override suspend fun close() {
    // Abort any still-open writers. On the failure path commit() has not run, so cancelling here
    // tears down the open writeBlob streams. Any partially written data blob is harmless: it has no
    // metadata sidecar, so no consumer can discover it. A retry uses another data URI.
    writerScope.cancel()
  }

  /**
   * Streams one model-line output group's labeled impressions into a single encrypted blob.
   *
   * [send] is called by the concurrent [processBatch] invocations; a dedicated coroutine
   * ([deferred]) drains the bounded [channel] straight into [MesosRecordIoStorageClient.writeBlob],
   * so the records are never all held in memory at once. The per-blob aggregates needed for the
   * metadata sidecar ([earliest], [latest], [entityIdsByType]) are accumulated by that single
   * draining coroutine as each record passes through, so no synchronization is needed and [commit]
   * reads them safely after awaiting [deferred].
   */
  private inner class GroupWriter(private val key: OutputGroupKey) {
    private val channel = Channel<LabeledImpression>(WRITER_CHANNEL_CAPACITY)
    private val randomReferenceIdImpressions = AtomicLong()

    private var earliest: Timestamp? = null
    private var latest: Timestamp? = null
    private val entityIdsByType = LinkedHashMap<String, LinkedHashSet<String>>()

    private val canonicalBlobUri =
      LabeledImpressionsBlobKeys.forInputUri(
        outputStorageParams.impressionsBlobPrefix,
        inputBlobUri,
        key.modelLine,
        fileMetadata.eventDate,
      )
    private val outputBlobUri =
      LabeledImpressionsBlobKeys.forAttemptUri(canonicalBlobUri, UUID.randomUUID())
    private lateinit var outputEncryptedDek: EncryptedDek

    /** The draining/writing coroutine. Started eagerly so the blob is opened as records arrive. */
    val deferred: Deferred<Unit> = writerScope.async { runWriter() }

    suspend fun send(impression: LabeledImpression) = channel.send(impression)

    fun recordRandomReferenceIdImpression() {
      randomReferenceIdImpressions.incrementAndGet()
    }

    /** Signals end-of-input so the draining coroutine can finalize the blob. */
    fun finish() {
      channel.close()
    }

    private suspend fun runWriter() {
      try {
        // Generate-and-wrap the output DEK (a KMS roundtrip) and build the envelope-encrypting
        // client under [encryptionKeySemaphore] so the WorkItem's group fan-out cannot burst the
        // shared KEK past Cloud KMS rate limits. The permit guards only this short setup, not the
        // streaming write below, so holding it can never stall another group's blob stream.
        val aeadStorageClient =
          encryptionKeySemaphore.withPermit {
            val serializedEncryptionKey =
              EncryptedStorage.generateSerializedEncryptionKey(
                encryptKmsClient,
                encryptKekUri,
                TINK_KEY_TEMPLATE,
              )
            outputEncryptedDek = encryptedDek {
              kekUri = encryptKekUri
              ciphertext = serializedEncryptionKey
              protobufFormat = EncryptedDek.ProtobufFormat.BINARY
              typeUrl = TINK_KEYSET_TYPE_URL
            }
            storageClientFactory(outputBlobUri)
              .withEnvelopeEncryption(encryptKmsClient, encryptKekUri, serializedEncryptionKey)
          }
        MesosRecordIoStorageClient(aeadStorageClient)
          .writeBlobIfNotFound(
            SelectedStorageClient.parseBlobUri(outputBlobUri).key,
            channel.consumeAsFlow().map { impression ->
              updateAggregates(impression)
              impression.toByteString()
            },
          )
      } catch (e: CancellationException) {
        channel.close(e)
        // Writer scope cancelled (e.g. via close() on the failure path); not a labeling error.
        throw e
      } catch (e: Exception) {
        channel.close(e)
        metrics.labelingErrorsCounter.add(1, labelAttributes(key.modelLine))
        logger.log(
          java.util.logging.Level.SEVERE,
          "Labeled-output writer failed for model line " + key.modelLine + " at " + outputBlobUri,
          ExceptionDiagnostics.forLogging(e),
        )
        publicationObserver(
          LabeledOutputPublication(
            LabeledOutputPublication.Type.LABELED_OUTPUT,
            outputBlobUri,
            key.modelLine,
            "failed",
            e,
          )
        )
        throw e
      }
      metrics.blobsWrittenCounter.add(1, labelAttributes(key.modelLine))
      logger.info("Wrote labeled impressions for ${key.modelLine} to $outputBlobUri")
      publicationObserver(
        LabeledOutputPublication(
          LabeledOutputPublication.Type.LABELED_OUTPUT,
          outputBlobUri,
          key.modelLine,
          "written",
        )
      )
    }

    private fun updateAggregates(impression: LabeledImpression) {
      val eventTime = impression.eventTime
      val currentEarliest = earliest
      if (currentEarliest == null || Timestamps.compare(eventTime, currentEarliest) < 0) {
        earliest = eventTime
      }
      val currentLatest = latest
      if (currentLatest == null || Timestamps.compare(eventTime, currentLatest) > 0) {
        latest = eventTime
      }
      for (entityKey in impression.entityKeysList) {
        entityIdsByType.getOrPut(entityKey.entityType) { LinkedHashSet() }.add(entityKey.entityId)
      }
    }

    /** Writes the `.metadata.binpb` sidecar from the aggregates collected while streaming. */
    suspend fun writeMetadata() {
      val metadataUri = "$canonicalBlobUri.metadata.binpb"
      try {
        val latestEventTime = checkNotNull(latest) { "No impressions written for ${key.modelLine}" }
        val exclusiveEndTime =
          try {
            Timestamps.add(latestEventTime, Durations.fromMicros(1L))
          } catch (e: IllegalArgumentException) {
            throw IllegalStateException(
              "Cannot represent exclusive interval end after $latestEventTime for ${key.modelLine}",
              e,
            )
          }
        val details = blobDetails {
          blobUri = outputBlobUri
          encryptedDek = outputEncryptedDek
          modelLine = key.modelLine
          interval = interval {
            startTime = checkNotNull(earliest) { "No impressions written for ${key.modelLine}" }
            endTime = exclusiveEndTime
          }
          entityKeys +=
            entityIdsByType.map { (type, ids) ->
              entityKeyGroup {
                entityType = type
                entityIds += ids
              }
            }
        }
        val metadataLocation = SelectedStorageClient.parseBlobUri(metadataUri)
        val metadataClient = storageClientFactory(metadataUri)
        try {
          metadataClient.writeBlobIfNotFound(metadataLocation.key, flowOf(details.toByteString()))
        } catch (e: BlobChangedException) {
          val winningMetadata = metadataClient.getBlob(metadataLocation.key) ?: throw e
          val winner = BlobDetails.parseFrom(winningMetadata.read().flatten())
          require(
            winner.modelLine == key.modelLine &&
              LabeledImpressionsBlobKeys.matchesInputUri(winner.blobUri, canonicalBlobUri)
          ) {
            "Existing sidecar does not belong to this labeled output"
          }
          require(winner.hasEncryptedDek()) { "Existing sidecar has no encrypted DEK" }
          require(winner.interval.hasStartTime() && winner.interval.hasEndTime()) {
            "Existing sidecar has no complete interval"
          }
          val start = Timestamps.checkValid(winner.interval.startTime)
          val end = Timestamps.checkValid(winner.interval.endTime)
          require(
            Timestamps.compare(start, end) < 0 &&
              Instant.ofEpochSecond(start.seconds, start.nanos.toLong())
                .atZone(ZoneOffset.UTC)
                .toLocalDate() == fileMetadata.eventDate
          ) {
            "Existing sidecar interval does not match this labeled output"
          }
          require(winner.eventGroupReferenceId.isNotEmpty() || winner.entityKeysCount > 0) {
            "Existing sidecar has no event selector"
          }
          val groups = winner.entityKeysList
          require(
            groups.map { it.entityType }.distinct().size == groups.size &&
              groups.all { group ->
                group.entityType.isNotBlank() &&
                  group.entityIdsCount > 0 &&
                  group.entityIdsList.all { it.isNotBlank() } &&
                  group.entityIdsList.distinct().size == group.entityIdsCount
              }
          ) {
            "Existing sidecar has invalid entity keys"
          }
          val location = SelectedStorageClient.parseBlobUri(winner.blobUri)
          val client =
            EncryptedStorage.buildEncryptedMesosStorageClient(
              storageClientFactory(winner.blobUri),
              encryptKmsClient,
              winner.encryptedDek.kekUri,
              winner.encryptedDek,
            )
          val blob =
            checkNotNull(client.getBlob(location.key)) { "Existing sidecar data is missing" }
          // The sidecar is published only after its immutable data write succeeds. Revalidate
          // metadata, key and exact object existence without scanning the winning payload.
          check(blob.size > 0L) { "Existing sidecar data is empty" }
          publicationObserver(
            LabeledOutputPublication(
              LabeledOutputPublication.Type.METADATA_SIDECAR,
              metadataUri,
              key.modelLine,
              "already_completed",
            )
          )
          return
        }
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        publicationObserver(
          LabeledOutputPublication(
            LabeledOutputPublication.Type.METADATA_SIDECAR,
            metadataUri,
            key.modelLine,
            "failed",
            e,
          )
        )
        throw e
      }
      val randomReferenceIdCount = randomReferenceIdImpressions.get()
      if (randomReferenceIdCount != 0L) {
        metrics.randomReferenceIdImpressionsCounter.add(
          randomReferenceIdCount,
          labelAttributes(key.modelLine),
        )
      }
      publicationObserver(
        LabeledOutputPublication(
          LabeledOutputPublication.Type.METADATA_SIDECAR,
          metadataUri,
          key.modelLine,
          "written",
        )
      )
    }
  }

  private fun labelAttributes(modelLine: String): Attributes =
    Attributes.of(
      VidLabelerMetrics.DATA_PROVIDER_KEY,
      dataProvider,
      VidLabelerMetrics.MODEL_LINE_KEY,
      modelLine,
    )

  private fun dropAttributes(modelLine: String, reason: String): Attributes =
    Attributes.builder()
      .put(VidLabelerMetrics.DATA_PROVIDER_KEY, dataProvider)
      .put(VidLabelerMetrics.MODEL_LINE_KEY, modelLine)
      .put(VidLabelerMetrics.DROP_REASON_KEY, reason)
      .build()

  companion object {
    init {
      // The DEK template is a StreamingAead key, so the streaming key managers must be registered
      // before the DEK is generated; AeadConfig covers the KEK unwrap. Registering in the companion
      // init guarantees this runs on class-load, ahead of any DEK generation.
      AeadConfig.register()
      StreamingAeadConfig.register()
    }

    private val logger = Logger.getLogger(BaseVidLabelingSink::class.java.name)

    /**
     * Default permit count for the per-WorkItem [encryptionKeySemaphore]: the maximum number of
     * output-group DEKs wrapped against a `DataProvider`'s KEK concurrently across all of a
     * WorkItem's files. Sized to comfortably stay under Cloud KMS per-project request quotas while
     * keeping key setup off the critical path. Mirrors
     * `MemoizedRankIndex.DEFAULT_READER_PARALLELISM` on the read side.
     */
    const val DEFAULT_ENCRYPTION_KEY_PARALLELISM = 16
    private const val TINK_KEY_TEMPLATE = "AES128_GCM_HKDF_1MB"
    private const val TINK_KEYSET_TYPE_URL = "type.googleapis.com/google.crypto.tink.Keyset"

    /**
     * Bounded capacity of each output group's writer channel. Caps in-flight labeled records per
     * group so the heap stays bounded (capacity × groups × record size) while still decoupling the
     * concurrent labeling producers from the single I/O-bound writer.
     */
    private const val WRITER_CHANNEL_CAPACITY = 256
  }
}

/**
 * Memoized-path sink: typed to [ParquetDigestedEvent], so every event carries its user-ID
 * [org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest] (null when the impression has
 * no user ID). A hash-only event can never reach this sink.
 */
class MemoizedVidLabelingSink(
  inputBlobUri: String,
  modelLineContexts: List<ModelLineContext>,
  impressionConverter: ImpressionConverter,
  fileMetadata: RawImpressionFileMetadata,
  encryptKmsClient: KmsClient,
  encryptKekUri: String,
  outputStorageParams: VidLabelerParams.StorageParams,
  storageConfig: StorageConfig,
  dataProvider: String,
  metrics: VidLabelerMetrics,
  encryptionKeySemaphore: Semaphore,
  publicationObserver: (LabeledOutputPublication) -> Unit = {},
  storageClientFactory: (String) -> ConditionalOperationStorageClient = { uri ->
    SelectedStorageClient(
      SelectedStorageClient.parseBlobUri(uri),
      storageConfig.rootDirectory,
      storageConfig.projectId,
    )
  },
) :
  BaseVidLabelingSink<ParquetDigestedEvent>(
    inputBlobUri,
    modelLineContexts,
    impressionConverter,
    fileMetadata,
    encryptKmsClient,
    encryptKekUri,
    outputStorageParams,
    storageConfig,
    dataProvider,
    metrics,
    encryptionKeySemaphore,
    publicationObserver,
    storageClientFactory,
  ) {
  override fun resolveLabelerInput(
    event: ParquetDigestedEvent,
    converted: ConvertedImpression,
    context: ModelLineContext,
  ): LabelerInput {
    // Append the impression's pre-computed rank(s) (keyed by its user-ID digest) directly onto the
    // LabelerInput builder so the model's RankedPopulationNode leaf derives a collision-free VID
    // via Feistel. All matching per-subpool ranks are attached (a fingerprint can route to several
    // subpools across impressions); the leaf selects the one matching its own pool_offset. No match
    // (overflow / unseen) leaves the input untouched and the leaf falls back to hashing; an
    // impression without a user ID, or a model line with no rank index, falls back too.
    // TODO(world-federation-of-advertisers/cross-media-measurement#4073): Once
    // virtual-people-common#75 (memoized_rank_fallback signal) and virtual-people-core-serving#89
    // (RankedPopulationNode hash fallback) are merged, count
    // VirtualPersonActivity.memoized_rank_fallback across output.peopleList (coviewing-safe) into a
    // per-(dataProvider, modelLine) counter to surface silent degradation to hash-based VID
    // assignment when subpools saturate.
    val rankIndex = context.rankIndex ?: return converted.labelerInput
    val digest = event.digest ?: return converted.labelerInput
    val builder = converted.labelerInput.toBuilder()
    return if (rankIndex.appendRankAssignments(digest, builder) == 0) {
      converted.labelerInput
    } else {
      builder.build()
    }
  }
}

/**
 * Non-memoized (hash-only) sink: typed to [ParquetUndigestedEvent]. The per-row SHA-256 was skipped
 * upstream, no rank lookup happens, and the digest is never read.
 */
class PlainVidLabelingSink(
  inputBlobUri: String,
  modelLineContexts: List<ModelLineContext>,
  impressionConverter: ImpressionConverter,
  fileMetadata: RawImpressionFileMetadata,
  encryptKmsClient: KmsClient,
  encryptKekUri: String,
  outputStorageParams: VidLabelerParams.StorageParams,
  storageConfig: StorageConfig,
  dataProvider: String,
  metrics: VidLabelerMetrics,
  encryptionKeySemaphore: Semaphore,
  publicationObserver: (LabeledOutputPublication) -> Unit = {},
  storageClientFactory: (String) -> ConditionalOperationStorageClient = { uri ->
    SelectedStorageClient(
      SelectedStorageClient.parseBlobUri(uri),
      storageConfig.rootDirectory,
      storageConfig.projectId,
    )
  },
) :
  BaseVidLabelingSink<ParquetUndigestedEvent>(
    inputBlobUri,
    modelLineContexts,
    impressionConverter,
    fileMetadata,
    encryptKmsClient,
    encryptKekUri,
    outputStorageParams,
    storageConfig,
    dataProvider,
    metrics,
    encryptionKeySemaphore,
    publicationObserver,
    storageClientFactory,
  ) {
  override fun resolveLabelerInput(
    event: ParquetUndigestedEvent,
    converted: ConvertedImpression,
    context: ModelLineContext,
  ): LabelerInput = converted.labelerInput
}

/**
 * Builds a per-file [BaseVidLabelingSink] for event type [E]: `::MemoizedVidLabelingSink` for the
 * memoized path, `::PlainVidLabelingSink` for the hash-only path. Lets [VidLabeler] stay generic in
 * the event type while the concrete sink — and its compile-time digest guarantee — is chosen by the
 * caller.
 */
typealias VidLabelingSinkFactory<E> =
  (
    inputBlobUri: String,
    modelLineContexts: List<ModelLineContext>,
    impressionConverter: ImpressionConverter,
    fileMetadata: RawImpressionFileMetadata,
    encryptKmsClient: KmsClient,
    encryptKekUri: String,
    outputStorageParams: VidLabelerParams.StorageParams,
    storageConfig: StorageConfig,
    dataProvider: String,
    metrics: VidLabelerMetrics,
    encryptionKeySemaphore: Semaphore,
  ) -> RawImpressionSource.BlobSink<E>

/**
 * A model line resolved to everything [VidLabelingSink] needs to label with it.
 *
 * @property modelLine model line resource name.
 * @property activeWindow the model line's active interval, for event-time filtering.
 * @property assigner the [VidAssigner] bound to this model line's compiled model.
 * @property config the model line's field-mapping configuration.
 * @property rankIndex the memoized rank index for this model line, or `null` for the non-memoized
 *   (hash-only) path.
 */
data class ModelLineContext(
  val modelLine: String,
  val activeWindow: ActiveWindow,
  val assigner: VidAssigner,
  val config: VidLabelerParams.ModelLineConfig,
  val rankIndex: MemoizedRankIndex? = null,
)

/**
 * Identifies one labeled-output blob within an input file: one blob per model line. Writers group
 * by model line and carry the per-blob entity-key union on `BlobDetails.entity_keys`.
 */
private data class OutputGroupKey(val modelLine: String)

/**
 * Fills missing identities only when their Parquet source columns allow NULL. The deletion worker
 * makes required identity columns nullable before clearing them. A blank in a required source
 * column therefore keeps its original meaning. Replacements exist only on the transient model
 * input; population attributes, event identity, and entity keys are independent of replacement.
 */
private class ReferenceIdFallback(
  mappings: List<LabelerInputFieldMapping>,
  nullableColumns: Set<String>,
) {
  private data class Slot(
    val field: FieldDescriptor,
    val replaceId: Boolean,
    val replaceFingerprint: Boolean,
  )

  private val slots: List<Slot> = buildSlots(mappings, nullableColumns)

  private fun buildSlots(
    mappings: List<LabelerInputFieldMapping>,
    nullableColumns: Set<String>,
  ): List<Slot> {
    val byPath = mappings.associateBy { it.fieldPath }
    return ProfileInfo.getDescriptor().fields.mapNotNull { field ->
      if (
        field.type != FieldDescriptor.Type.MESSAGE ||
          field.isRepeated ||
          field.messageType != UserInfo.getDescriptor()
      ) {
        return@mapNotNull null
      }
      val prefix = "profile_info.${field.name}."
      val id = byPath[prefix + "user_id"]
      val fingerprint = byPath[prefix + "user_id_fingerprint"]
      if (id == null && fingerprint == null) return@mapNotNull null
      Slot(
        field,
        id?.hasOnlyNullableSources(nullableColumns) == true,
        fingerprint?.hasOnlyNullableSources(nullableColumns) == true,
      )
    }
  }

  private fun LabelerInputFieldMapping.hasOnlyNullableSources(
    nullableColumns: Set<String>
  ): Boolean =
    when (sourceCase) {
      LabelerInputFieldMapping.SourceCase.SCALAR -> scalar.column in nullableColumns
      LabelerInputFieldMapping.SourceCase.COMPOSITE_IDENTITY ->
        compositeIdentity.columnsCount > 0 &&
          compositeIdentity.columnsList.all { it in nullableColumns }
      else -> false
    }

  /** Fills eligible identity slots only when the impression has no usable mapped identity. */
  fun replaceMissingIds(input: LabelerInput): LabelerInput? {
    if (slots.any { slot -> (input.profileInfo.getField(slot.field) as UserInfo).hasIdentity() }) {
      return null
    }
    var replacement: LabelerInput.Builder? = null
    for (slot in slots) {
      if (!slot.replaceId && !slot.replaceFingerprint) continue
      val userInfo = input.profileInfo.getField(slot.field) as UserInfo
      val userInfoBuilder = userInfo.toBuilder()
      // Serving derives a fingerprint from the synthetic string when both fields are mapped.
      if (slot.replaceId) {
        userInfoBuilder.userId = ENCODER.encodeToString(ByteArray(16).also(RANDOM::nextBytes))
        userInfoBuilder.clearUserIdFingerprint()
      } else {
        userInfoBuilder.userIdFingerprint = generateSequence(RANDOM::nextLong).first { it != 0L }
      }
      val builder =
        replacement ?: input.toBuilder().clearRankAssignments().also { replacement = it }
      builder.profileInfoBuilder.setField(slot.field, userInfoBuilder.build())
    }
    return replacement?.build()
  }

  // A present fingerprint is a real identity even if its numeric value is zero.
  private fun UserInfo.hasIdentity() = userId.isNotEmpty() || hasUserIdFingerprint()

  private companion object {
    val RANDOM = SecureRandom()
    val ENCODER = Base64.getUrlEncoder().withoutPadding()
  }
}
