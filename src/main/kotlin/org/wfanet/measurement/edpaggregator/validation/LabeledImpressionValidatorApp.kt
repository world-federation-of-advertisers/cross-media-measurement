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

package org.wfanet.measurement.edpaggregator.validation

import com.google.api.client.http.HttpResponseException
import com.google.api.gax.rpc.InvalidArgumentException
import com.google.crypto.tink.KeyStatus
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.proto.EncryptedKeyset
import com.google.crypto.tink.streamingaead.AesCtrHmacStreamingParameters
import com.google.crypto.tink.streamingaead.AesGcmHkdfStreamingParameters
import com.google.crypto.tink.streamingaead.StreamingAeadParameters
import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.protobuf.InvalidProtocolBufferException
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.Meter
import io.opentelemetry.api.trace.Span
import java.io.IOException
import java.io.UncheckedIOException
import java.security.GeneralSecurityException
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.logging.Logger
import javax.crypto.AEADBadTagException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.flow
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.common.crypto.tink.AeadStorageClient
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig.ExternalLabeledValidation.ModelBinding
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.dataavailability.CapturedBlob
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilityBlobs
import org.wfanet.measurement.edpaggregator.dataavailability.ExternalDataAvailabilitySnapshotChangedException
import org.wfanet.measurement.edpaggregator.dataavailability.ExternalLabeledUploadSnapshot
import org.wfanet.measurement.edpaggregator.dataavailability.ExternalLabeledUploadValidation
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceAttributes
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ValidateLabeledImpressionsParams
import org.wfanet.measurement.edpaggregator.v1alpha.externalDataAvailabilitySyncParams
import org.wfanet.measurement.edpaggregator.vidlabeling.DataAvailabilitySyncWorkItems
import org.wfanet.measurement.edpaggregator.vidlabeling.WorkItemIds
import org.wfanet.measurement.internal.edpaggregator.LabeledUploadValidation
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.createWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient
import software.amazon.awssdk.services.kms.model.IncorrectKeyException
import software.amazon.awssdk.services.kms.model.InvalidCiphertextException

/** Processes one finalized direct upload inside the validation TEE. */
class LabeledImpressionValidatorApp(
  private val providers: Map<String, Provider>,
  private val loadModel: suspend (ModelBinding) -> LabeledImpressionFileValidator.Model,
  private val readRecords: suspend (Provider, CapturedBlob, BlobDetails) -> Flow<ByteString> =
    ::readEncryptedRecords,
  private val ensureSync: suspend (CreateWorkItemRequest) -> Unit,
  meter: Meter,
) {
  data class ModelLineSource(
    val bucket: String,
    val root: String,
    val storage: ConditionalOperationStorageClient,
  )

  class Provider(
    val bucket: String,
    val root: String,
    val storage: ConditionalOperationStorageClient,
    val validation: ExternalLabeledUploadValidation,
    val kms: KmsClient,
    val scheme: String = "gs",
    private val modelLineSources: Map<String, ModelLineSource?> = emptyMap(),
    val qualityBaseline: (String, ModelBinding) -> LabeledImpressionQuality.Baseline? = { _, _ ->
      null
    },
  ) {
    fun forModelLine(modelLine: String): Provider {
      if (modelLine !in modelLineSources) return this
      val source =
        requireNotNull(modelLineSources.getValue(modelLine)) {
          "Model line has a configured managed source"
        }
      return Provider(
        source.bucket,
        source.root,
        source.storage,
        validation,
        kms,
        scheme,
        qualityBaseline = qualityBaseline,
      )
    }
  }

  private val outcomes = meter.counterBuilder("edpa.labeled_upload.validation.outcomes").build()
  private val elapsed =
    meter.histogramBuilder("edpa.labeled_upload.validation.seconds").setUnit("s").build()
  private val impressions =
    meter.counterBuilder("edpa.labeled_upload.validation.impressions").build()
  private val bytes =
    meter.counterBuilder("edpa.labeled_upload.validation.bytes").setUnit("By").build()

  suspend fun process(message: WorkItem.WorkItemParams, traceContext: Map<String, String>) {
    val dataProvider =
      message.appParams.unpack(ValidateLabeledImpressionsParams::class.java).dataProvider
    requireNotNull(DataProviderKey.fromName(dataProvider))
    val configuredProvider = providers.getValue(dataProvider)
    val source = message.dataPathParams
    require(source.generation > 0 && source.hasCreateTime()) {
      "Finalization lacks source identity"
    }
    val uri = SelectedStorageClient.parseBlobUri(source.dataPath)
    val modelLine = configuredProvider.validation.modelLineFor(uri.key)
    val provider = configuredProvider.forModelLine(modelLine)
    require(uri.scheme == provider.scheme && uri.bucket == provider.bucket) {
      "Unexpected finalization bucket"
    }
    val root = if (provider.root.isEmpty()) "model-line/" else "${provider.root}/model-line/"
    require(uri.key.startsWith(root)) { "Unexpected finalization prefix" }
    val parts = uri.key.removePrefix(root).split('/')
    require(parts.size == 3 && parts.first().isNotBlank() && parts.last() == "done") {
      "Unexpected finalization object"
    }
    val date = LocalDate.parse(parts[1])
    val started = System.nanoTime()
    var attemptOutcome = "retry"
    try {
      val snapshot =
        ExternalLabeledUploadSnapshot.capture(
          provider.storage,
          uri.key,
          source.generation,
          source.createTime.toInstant(),
        )
      val binding = provider.validation.modelBinding(modelLine)
      val existing = provider.validation.getResult(source.dataPath, snapshot, binding)
      if (existing != null) {
        attemptOutcome = "reused"
        if (existing.outcome == LabeledUploadValidation.Outcome.PASSED) {
          ensureSync(syncRequest(dataProvider, source, traceContext))
        }
        return
      }
      val quality = LabeledImpressionQuality(provider.qualityBaseline(modelLine, binding))
      var rows = 0L
      var size = 0L
      var offendingObject: CapturedBlob? = null
      try {
        var model: LabeledImpressionFileValidator.Model? = null
        shards(snapshot, provider.scheme, provider.bucket, modelLine, date) { offendingObject = it }
          .collect { (blob, details, keys) ->
            val shardModel = model ?: loadModel(binding).also { model = it }
            offendingObject = blob
            val summary =
              LabeledImpressionFileValidator.validateRecords(
                readRecords(provider, blob, details),
                details,
                keys,
                shardModel,
              ) {
                quality.add(it.vid)
              }
            rows += summary.impressionCount
            size += blob.blob.size
            offendingObject = null
          }
      } catch (e: LabeledImpressionDataException) {
        provider.validation.recordRejection(
          source.dataPath,
          snapshot,
          e.reason,
          e.field,
          binding,
          offendingObject,
        )
        attemptOutcome = "rejected"
        recordOutcome(attemptOutcome, e.reason)
        val uploadHash = VidLabelingTraceAttributes.gcsObjectPathHash(source.dataPath)
        val shardHash =
          offendingObject?.let { VidLabelingTraceAttributes.gcsObjectPathHash(it.blob.blobKey) }
        logger.warning(
          "Direct labeled upload rejected: upload=$uploadHash, generation=${source.generation}, " +
            "shard=${shardHash.orEmpty()}, reason=${e.reason}, field=${e.field.orEmpty()}"
        )
        return
      }
      provider.validation.recordPass(source.dataPath, snapshot, binding)
      impressions.add(rows)
      bytes.add(size)
      val anomalies = quality.compare()
      if (anomalies.concentration) recordOutcome("quality_signal", "vid_concentration")
      if (anomalies.shift) recordOutcome("quality_signal", "vid_range_shift")
      Span.current().setAttribute("edpa.labeled_upload.bytes", size)
      Span.current().setAttribute("edpa.labeled_upload.impressions", rows)
      attemptOutcome = if (rows == 0L) "passed_empty" else "passed"
      recordOutcome(attemptOutcome)
      ensureSync(syncRequest(dataProvider, source, traceContext))
    } catch (_: ExternalDataAvailabilitySnapshotChangedException) {
      // A later finalization must validate the replacement. This attempt cannot certify it.
      attemptOutcome = "superseded"
      recordOutcome(attemptOutcome)
    } finally {
      elapsed.record((System.nanoTime() - started) / 1e9, Attributes.of(OUTCOME, attemptOutcome))
    }
  }

  private fun recordOutcome(outcome: String, reason: String = "") {
    val labels = Attributes.builder().put(OUTCOME, outcome)
    if (reason.isNotEmpty()) labels.put("reason", reason)
    outcomes.add(1, labels.build())
    Span.current().addEvent("edpa.labeled_upload.validation", labels.build())
  }

  private data class Shard(
    val data: CapturedBlob,
    val details: BlobDetails,
    val keys: Set<LabeledImpressionFileValidator.EntityKey>,
  )

  /**
   * Pairs and validates sidecars one at a time, retaining only their object keys for completeness.
   */
  private fun shards(
    snapshot: ExternalLabeledUploadSnapshot,
    scheme: String,
    bucket: String,
    modelLine: String,
    date: LocalDate,
    onSidecarOrUnpairedObject: (CapturedBlob) -> Unit,
  ): Flow<Shard> = flow {
    val metadataKeys = snapshot.metadataBlobs.mapTo(mutableSetOf()) { it.blob.blobKey }
    val used = mutableSetOf<String>()
    val start = date.atStartOfDay().toInstant(ZoneOffset.UTC)
    val end = date.plusDays(1).atStartOfDay().toInstant(ZoneOffset.UTC)
    for (metadata in snapshot.metadataBlobs.sortedBy { it.blob.blobKey }) {
      onSidecarOrUnpairedObject(metadata)
      checkUpload(metadata.blob.size in 1..MAX_SIDECAR_BYTES, "invalid_sidecar_size")
      val details =
        LabeledImpressionFileValidator.parseMetadata(
          metadata.blob.read().flatten(),
          metadata.blob.blobKey,
        )
      val keys = LabeledImpressionFileValidator.validateMetadata(details, strict = true)
      checkUpload(details.modelLine == modelLine, "sidecar_model_line_mismatch")
      checkUpload(
        details.interval.startTime.toInstant() >= start &&
          details.interval.endTime.toInstant() <= end,
        "sidecar_date_mismatch",
      )
      val dataUri =
        try {
          SelectedStorageClient.parseBlobUri(details.blobUri)
        } catch (_: IllegalArgumentException) {
          throw LabeledImpressionDataException("invalid_data_uri")
        }
      checkUpload(dataUri.scheme == scheme && dataUri.bucket == bucket, "invalid_data_bucket")
      checkUpload(
        dataUri.key !in metadataKeys && !DataAvailabilityBlobs.isDoneBlob(dataUri.key),
        "invalid_data_object",
      )
      checkUpload(used.add(dataUri.key), "duplicate_sidecar")
      val data =
        snapshot.getReferencedBlob(dataUri.key)
          ?: throw LabeledImpressionDataException("missing_data_object")
      checkUpload(!DataAvailabilityBlobs.isMetadataBlob(data.blob), "invalid_data_object")
      emit(Shard(data, details, keys))
    }
    val unpaired =
      snapshot.listedBlobs
        .filterNot {
          DataAvailabilityBlobs.isDoneBlob(it.blobKey) ||
            it.blobKey in metadataKeys ||
            it.blobKey in used
        }
        .minByOrNull { it.blobKey }
    if (unpaired != null) {
      onSidecarOrUnpairedObject(checkNotNull(snapshot.getReferencedBlob(unpaired.blobKey)))
      throw LabeledImpressionDataException("missing_sidecar")
    }
  }

  companion object {
    private val logger = Logger.getLogger(LabeledImpressionValidatorApp::class.java.name)
    private val OUTCOME = AttributeKey.stringKey("outcome")
    private const val MAX_SIDECAR_BYTES = 16L * 1024 * 1024
    private const val MAX_STREAMING_SEGMENT_BYTES = 8 * 1024 * 1024
    internal const val MAX_SINGLE_SHOT_BYTES = 256L * 1024 * 1024

    internal suspend fun readEncryptedRecords(
      provider: Provider,
      captured: CapturedBlob,
      details: BlobDetails,
    ): Flow<ByteString> {
      // Reads and AAD use the exact listed generation, even if the current object is replaced.
      val storage =
        object : ConditionalOperationStorageClient by provider.storage {
          override suspend fun getBlob(blobKey: String): StorageClient.Blob? =
            captured.blob
              .takeIf { blobKey == it.blobKey }
              ?.let { pinned ->
                object : StorageClient.Blob by pinned {
                  override fun read(): Flow<ByteString> =
                    pinned.read().catch { error ->
                      if (error is IOException) throw UncheckedIOException(error)
                      throw error
                    }
                }
              }
        }
      val dek = details.encryptedDek
      checkUpload(
        dek.kekUri.isNotBlank() && !dek.ciphertext.isEmpty && provider.kms.doesSupport(dek.kekUri),
        "invalid_wrapped_key",
      )
      if (dek.protobufFormat == EncryptedDek.ProtobufFormat.BINARY) {
        // Malformed wrappers are permanent input failures. KMS access failures still retry.
        val keyset =
          try {
            EncryptedKeyset.parseFrom(dek.ciphertext)
          } catch (_: InvalidProtocolBufferException) {
            throw LabeledImpressionDataException("invalid_wrapped_key")
          }
        checkUpload(!keyset.encryptedKeyset.isEmpty, "invalid_wrapped_key")
      }
      val encrypted =
        try {
          EncryptedStorage.buildEnvelopeStorageClient(
            storage,
            provider.kms,
            dek.kekUri,
            dek,
            ::validateSegments,
          )
        } catch (e: LabeledImpressionDataException) {
          throw e
        } catch (_: IllegalArgumentException) {
          throw LabeledImpressionDataException("invalid_wrapped_key")
        } catch (_: InvalidProtocolBufferException) {
          throw LabeledImpressionDataException("invalid_wrapped_key")
        } catch (error: GeneralSecurityException) {
          // Only explicit ciphertext/argument failures are permanent. Unavailable keys,
          // credential/policy errors, and transport failures must stay retryable.
          if (
            generateSequence<Throwable>(error) { it.cause }
              .any {
                it is AEADBadTagException ||
                  it is InvalidCiphertextException ||
                  it is IncorrectKeyException ||
                  it is InvalidArgumentException ||
                  (it is HttpResponseException &&
                    it.statusCode == 400 &&
                    // Only JSON responses from the generated KMS client; a token exchange
                    // can return a generic HTTP 400 and must remain retryable.
                    it.javaClass.name ==
                      "com.google.api.client.googleapis.json.GoogleJsonResponseException")
              }
          ) {
            throw LabeledImpressionDataException("invalid_wrapped_key")
          }
          throw error
        }
      checkUpload(
        encrypted !is AeadStorageClient || captured.blob.size in 1..MAX_SINGLE_SHOT_BYTES,
        "single_shot_shard_too_large",
      )
      val decrypted =
        encrypted.getBlob(captured.blob.blobKey)
          ?: throw ExternalDataAvailabilitySnapshotChangedException()
      return LabeledImpressionFileValidator.readRecords(
        decrypted.read().catch { error ->
          if (error is GeneralSecurityException || error is IOException) {
            throw LabeledImpressionDataException("invalid_ciphertext")
          }
          throw error
        }
      )
    }

    private fun validateSegments(keyset: KeysetHandle) {
      for (i in 0 until keyset.size()) {
        val entry = keyset.getAt(i)
        if (entry.status != KeyStatus.ENABLED) continue
        val parameters = entry.key.parameters
        val segmentBytes =
          when (parameters) {
            is AesGcmHkdfStreamingParameters -> parameters.ciphertextSegmentSizeBytes
            is AesCtrHmacStreamingParameters -> parameters.ciphertextSegmentSizeBytes
            is StreamingAeadParameters ->
              throw LabeledImpressionDataException("unsupported_streaming_key")
            else -> continue
          }
        checkUpload(segmentBytes <= MAX_STREAMING_SEGMENT_BYTES, "streaming_segment_too_large")
      }
    }

    private fun checkUpload(condition: Boolean, reason: String) {
      if (!condition) throw LabeledImpressionDataException(reason)
    }

    internal fun syncRequest(
      dataProvider: String,
      source: WorkItem.WorkItemParams.DataPathParams,
      traceContext: Map<String, String>,
    ): CreateWorkItemRequest = createWorkItemRequest {
      workItemId =
        WorkItemIds.forDataAvailabilitySync(
          VidLabelingTraceAttributes.gcsObjectPathHash(source.dataPath),
          source.generation,
        )
      workItem = workItem {
        queue = DataAvailabilitySyncWorkItems.QUEUE
        serializationKey = "data-availability:$dataProvider"
        workItemParams =
          Any.pack(
            workItemParams {
              appParams =
                Any.pack(externalDataAvailabilitySyncParams { this.dataProvider = dataProvider })
              dataPathParams = source
              this.traceContext.putAll(traceContext)
            }
          )
      }
    }

    suspend fun ensureWorkItem(
      request: CreateWorkItemRequest,
      create: suspend (CreateWorkItemRequest) -> WorkItem,
      get: suspend (String) -> WorkItem,
    ) {
      try {
        create(request)
      } catch (e: StatusException) {
        if (e.status.code != Status.Code.ALREADY_EXISTS) throw e
        val existing = get("workItems/${request.workItemId}")
        val params = existing.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
        val expected = request.workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
        check(
          existing.queue == request.workItem.queue &&
            existing.serializationKey == request.workItem.serializationKey &&
            params.dataPathParams == expected.dataPathParams &&
            params.appParams == expected.appParams
        ) {
          "Existing synchronization WorkItem has different source identity"
        }
      }
    }
  }
}
