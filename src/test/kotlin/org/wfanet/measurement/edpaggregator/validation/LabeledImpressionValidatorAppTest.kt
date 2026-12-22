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

import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.type.Interval
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.OpenTelemetry
import java.security.GeneralSecurityException
import java.time.Instant
import javax.crypto.AEADBadTagException
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.event_templates.testing.VersionedCommon
import org.wfanet.measurement.api.v2alpha.event_templates.testing.VersionedEvent
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig.ExternalLabeledValidation.ModelBinding
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.dataavailability.CapturedBlob
import org.wfanet.measurement.edpaggregator.dataavailability.ExternalLabeledUploadSnapshot
import org.wfanet.measurement.edpaggregator.dataavailability.ExternalLabeledUploadValidation
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.validateLabeledImpressionsParams
import org.wfanet.measurement.internal.edpaggregator.LabeledUploadValidation
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.WorkItemParamsKt.dataPathParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

class LabeledImpressionValidatorAppTest {
  private val source = InMemoryStorageClient()
  private val results = InMemoryStorageClient()
  private val binding =
    ModelBinding.newBuilder()
      .setPopulationSpecUri("gs://operator/population")
      .setPopulationSpecGeneration(1)
      .setEventDescriptorUri("gs://operator/descriptor")
      .setEventDescriptorGeneration(1)
      .setEventType(VersionedEvent.getDescriptor().fullName)
      .setEventTemplateVersion(3)
      .build()
  private val proof =
    ExternalLabeledUploadValidation(PROVIDER, results, "validation", mapOf(MODEL_LINE to binding))
  private val kms =
    FakeKmsClient().also {
      it.setAead(
        KEK,
        KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
          .getPrimitive(RegistryConfiguration.get(), Aead::class.java),
      )
    }
  private val provider =
    LabeledImpressionValidatorApp.Provider("input", "uploads", source, proof, kms)
  private val common =
    VersionedCommon.newBuilder()
      .setOriginal(VersionedCommon.Segment.SEGMENT_A)
      .setLater(VersionedCommon.Segment.SEGMENT_B)
      .build()
  private val population =
    PopulationSpec.newBuilder()
      .addSubpopulations(
        PopulationSpec.SubPopulation.newBuilder()
          .addVidRanges(PopulationSpec.VidRange.newBuilder().setStartVid(1).setEndVidInclusive(2))
          .addAttributes(Any.pack(common))
      )
      .build()

  private fun app(
    providerOverride: LabeledImpressionValidatorApp.Provider = provider,
    read:
      suspend (LabeledImpressionValidatorApp.Provider, CapturedBlob, BlobDetails) -> Flow<
          ByteString
        > =
      LabeledImpressionValidatorApp.Companion::readEncryptedRecords,
    ensure: suspend (CreateWorkItemRequest) -> Unit,
  ) =
    LabeledImpressionValidatorApp(
      providers = mapOf(PROVIDER to providerOverride),
      readRecords = read,
      loadModel = {
        LabeledImpressionFileValidator.Model(VersionedEvent.getDescriptor(), population, 3)
      },
      ensureSync = ensure,
      meter = OpenTelemetry.noop().getMeter("test"),
    )

  @Test
  fun `wrong demographic in last shard blocks sync and corrected revision succeeds`() =
    runBlocking {
      writeShard("first", common)
      writeShard("second", common.toBuilder().setLater(VersionedCommon.Segment.SEGMENT_A).build())
      val first = finalize(1)
      val enqueued = mutableListOf<CreateWorkItemRequest>()
      val app = app { enqueued.add(it) }

      app.process(first, emptyMap())

      assertThat(enqueued).isEmpty()
      val snapshot =
        ExternalLabeledUploadSnapshot.capture(
          source,
          DONE,
          1,
          checkNotNull(source.getBlob(DONE)).createTime,
        )
      val result = proof.getResult(MARKER, snapshot)
      assertThat(result?.outcome).isEqualTo(LabeledUploadValidation.Outcome.REJECTED)
      assertThat(result?.rejectionField).isEqualTo("versioned_common.later")
      assertThat(result?.rejectedObjectKey).isEqualTo("$ROOT/second.recordio")
      assertThat(result?.rejectedObjectGeneration).isEqualTo(1L)
      app.process(first, emptyMap())
      assertThat(enqueued).isEmpty()

      writeShard("second", common)
      val corrected = finalize(2)
      app.process(corrected, mapOf("traceparent" to "test"))
      assertThat(enqueued).hasSize(1)
      val request =
        enqueued.single().workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
      assertThat(request.dataPathParams.generation).isEqualTo(2)
      assertThat(request.traceContextMap).containsEntry("traceparent", "test")
    }

  @Test
  fun `redelivery validates the same marker under a new model and reuses that verdict`() =
    runBlocking {
      var trustedBinding = binding
      val guard =
        ExternalLabeledUploadValidation(
          PROVIDER,
          results,
          "validation",
          mapOf(MODEL_LINE to binding),
        ) { _, _ ->
          trustedBinding
        }
      val provider = LabeledImpressionValidatorApp.Provider("input", "uploads", source, guard, kms)
      val requests = mutableListOf<CreateWorkItemRequest>()
      var reads = 0
      val app =
        app(
          providerOverride = provider,
          read = { p, objectVersion, details ->
            ++reads
            LabeledImpressionValidatorApp.readEncryptedRecords(p, objectVersion, details)
          },
        ) { request ->
          LabeledImpressionValidatorApp.ensureWorkItem(
            request,
            create = {
              if (requests.isNotEmpty()) throw Status.ALREADY_EXISTS.asException()
              requests += it
              it.workItem
            },
            get = { requests.single().workItem },
          )
        }
      writeShard("data", common)
      val marker = finalize(1)
      app.process(marker, emptyMap())
      assertThat(requests).hasSize(1)
      assertThat(reads).isEqualTo(1)

      // Reuse the same payload schema with a new Population Spec object generation.
      trustedBinding = binding.toBuilder().setPopulationSpecGeneration(2).build()
      app.process(marker, emptyMap())
      assertThat(requests).hasSize(1)
      assertThat(reads).isEqualTo(2)
      assertThat(results.contents).hasSize(2)

      app.process(marker, emptyMap())
      assertThat(requests).hasSize(1)
      assertThat(reads).isEqualTo(2)
      assertThat(results.contents).hasSize(2)
    }

  @Test
  fun `sync enqueue failure reuses durable pass without decrypting the shard again`() =
    runBlocking {
      writeShard("data", common)
      val message = finalize(1)
      val creates = mutableListOf<CreateWorkItemRequest>()
      var existing: WorkItem? = null
      var opened = 0
      val validator =
        app(
          read = { provider, blob, sidecar ->
            opened++
            LabeledImpressionValidatorApp.readEncryptedRecords(provider, blob, sidecar)
          }
        ) { request ->
          LabeledImpressionValidatorApp.ensureWorkItem(
            request,
            create = {
              creates.add(it)
              if (existing != null) throw Status.ALREADY_EXISTS.asException()
              existing = it.workItem
              // The caller did not receive the create response.
              throw Status.UNAVAILABLE.asException()
            },
            get = { checkNotNull(existing) },
          )
        }

      assertFailsWith<StatusException> { validator.process(message, emptyMap()) }
      validator.process(message, mapOf("traceparent" to "retry"))
      assertThat(creates.map { it.workItemId }.distinct()).hasSize(1)
      assertThat(results.contents).hasSize(1)
      assertThat(opened).isEqualTo(1)
    }

  @Test
  fun `configured external model source validates only the override bucket and path`() =
    runBlocking {
      val overrideStorage = InMemoryStorageClient()
      val bucket = "other-bucket"
      val path = "alternative"
      val root = "$path/model-line/line/2027-03-15"
      val markerUri = "gs://$bucket/$root/done"
      writeShard("data", common, storage = overrideStorage, bucket = bucket, root = root)
      val overrideProvider =
        LabeledImpressionValidatorApp.Provider(
          "input",
          "uploads",
          source,
          proof,
          kms,
          modelLineSources =
            mapOf(
              MODEL_LINE to
                LabeledImpressionValidatorApp.ModelLineSource(bucket, path, overrideStorage)
            ),
        )
      val requests = mutableListOf<CreateWorkItemRequest>()
      val validator = app(providerOverride = overrideProvider) { requests.add(it) }
      assertFailsWith<IllegalArgumentException> { validator.process(finalize(1), emptyMap()) }
      assertThat(requests).isEmpty()
      validator.process(finalize(1, overrideStorage, "$root/done", markerUri), emptyMap())
      assertThat(
          requests
            .single()
            .workItem
            .workItemParams
            .unpack(WorkItem.WorkItemParams::class.java)
            .dataPathParams
            .dataPath
        )
        .isEqualTo(markerUri)
    }

  @Test
  fun `genuinely empty upload has a durable pass and no impression reads`() = runBlocking {
    val message = finalize(1)
    val requests = mutableListOf<CreateWorkItemRequest>()
    app(read = { _, _, _ -> error("Empty upload must not open data") }) { requests.add(it) }
      .process(message, emptyMap())
    assertThat(requests).hasSize(1)
    assertThat(currentResult()?.outcome).isEqualTo(LabeledUploadValidation.Outcome.PASSED)
  }

  @Test
  fun `valid binary sidecar with unsupported extension is durably rejected`() = runBlocking {
    writeShard("data", common)
    val original = checkNotNull(source.getBlob("$ROOT/data-metadata.binpb"))
    val key = "$ROOT/metadata.txt"
    source.writeBlob(key, original.read().flatten())
    original.delete()

    app { error("Unexpected sync enqueue") }.process(finalize(1), emptyMap())

    val rejection = checkNotNull(currentResult())
    assertThat(rejection.outcome).isEqualTo(LabeledUploadValidation.Outcome.REJECTED)
    assertThat(rejection.rejectionReason).isEqualTo("unsupported_sidecar_extension")
    assertThat(rejection.rejectedObjectKey).isEqualTo(key)
    assertThat(rejection.rejectedObjectGeneration).isEqualTo(1L)
  }

  @Test
  fun `malformed sidecar identifies the sidecar generation that could not be parsed`() =
    runBlocking {
      writeShard("data", common)
      val key = "$ROOT/data-metadata.binpb"
      source.writeBlob(key, ByteString.copyFrom(byteArrayOf(10, 7)))

      app { error("Unexpected sync enqueue") }.process(finalize(1), emptyMap())

      val rejection = checkNotNull(currentResult())
      assertThat(rejection.rejectionReason).isEqualTo("invalid_sidecar")
      assertThat(rejection.rejectedObjectKey).isEqualTo(key)
      assertThat(rejection.rejectedObjectGeneration).isEqualTo(2L)
    }

  @Test
  fun `wrapped malformed JSON is rejected after decryption`() = runBlocking {
    writeShard("data", common)
    val key = "$ROOT/data-metadata.binpb"
    val details = BlobDetails.parseFrom(checkNotNull(source.getBlob(key)).read().flatten())
    val dek =
      details.encryptedDek
        .toBuilder()
        .setProtobufFormat(EncryptedDek.ProtobufFormat.JSON)
        .setTypeUrl("type.googleapis.com/wfa.measurement.edpaggregator.v1alpha.EncryptionKey")
        .setCiphertext(
          ByteString.copyFrom(kms.getAead(KEK).encrypt("not JSON".toByteArray(), byteArrayOf()))
        )
    source.writeBlob(key, details.toBuilder().setEncryptedDek(dek).build().toByteString())
    app { error("Unexpected sync enqueue") }.process(finalize(1), emptyMap())
    assertThat(currentResult()?.rejectionReason).isEqualTo("invalid_wrapped_key")
  }

  @Test
  fun `explicit wrapped key auth failure rejects but unknown KMS failure stays retryable`() =
    runBlocking {
      writeShard("data", common)
      val message = finalize(1)
      var failure: GeneralSecurityException = GeneralSecurityException("test KMS unavailable")
      val brokenKms =
        object : KmsClient by kms {
          override fun getAead(keyUri: String): Aead =
            object : Aead by kms.getAead(keyUri) {
              override fun decrypt(ciphertext: ByteArray, associatedData: ByteArray?): ByteArray =
                throw failure
            }
        }
      val brokenProvider =
        LabeledImpressionValidatorApp.Provider("input", "uploads", source, proof, brokenKms)
      val validator = app(providerOverride = brokenProvider) { error("Unexpected sync enqueue") }
      assertFailsWith<GeneralSecurityException> { validator.process(message, emptyMap()) }
      assertThat(results.contents).isEmpty()
      failure = AEADBadTagException()
      validator.process(message, emptyMap())
      assertThat(currentResult()?.rejectionReason).isEqualTo("invalid_wrapped_key")
    }

  private suspend fun currentResult(): LabeledUploadValidation? {
    val marker = checkNotNull(source.getBlob(DONE))
    val snapshot = ExternalLabeledUploadSnapshot.capture(source, DONE, 1, marker.createTime)
    return proof.getResult(MARKER, snapshot)
  }

  @Test
  fun `truncated encrypted RecordIO tail leaves durable rejection`() = runBlocking {
    writeShard("tail", common, suffix = ByteString.copyFromUtf8("9\nshort"))
    val message = finalize(1)
    app { error("Unexpected sync enqueue") }.process(message, emptyMap())
    val snapshot =
      ExternalLabeledUploadSnapshot.capture(
        source,
        DONE,
        1,
        checkNotNull(source.getBlob(DONE)).createTime,
      )
    assertThat(proof.getResult(MARKER, snapshot)?.rejectionReason).isEqualTo("truncated_record")
  }

  @Test
  fun `malformed DEK wrapper is a durable rejection`() = runBlocking {
    writeShard("data", common)
    val key = "$ROOT/data-metadata.binpb"
    val details = BlobDetails.parseFrom(checkNotNull(source.getBlob(key)).read().flatten())
    val malformed =
      details
        .toBuilder()
        .setEncryptedDek(
          details.encryptedDek.toBuilder().setCiphertext(ByteString.copyFrom(byteArrayOf(10, 7)))
        )
        .build()
    source.writeBlob(key, malformed.toByteString())
    val message = finalize(1)
    app { error("Unexpected sync enqueue") }.process(message, emptyMap())
    val snapshot =
      ExternalLabeledUploadSnapshot.capture(
        source,
        DONE,
        1,
        checkNotNull(source.getBlob(DONE)).createTime,
      )
    assertThat(proof.getResult(MARKER, snapshot)?.rejectionReason).isEqualTo("invalid_wrapped_key")
  }

  @Test
  fun `unauthentic streaming ciphertext is a durable rejection`() = runBlocking {
    writeShard("data", common)
    source.writeBlob("$ROOT/data.recordio", ByteString.copyFrom(ByteArray(100) { 1 }))
    val message = finalize(1)
    app { error("Unexpected sync enqueue") }.process(message, emptyMap())
    val snapshot =
      ExternalLabeledUploadSnapshot.capture(
        source,
        DONE,
        1,
        checkNotNull(source.getBlob(DONE)).createTime,
      )
    assertThat(proof.getResult(MARKER, snapshot)?.rejectionReason).isEqualTo("invalid_ciphertext")
  }

  private suspend fun writeShard(
    name: String,
    event: VersionedCommon,
    suffix: ByteString = ByteString.EMPTY,
    storage: InMemoryStorageClient = source,
    bucket: String = "input",
    root: String = ROOT,
  ) {
    val key = "$root/$name.recordio"
    val dek =
      EncryptedDek.newBuilder()
        .setKekUri(KEK)
        .setProtobufFormat(EncryptedDek.ProtobufFormat.BINARY)
        .setTypeUrl("type.googleapis.com/google.crypto.tink.Keyset")
        .setCiphertext(
          EncryptedStorage.generateSerializedEncryptionKey(kms, KEK, "AES128_GCM_HKDF_1MB")
        )
        .build()
    val impression =
      LabeledImpression.newBuilder()
        .setVid(1)
        .setEventTime(DATE.plusSeconds(1).toProtoTime())
        .setEvent(Any.pack(VersionedEvent.newBuilder().setVersionedCommon(event).build()))
        .setEventGroupReferenceId("campaign")
        .build()
        .toByteString()
    EncryptedStorage.buildEnvelopeStorageClient(storage, kms, KEK, dek)
      .writeBlob(
        key,
        ByteString.copyFromUtf8("${impression.size()}\n").concat(impression).concat(suffix),
      )
    storage.writeBlob(
      "$root/$name-metadata.binpb",
      BlobDetails.newBuilder()
        .setBlobUri("gs://$bucket/$key")
        .setModelLine(MODEL_LINE)
        .setEventGroupReferenceId("campaign")
        .setEncryptedDek(dek)
        .setInterval(
          Interval.newBuilder()
            .setStartTime(DATE.toProtoTime())
            .setEndTime(DATE.plusSeconds(86400).toProtoTime())
        )
        .build()
        .toByteString(),
    )
  }

  private suspend fun finalize(
    version: Long,
    storage: InMemoryStorageClient = source,
    done: String = DONE,
    markerUri: String = MARKER,
  ): WorkItem.WorkItemParams {
    val marker = storage.writeBlob(done, ByteString.EMPTY)
    return workItemParams {
      appParams = Any.pack(validateLabeledImpressionsParams { dataProvider = PROVIDER })
      dataPathParams = dataPathParams {
        dataPath = markerUri
        generation = version
        createTime = marker.createTime.toProtoTime()
      }
    }
  }

  companion object {
    init {
      AeadConfig.register()
      StreamingAeadConfig.register()
    }

    private const val KEK = FakeKmsClient.KEY_URI_PREFIX + "provider-key"
    private const val PROVIDER = "dataProviders/AAAAAAAAAAE"
    private const val MODEL_LINE = "modelProviders/provider/modelSuites/suite/modelLines/line"
    private const val ROOT = "uploads/model-line/line/2027-03-15"
    private const val DONE = "$ROOT/done"
    private const val MARKER = "gs://input/$DONE"
    private val DATE = Instant.parse("2027-03-15T00:00:00Z")
  }
}
