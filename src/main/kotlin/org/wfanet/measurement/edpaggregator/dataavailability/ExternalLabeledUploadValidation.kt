/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.dataavailability

import com.google.protobuf.ByteString
import com.google.protobuf.util.JsonFormat
import java.security.MessageDigest
import kotlinx.coroutines.flow.flowOf
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig.ExternalLabeledValidation
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig.ExternalLabeledValidation.ModelBinding
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfigs
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.validation.LabeledImpressionFileValidator
import org.wfanet.measurement.internal.edpaggregator.LabeledUploadValidation
import org.wfanet.measurement.storage.BlobChangedException
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient

open class UnvalidatedExternalLabeledUploadException(
  message: String =
    "Finalized external upload has no matching validation pass for the current model revision"
) : IllegalStateException(message)

/** Records and reads validation passes from storage writable only by the validation TEE. */
class ExternalLabeledUploadValidation(
  private val dataProvider: String,
  private val store: ConditionalOperationStorageClient,
  private val proofPrefix: String,
  private val modelBindings: Map<String, ModelBinding>,
  private val externalRoot: String? = null,
  private val managedLegacyModelLineRootUri: String? = null,
  private val managedLegacyModelLineUris: Set<String> = emptySet(),
  private val externalModelLineUris: Set<String> = emptySet(),
  private val resolveBinding: suspend (String, ModelBinding) -> ModelBinding = { _, binding ->
    binding
  },
) {
  init {
    require(dataProvider.isNotBlank())
    require(proofPrefix.isNotBlank())
    require(modelBindings.isNotEmpty()) { "External validation requires configured model bindings" }
    for ((modelLine, binding) in modelBindings) {
      require(ModelLineKey.fromName(modelLine) != null) { "Invalid validation model line" }
      require(
        binding.populationSpecUri.isNotBlank() &&
          binding.eventDescriptorUri.isNotBlank() &&
          binding.eventType.isNotBlank()
      ) {
        "Incomplete external validation model binding"
      }
    }
  }

  fun isExternalModelLinePrefix(storageBaseUri: String?, prefix: String): Boolean {
    if (isManagedLegacyModelLine(storageBaseUri, prefix)) return false
    val path = prefix.trimEnd('/')
    if (storageBaseUri != null && "$storageBaseUri/$path" in externalModelLineUris) return true
    return externalRoot?.let { root ->
      path.substringBeforeLast('/') == if (root.isEmpty()) "model-line" else "$root/model-line"
    } ?: false
  }

  /** Only trusted managed storage locations may replay legacy markers without an upload proof. */
  fun isManagedLegacyModelLine(storageBaseUri: String?, prefix: String): Boolean {
    if (storageBaseUri == null) return false
    val modelLineUri = "$storageBaseUri/${prefix.trimEnd('/')}"
    return modelLineUri in managedLegacyModelLineUris ||
      modelLineUri.substringBeforeLast('/') == managedLegacyModelLineRootUri
  }

  fun modelLineFor(markerKey: String): String {
    val parts = markerKey.split('/')
    require(parts.size >= 4 && parts.last() == "done" && parts[parts.size - 4] == "model-line") {
      "Not an external labeled upload marker"
    }
    val modelLineId = parts[parts.size - 3]
    return modelBindings.keys.singleOrNull { ModelLineKey.fromName(it)?.modelLineId == modelLineId }
      ?: throw IllegalStateException("External upload marker has no unambiguous model binding")
  }

  suspend fun modelBinding(modelLine: String): ModelBinding {
    val binding = resolveBinding(modelLine, modelBindings.getValue(modelLine))
    check(
      binding.populationSpecGeneration > 0 &&
        binding.eventDescriptorGeneration > 0 &&
        binding.eventTemplateVersion > 0
    ) {
      "Validation model artifacts must have complete source identity"
    }
    return binding
  }

  suspend fun requireValidated(markerUri: String, snapshot: ExternalLabeledUploadSnapshot) {
    if (getResult(markerUri, snapshot)?.outcome != LabeledUploadValidation.Outcome.PASSED) {
      throw UnvalidatedExternalLabeledUploadException()
    }
  }

  suspend fun isValidated(markerUri: String, snapshot: ExternalLabeledUploadSnapshot): Boolean =
    getResult(markerUri, snapshot)?.outcome == LabeledUploadValidation.Outcome.PASSED

  /** Returns a stored verdict only for the same source generations and model revision. */
  suspend fun getResult(
    markerUri: String,
    snapshot: ExternalLabeledUploadSnapshot,
    binding: ModelBinding? = null,
  ): LabeledUploadValidation? {
    val resolved = binding ?: modelBinding(modelLineFor(snapshot.marker.blob.blobKey))
    val modelRevision = digest(resolved.toByteString())
    val result =
      read(resultKey(markerUri, snapshot.marker.generation, modelRevision)) ?: return null
    return matchingResult(markerUri, snapshot, result, modelRevision)
  }

  private suspend fun matchingResult(
    markerUri: String,
    snapshot: ExternalLabeledUploadSnapshot,
    result: LabeledUploadValidation,
    modelRevision: String,
  ): LabeledUploadValidation? {
    val marker = snapshot.marker
    if (
      result.dataProvider != dataProvider ||
        result.markerUri != markerUri ||
        result.markerGeneration != marker.generation ||
        result.modelLine != modelLineFor(marker.blob.blobKey) ||
        result.modelBinding != modelRevision ||
        !snapshot.matches(result.objectGenerationsMap)
    )
      return null
    snapshot.validate()
    return result.takeIf { it.objectGenerationsMap == snapshot.allGenerations }
  }

  suspend fun recordPass(
    markerUri: String,
    snapshot: ExternalLabeledUploadSnapshot,
    validatedBinding: ModelBinding? = null,
  ) {
    record(markerUri, snapshot, LabeledUploadValidation.Outcome.PASSED, "", "", validatedBinding)
  }

  suspend fun recordRejection(
    markerUri: String,
    snapshot: ExternalLabeledUploadSnapshot,
    reason: String,
    field: String?,
    validatedBinding: ModelBinding? = null,
    rejectedObject: CapturedBlob? = null,
  ) {
    require(REASON.matches(reason))
    require(field == null || FIELD_PATH.matches(field))
    record(
      markerUri,
      snapshot,
      LabeledUploadValidation.Outcome.REJECTED,
      reason,
      field.orEmpty(),
      validatedBinding,
      rejectedObject,
    )
  }

  private suspend fun record(
    markerUri: String,
    snapshot: ExternalLabeledUploadSnapshot,
    outcome: LabeledUploadValidation.Outcome,
    reason: String,
    field: String,
    validatedBinding: ModelBinding?,
    rejectedObject: CapturedBlob? = null,
  ) {
    val marker = snapshot.marker
    val modelLine = modelLineFor(marker.blob.blobKey)
    val currentBinding = modelBinding(modelLine)
    if (validatedBinding != null && validatedBinding != currentBinding) {
      throw UnvalidatedExternalLabeledUploadException()
    }
    snapshot.validate()
    val result =
      LabeledUploadValidation.newBuilder()
        .setDataProvider(dataProvider)
        .setMarkerUri(markerUri)
        .setMarkerGeneration(marker.generation)
        .setModelLine(modelLine)
        .setModelBinding(digest(currentBinding.toByteString()))
        .putAllObjectGenerations(snapshot.allGenerations)
        .setOutcome(outcome)
        .setRejectionReason(reason)
        .setRejectionField(field)
        .apply {
          if (rejectedObject != null) {
            check(snapshot.allGenerations[rejectedObject.blob.blobKey] == rejectedObject.generation)
            rejectedObjectKey = rejectedObject.blob.blobKey
            rejectedObjectGeneration = rejectedObject.generation
          }
        }
        .build()
    val key = resultKey(markerUri, marker.generation, result.modelBinding)
    try {
      store.writeBlobIfNotFound(key, flowOf(result.toByteString()))
    } catch (_: BlobChangedException) {
      if (read(key) != result) throw UnvalidatedExternalLabeledUploadException()
    }
  }

  /** Resolves and checks the current pass for operator replay and recovery. */
  suspend fun requireCurrentPass(
    markerUri: String,
    marker: StorageClient.Blob,
    source: ConditionalOperationStorageClient,
    registered: Collection<ImpressionMetadata> = emptyList(),
  ): LabeledUploadValidation {
    val generation =
      (marker as? ConditionalOperationStorageClient.Blob)?.freshnessToken?.toLongOrNull()
        ?: throw UnvalidatedExternalLabeledUploadException()
    val snapshot =
      ExternalLabeledUploadSnapshot.capture(source, marker.blobKey, generation, marker.createTime)
    val pass =
      getResult(markerUri, snapshot)?.takeIf {
        it.outcome == LabeledUploadValidation.Outcome.PASSED
      } ?: throw UnvalidatedExternalLabeledUploadException()
    verifyRegistered(markerUri, snapshot, pass, registered)
    return pass
  }

  private suspend fun verifyRegistered(
    markerUri: String,
    snapshot: ExternalLabeledUploadSnapshot,
    pass: LabeledUploadValidation,
    registered: Collection<ImpressionMetadata>,
    requireComplete: Boolean = false,
  ) {
    val markerBucket = SelectedStorageClient.parseBlobUri(markerUri).bucket
    val sidecars = snapshot.metadataBlobs.associateBy { it.blob.blobKey }
    val missingSidecars = if (requireComplete) sidecars.keys.toMutableSet() else null
    for (record in registered) {
      val uri = SelectedStorageClient.parseBlobUri(record.blobUri)
      val sidecar = sidecars[uri.key]
      if (
        uri.bucket != markerBucket ||
          sidecar == null ||
          sidecar.generation != record.metadataBlobGeneration ||
          record.impressionsBlobGeneration <= 0 ||
          (missingSidecars != null &&
            (!missingSidecars.remove(uri.key) ||
              record.outputDoneBlobGeneration != snapshot.marker.generation))
      ) {
        throw UnvalidatedExternalLabeledUploadException()
      }
      val details =
        LabeledImpressionFileValidator.parseMetadata(sidecar.blob.read().flatten(), uri.key)
      val data = SelectedStorageClient.parseBlobUri(details.blobUri)
      if (
        data.bucket != markerBucket ||
          pass.objectGenerationsMap[data.key] != record.impressionsBlobGeneration
      ) {
        throw UnvalidatedExternalLabeledUploadException()
      }
    }
    if (!missingSidecars.isNullOrEmpty()) throw UnvalidatedExternalLabeledUploadException()
    snapshot.validate()
  }

  /** Checks a neighboring date without reading or decrypting any impression contents. */
  suspend fun isValidated(
    markerUri: String,
    marker: StorageClient.Blob,
    source: ConditionalOperationStorageClient,
  ): Boolean =
    try {
      val generation =
        (marker as? ConditionalOperationStorageClient.Blob)?.freshnessToken?.toLongOrNull()
          ?: throw UnvalidatedExternalLabeledUploadException()
      val modelRevision = digest(modelBinding(modelLineFor(marker.blobKey)).toByteString())
      val result = read(resultKey(markerUri, generation, modelRevision))
      result?.outcome == LabeledUploadValidation.Outcome.PASSED &&
        matchingResult(
          markerUri,
          ExternalLabeledUploadSnapshot.capture(
            source,
            marker.blobKey,
            generation,
            marker.createTime,
          ),
          result,
          modelRevision,
        ) != null
    } catch (_: UnvalidatedExternalLabeledUploadException) {
      false
    } catch (_: ExternalDataAvailabilitySnapshotChangedException) {
      false
    }

  /** Requires the current verdict and checks that all live registered rows match its inventory. */
  suspend fun requireNeighboringPass(
    markerUri: String,
    marker: StorageClient.Blob,
    source: ConditionalOperationStorageClient,
    bindings: MutableMap<String, ModelBinding>,
    registered: suspend () -> Collection<ImpressionMetadata>,
  ) {
    val generation =
      (marker as? ConditionalOperationStorageClient.Blob)?.freshnessToken?.toLongOrNull()
        ?: throw UnvalidatedExternalLabeledUploadException()
    val modelLine = modelLineFor(marker.blobKey)
    val binding = bindings[modelLine] ?: modelBinding(modelLine).also { bindings[modelLine] = it }
    val modelRevision = digest(binding.toByteString())
    val result = read(resultKey(markerUri, generation, modelRevision))
    if (result?.outcome != LabeledUploadValidation.Outcome.PASSED) {
      throw UnvalidatedExternalLabeledUploadException()
    }
    val snapshot =
      ExternalLabeledUploadSnapshot.capture(source, marker.blobKey, generation, marker.createTime)
    val pass =
      matchingResult(markerUri, snapshot, result, modelRevision)
        ?: throw UnvalidatedExternalLabeledUploadException()
    verifyRegistered(markerUri, snapshot, pass, registered(), requireComplete = true)
  }

  private fun resultKey(markerUri: String, generation: Long, modelRevision: String): String =
    resultPrefix(dataProvider, proofPrefix, markerUri, generation) + "$modelRevision.binpb"

  private suspend fun read(key: String): LabeledUploadValidation? =
    store.getBlob(key)?.read()?.flatten()?.let(LabeledUploadValidation::parseFrom)

  companion object {
    /**
     * Loads the active provider routing and enrollment for operator commands. Only TLS file paths
     * come from the local config: it may have been copied before the provider joined the gate.
     */
    suspend fun loadDeployedOperatorConfig(
      local: DataAvailabilitySyncConfig,
      configBucketUri: String?,
      storage: (String) -> ConditionalOperationStorageClient,
    ): DataAvailabilitySyncConfig {
      require(!configBucketUri.isNullOrBlank()) {
        "Set --edpa-config-storage-bucket or EDPA_CONFIG_STORAGE_BUCKET to the active EDPA config bucket"
      }
      val key = "data-availability-sync-config.textproto"
      val uri = SelectedStorageClient.parseBlobUri("${configBucketUri.trimEnd('/')}/$key")
      require(uri.scheme == "gs" && uri.key == key) { "Expected a gs:// config bucket URI" }
      val blob =
        checkNotNull(storage(uri.bucket).getBlob(key)) {
          "The active EDPA availability configuration is unavailable"
        }
      val deployed =
        blob.read().flatten().toStringUtf8().reader().use {
          parseTextProto(it, DataAvailabilitySyncConfigs.getDefaultInstance())
        }
      val provider =
        checkNotNull(deployed.configsList.singleOrNull { it.dataProvider == local.dataProvider }) {
          "DataProvider has no unique active availability configuration"
        }
      return provider
        .toBuilder()
        .apply {
          if (local.hasCmmsConnection()) cmmsConnection = local.cmmsConnection
          if (local.hasImpressionMetadataStorageConnection()) {
            impressionMetadataStorageConnection = local.impressionMetadataStorageConnection
          }
        }
        .build()
    }

    /** Resolves artifact generations from trusted storage and the version from Kingdom. */
    suspend fun fromConfig(
      config: DataAvailabilitySyncConfig,
      storage: (bucket: String) -> ConditionalOperationStorageClient,
      resolveTemplateVersion: suspend (modelLine: String) -> Int,
    ): ExternalLabeledUploadValidation? {
      if (!config.hasExternalLabeledValidation()) return null
      val policy = config.externalLabeledValidation
      val proof = SelectedStorageClient.parseBlobUri(policy.proofPrefixUri)
      require(proof.scheme == "gs" && proof.key.isNotBlank())
      val modelBindings =
        if (policy.modelBindingsBlobUri.isEmpty()) {
          policy.modelBindingsMap
        } else {
          require(policy.modelBindingsCount == 0) { "Use only one source of model bindings" }
          val uri = SelectedStorageClient.parseBlobUri(policy.modelBindingsBlobUri)
          require(uri.scheme == "gs" && uri.bucket == proof.bucket && uri.key.isNotBlank())
          val manifest =
            checkNotNull(storage(uri.bucket).getBlob(uri.key)) {
              "Trusted model bindings are unavailable"
            }
          require(manifest.size in 1..1024 * 1024L) { "Invalid model binding manifest size" }
          val parsed = ExternalLabeledValidation.newBuilder()
          JsonFormat.parser().merge(manifest.read().flatten().toStringUtf8(), parsed)
          require(parsed.proofPrefixUri.isEmpty() && parsed.modelBindingsBlobUri.isEmpty()) {
            "Model binding manifest must only contain bindings"
          }
          parsed.build().modelBindingsMap
        }
      suspend fun generation(uri: String): Long {
        val artifact = SelectedStorageClient.parseBlobUri(uri)
        require(artifact.scheme == "gs")
        return requireNotNull(
          storage(artifact.bucket).getFreshnessToken(artifact.key)?.toLongOrNull()
        ) {
          "Trusted model artifact has no storage generation"
        }
      }
      fun modelLineRoot(bucket: String, path: String): String =
        if (path.isEmpty()) "gs://$bucket/model-line" else "gs://$bucket/$path/model-line"

      val (managedSources, externalSources) =
        config.modelLineDataSourcesMap.entries.partition {
          isManagedModelLineDataSource(config, it.key)
        }
      fun sourceUri(
        entry: Map.Entry<String, DataAvailabilitySyncConfig.ModelLineDataSource>
      ): String {
        val key = checkNotNull(ModelLineKey.fromName(entry.key))
        val source = entry.value
        return "${modelLineRoot(source.storage.gcs.bucketName, source.edpImpressionPath)}/${key.modelLineId}"
      }
      return ExternalLabeledUploadValidation(
        config.dataProvider,
        storage(proof.bucket),
        proof.key,
        modelBindings,
        config.externalImpressionPath.ifEmpty { config.edpImpressionPath }.trimEnd('/'),
        managedLegacyModelLineRootUri =
          config.vidLabeledImpressionPath.takeIf(String::isNotEmpty)?.let {
            modelLineRoot(config.dataAvailabilityStorage.gcs.bucketName, it)
          },
        managedLegacyModelLineUris = managedSources.mapTo(mutableSetOf(), ::sourceUri),
        externalModelLineUris = externalSources.mapTo(mutableSetOf(), ::sourceUri),
      ) { modelLine, binding ->
        binding
          .toBuilder()
          .setPopulationSpecGeneration(generation(binding.populationSpecUri))
          .setEventDescriptorGeneration(generation(binding.eventDescriptorUri))
          .setEventTemplateVersion(resolveTemplateVersion(modelLine))
          .build()
      }
    }

    /**
     * Classifies an override from trusted provider configuration using the operator replay rules.
     */
    fun isManagedModelLineDataSource(
      config: DataAvailabilitySyncConfig,
      modelLine: String,
    ): Boolean {
      if (
        modelLine in config.hiddenModelLinesList ||
          config.modelLineCutoversList.any { it.replacementModelLine == modelLine }
      )
        return true
      val source = config.modelLineDataSourcesMap[modelLine] ?: return false
      val internalPath = config.vidLabeledImpressionPath
      return internalPath.isNotEmpty() &&
        source.storage.gcs.bucketName == config.dataAvailabilityStorage.gcs.bucketName &&
        (source.edpImpressionPath == internalPath ||
          source.edpImpressionPath.startsWith("$internalPath/"))
    }

    /** Prefix containing the immutable per-model verdicts for an exact provider and marker. */
    fun resultPrefix(
      dataProvider: String,
      proofPrefix: String,
      markerUri: String,
      generation: Long,
    ): String =
      proofPrefix.trimEnd('/') +
        "/" +
        digest(ByteString.copyFromUtf8("$dataProvider\u0000$markerUri\u0000$generation")) +
        "/"

    private val REASON = Regex("[a-z][a-z0-9_]{0,63}")
    private val FIELD_PATH = Regex("[A-Za-z_][A-Za-z0-9_.]{0,255}")

    private fun digest(bytes: ByteString): String =
      MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()).joinToString("") {
        "%02x".format(it)
      }
  }
}
