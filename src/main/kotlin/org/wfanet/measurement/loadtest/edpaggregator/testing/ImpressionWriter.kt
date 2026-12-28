// Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.loadtest.edpaggregator.testing

import com.google.crypto.tink.KmsClient
import com.google.protobuf.Any
import com.google.protobuf.Message
import com.google.type.interval
import java.io.File
import java.security.GeneralSecurityException
import java.time.Duration
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.logging.Logger
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.retryWhen
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.common.ExponentialBackoff
import org.wfanet.measurement.common.KmsHttpErrors
import org.wfanet.measurement.common.crypto.tink.withEnvelopeEncryption
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.EntityKeyGroup
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpressionKt
import org.wfanet.measurement.edpaggregator.v1alpha.blobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.entityKeyGroup
import org.wfanet.measurement.edpaggregator.v1alpha.labeledImpression
import org.wfanet.measurement.loadtest.dataprovider.EntityKey
import org.wfanet.measurement.loadtest.dataprovider.EntityKeyedLabeledEventDateShard
import org.wfanet.measurement.loadtest.dataprovider.EntityKeysWithLabeledEvents
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient

/** How much output detail [ImpressionsWriter] logs. */
enum class OutputLogMode {
  /** Logs each date written and the URIs of its impressions and metadata blobs. */
  DETAILED,
  /**
   * Logs progress without dates, URIs or blob keys, for data whose interval or location must stay
   * out of public logs.
   */
  REDACTED,
}

/**
 * A class responsible for writing labeled impression data to storage with encryption.
 *
 * This class handles the encryption of impression data using a Key Management Service (KMS) and
 * outputs the encrypted data to a specified storage location. It also generates and stores the
 * necessary metadata for the ResultsFulfiller to locate and read the contents.
 *
 * Uses a SelectedStorageClient based on the schema (supports gs:// and file:///).
 *
 * Impressions are written using a Mesos Record IO format using streaming envelope encryption.
 *
 * Each emitted [LabeledImpression] is stamped with the [EntityKey]s from its containing
 * [EntityKeysWithLabeledEvents] group. Different groups within the same
 * [EntityKeyedLabeledEventDateShard] therefore land in the same impressions blob with potentially
 * different entity keys, while every impression in a single blob still belongs to the event group
 * identified by [eventGroupReferenceId], which is recorded on the per-blob `BlobDetails` metadata.
 *
 * @property eventGroupReferenceId The event group reference ID recorded on the per-blob
 *   `BlobDetails` metadata. Every `LabeledImpression` written to a given blob belongs to the event
 *   group identified by this id, so it is recorded once at the metadata level rather than on every
 *   `LabeledImpression`.
 * @property eventGroupPath The path to the event group where impressions are stored.
 * @property kekUri The URI of the Key Encryption Key (KEK) used for envelope encryption.
 * @property kmsClient The KMS client used for encryption operations.
 * @property impressionsBucket The storage bucket where encrypted impressions are stored.
 * @property impressionsMetadataBucket The storage bucket where metadata for impressions is stored.
 * @property storagePath An optional file path for local storage, defaulting to null.
 * @property schema The URI schema for storage paths, defaulting to "file:///".
 * @property includeEventGroupReferenceIdInImpressions whether to stamp the legacy reference ID on
 *   each impression. This is only needed when generating data in the legacy format used by
 *   out-of-band uploaders.
 * @property outputLogMode how much output detail to log.
 */
class ImpressionsWriter(
  private val eventGroupReferenceId: String,
  private val eventGroupPath: String,
  private val kekUri: String,
  private val kmsClient: KmsClient,
  private val impressionsBucket: String,
  private val impressionsMetadataBucket: String,
  private val storagePath: File? = null,
  private val schema: String = "file:///",
  private val outputKey: String = "",
  private val includeEventGroupReferenceIdInImpressions: Boolean,
  private val outputLogMode: OutputLogMode,
) {

  init {
    require(!includeEventGroupReferenceIdInImpressions || eventGroupReferenceId.isNotBlank())
  }

  /**
   * Takes a sequence of [EntityKeyedLabeledEventDateShard]s, encrypts the data with a KMS, and
   * outputs the data to storage along with the necessary metadata for the ResultsFulfiller to be
   * able to find and read the contents.
   *
   * @param blobModelLine full ModelLine resource name. Must be a valid resource name because
   *   downstream services validate and persist the value as such.
   * @param modelLineOutputBasePath when set, writes the impressions blob + metadata sidecar under
   *   the canonical pipeline layout `<modelLineOutputBasePath>/model-line/<modelLineId>/<date>/`,
   *   matching what the deployed VidLabeler produces so pre-labeled test data lands in the same
   *   per-EDP, per-model-line folder the DataAvailabilitySync crawls. Takes precedence over
   *   [flatOutputBasePath] and [impressionsBasePath].
   */
  suspend fun <T : Message> writeLabeledImpressionData(
    events: Sequence<EntityKeyedLabeledEventDateShard<T>>,
    blobModelLine: String,
    impressionsBasePath: String? = null,
    flatOutputBasePath: String? = null,
    modelLineOutputBasePath: String? = null,
  ) {
    val modelLineKey =
      requireNotNull(ModelLineKey.fromName(blobModelLine)) {
        "blobModelLine must be a full ModelLine resource name: $blobModelLine"
      }
    val modelLineName = modelLineKey.toName()
    val serializedEncryptionKey = retryKmsKeySetup {
      EncryptedStorage.generateSerializedEncryptionKey(kmsClient, kekUri, "AES128_GCM_HKDF_1MB")
    }
    val encryptedDek =
      EncryptedDek.newBuilder()
        .setKekUri(kekUri)
        .setCiphertext(serializedEncryptionKey)
        .setProtobufFormat(EncryptedDek.ProtobufFormat.BINARY)
        .setTypeUrl("type.googleapis.com/google.crypto.tink.Keyset")
        .build()
    var daysWritten = 0
    events.forEach { (localDate: LocalDate, groups: Sequence<EntityKeysWithLabeledEvents<T>>) ->
      // Materialize groups so we can both derive the per-blob entity-key aggregate (written to
      // BlobDetails below) and stamp each impression with its group's entity keys without
      // consuming the same Sequence twice.
      val materializedGroups: List<EntityKeysWithLabeledEvents<T>> = groups.toList()
      val blobEntityKeyGroups: List<EntityKeyGroup> =
        materializedGroups
          .flatMap { it.entityKeys }
          .groupBy { it.entityType }
          .map { (type, keys) ->
            entityKeyGroup {
              entityType = type
              entityIds += keys.map { it.entityId }.distinct()
            }
          }
      val labeledImpressions: Sequence<LabeledImpression> =
        materializedGroups.asSequence().flatMap { group: EntityKeysWithLabeledEvents<T> ->
          val protoEntityKeys: List<LabeledImpression.EntityKey> =
            group.entityKeys.map { it.toProto() }
          group.labeledEvents.map { event ->
            labeledImpression {
              vid = event.vid
              this.event = Any.pack(event.message)
              eventTime = event.timestamp.toProtoTime()
              entityKeys += protoEntityKeys
              if (includeEventGroupReferenceIdInImpressions) {
                eventGroupReferenceId = this@ImpressionsWriter.eventGroupReferenceId
              }
            }
          }
        }
      val ds = localDate.toString()
      if (outputLogMode == OutputLogMode.DETAILED) {
        logger.info("Writing Date: $ds")
      }

      val outputKeySuffix = if (outputKey.isEmpty()) "" else "-$outputKey"
      val impressionsBlobKey =
        if (modelLineOutputBasePath != null) {
          "$modelLineOutputBasePath/model-line/${modelLineKey.modelLineId}/$ds/impressions$outputKeySuffix"
        } else if (flatOutputBasePath != null) {
          "$flatOutputBasePath/$ds/impressions$outputKeySuffix"
        } else if (impressionsBasePath != null) {
          "$impressionsBasePath/ds/$ds/$eventGroupPath/impressions"
        } else {
          "ds/$ds/$eventGroupPath/impressions"
        }
      val impressionsFileUri = "$schema$impressionsBucket/$impressionsBlobKey"
      val encryptedStorage = run {
        val selectedStorageClient =
          FixtureStorageClient(SelectedStorageClient(impressionsFileUri, storagePath))

        val aeadStorageClient = retryKmsKeySetup {
          selectedStorageClient.withEnvelopeEncryption(kmsClient, kekUri, serializedEncryptionKey)
        }

        MesosRecordIoStorageClient(aeadStorageClient)
      }
      if (outputLogMode == OutputLogMode.DETAILED) {
        logger.info("Writing impressions to $impressionsFileUri")
      }
      // Write impressions to storage
      encryptedStorage.writeBlob(
        impressionsBlobKey,
        labeledImpressions.map { it.toByteString() }.asFlow(),
      )
      val impressionsMetaDataBlobKey =
        if (modelLineOutputBasePath != null) {
          "$modelLineOutputBasePath/model-line/${modelLineKey.modelLineId}/$ds/metadata$outputKeySuffix.binpb"
        } else if (flatOutputBasePath != null) {
          "$flatOutputBasePath/$ds/metadata$outputKeySuffix.binpb"
        } else if (impressionsBasePath != null) {
          "$impressionsBasePath/ds/$ds/$eventGroupPath/metadata.binpb"
        } else {
          "ds/$ds/$eventGroupPath/metadata.binpb"
        }

      val impressionsMetadataFileUri =
        "$schema$impressionsMetadataBucket/$impressionsMetaDataBlobKey"

      if (outputLogMode == OutputLogMode.DETAILED) {
        logger.info("Writing metadata to $impressionsMetadataFileUri")
      }

      // Create the impressions metadata store
      val impressionsMetadataStorageClient =
        FixtureStorageClient(SelectedStorageClient(impressionsMetadataFileUri, storagePath))

      val zoneId = ZoneOffset.UTC
      val startOfDay = localDate.atStartOfDay(zoneId).toInstant().toProtoTime()
      val endOfDay = localDate.plusDays(1).atStartOfDay(zoneId).toInstant().toProtoTime()

      val blobDetails = blobDetails {
        this.blobUri = impressionsFileUri
        this.encryptedDek = encryptedDek
        this.eventGroupReferenceId = this@ImpressionsWriter.eventGroupReferenceId
        this.interval = interval {
          startTime = startOfDay
          endTime = endOfDay
        }
        this.modelLine = modelLineName
        this.entityKeys += blobEntityKeyGroups
      }
      impressionsMetadataStorageClient.writeBlob(
        impressionsMetaDataBlobKey,
        blobDetails.toByteString(),
      )
      daysWritten++
      if (outputLogMode == OutputLogMode.REDACTED) {
        logger.info("Wrote impressions and metadata for $daysWritten day(s)")
      }
    }
  }

  /** Retries transient KMS failures before writing impressions or metadata. */
  private suspend fun <T> retryKmsKeySetup(block: () -> T): T {
    return flow { emit(block()) }
      .retryWhen { cause, attempt ->
        // Tink wraps KMS HTTP errors in GeneralSecurityException.
        val kmsError = cause as? GeneralSecurityException ?: return@retryWhen false
        if (!KmsHttpErrors.isRetryable(kmsError) || attempt >= MAX_KMS_ATTEMPTS - 1) {
          return@retryWhen false
        }
        logger.warning(
          "Retrying KMS key setup after HTTP ${KmsHttpErrors.statusCode(kmsError)} " +
            "(attempt ${attempt + 2}/$MAX_KMS_ATTEMPTS)"
        )
        delay(KMS_RETRY_BACKOFF.durationForAttempt(attempt.toInt() + 1).toMillis())
        true
      }
      .first()
  }

  companion object {
    private const val MAX_KMS_ATTEMPTS = 6
    private val KMS_RETRY_BACKOFF =
      ExponentialBackoff(initialDelay = Duration.ofSeconds(1), multiplier = 2.0)

    private val logger: Logger = Logger.getLogger(this::class.java.name)

    private fun EntityKey.toProto(): LabeledImpression.EntityKey =
      LabeledImpressionKt.entityKey {
        entityType = this@toProto.entityType
        entityId = this@toProto.entityId
      }
  }
}
