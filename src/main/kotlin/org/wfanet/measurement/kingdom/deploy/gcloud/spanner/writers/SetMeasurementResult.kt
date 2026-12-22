// Copyright 2021 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.kingdom.deploy.gcloud.spanner.writers

import com.google.cloud.spanner.Value
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.common.toGcloudByteArray
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.set
import org.wfanet.measurement.gcloud.spanner.toInt64
import org.wfanet.measurement.internal.kingdom.Measurement
import org.wfanet.measurement.internal.kingdom.MeasurementKt.resultInfo
import org.wfanet.measurement.internal.kingdom.SetMeasurementResultRequest
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.internal.kingdom.measurementLogEntryDetails
import org.wfanet.measurement.internal.kingdom.resultDetails
import org.wfanet.measurement.kingdom.deploy.common.DuchyIds
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.ComputationParticipantNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.DuchyCertificateNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.DuchyNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.ETags
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.InvalidFieldValueException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.KingdomInternalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.MeasurementNotFoundByComputationException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.MeasurementStateIllegalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.PermissionDeniedException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.RequiredFieldNotSetException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.CertificateReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.MeasurementReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.readComputationParticipantState

private val NEXT_MEASUREMENT_STATE = Measurement.State.SUCCEEDED

/**
 * Sets participant details for a computationParticipant in the database.
 *
 * Throws a subclass of [KingdomInternalException] on [execute].
 *
 * @throws [MeasurementNotFoundByComputationException] Measurement not found
 * @throws [DuchyNotFoundException] Duchy not found
 * @throws [DuchyCertificateNotFoundException] Duchy's Certificate not found
 * @throws [InvalidFieldValueException] result does not match the Measurement's protocol
 * @throws [RequiredFieldNotSetException] result not set
 * @throws [PermissionDeniedException] the Duchy is not a participant in a TrusTEE v2 computation
 */
class SetMeasurementResult(private val request: SetMeasurementResultRequest) :
  SpannerWriter<Measurement, Measurement>() {
  /** Whether the transaction found the same result already stored and wrote nothing. */
  private var alreadySet = false

  override suspend fun TransactionScope.runTransaction(): Measurement {
    val (measurementConsumerId, measurementId, _, measurement) =
      MeasurementReader(Measurement.View.DEFAULT)
        .readByExternalComputationId(transactionContext, ExternalId(request.externalComputationId))
        ?: throw MeasurementNotFoundByComputationException(
          ExternalId(request.externalComputationId)
        ) {
          "Measurement for external computation ID ${request.externalComputationId} not found"
        }
    val aggregatorDuchyId =
      DuchyIds.getInternalId(request.externalAggregatorDuchyId)
        ?: throw DuchyNotFoundException(request.externalAggregatorDuchyId) {
          "Duchy with external ID ${request.externalAggregatorDuchyId} not found"
        }
    val trusTeeV2: Boolean = measurement.details.protocolConfig.hasTrusTeeV2()
    @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf oneof case fields cannot be null.
    when (request.resultCase) {
      SetMeasurementResultRequest.ResultCase.ENCRYPTED_RESULT ->
        if (trusTeeV2) {
          throw InvalidFieldValueException("encrypted_result") {
            "encrypted_result must not be set for a TrusTEE v2 Measurement"
          }
        }
      SetMeasurementResultRequest.ResultCase.MULTI_MEASUREMENT_RESULT ->
        if (!trusTeeV2) {
          throw InvalidFieldValueException("multi_measurement_result") {
            "multi_measurement_result must only be set for a TrusTEE v2 Measurement"
          }
        }
      SetMeasurementResultRequest.ResultCase.RESULT_NOT_SET ->
        throw RequiredFieldNotSetException("result")
    }

    return if (trusTeeV2) {
      setPlaintextResult(
        measurementConsumerId,
        measurementId,
        InternalId(aggregatorDuchyId),
        measurement,
      )
    } else {
      setEncryptedResult(
        measurementConsumerId,
        measurementId,
        InternalId(aggregatorDuchyId),
        measurement,
      )
    }
  }

  /** Sets the encrypted and signed result of [measurement], verified by an aggregator cert. */
  private suspend fun TransactionScope.setEncryptedResult(
    measurementConsumerId: InternalId,
    measurementId: InternalId,
    aggregatorDuchyId: InternalId,
    measurement: Measurement,
  ): Measurement {
    val aggregatorCertificateId =
      CertificateReader.getDuchyCertificateId(
        transactionContext,
        aggregatorDuchyId,
        ExternalId(request.externalAggregatorCertificateId),
      )
        ?: throw DuchyCertificateNotFoundException(
          request.externalAggregatorDuchyId,
          ExternalId(request.externalAggregatorCertificateId),
        ) {
          "Aggregator certificate ${request.externalAggregatorCertificateId} not found"
        }

    transactionContext.bufferInsertMutation("DuchyMeasurementResults") {
      set("MeasurementConsumerId" to measurementConsumerId)
      set("MeasurementId" to measurementId)
      set("DuchyId" to aggregatorDuchyId)
      set("CertificateId" to aggregatorCertificateId)
      set("CreateTime" to Value.COMMIT_TIMESTAMP)
      set("EncryptedResult" to request.encryptedResult.toGcloudByteArray())
      set("PublicApiVersion" to request.publicApiVersion)
    }

    transactionContext.bufferUpdateMutation("Measurements") {
      set("MeasurementConsumerId" to measurementConsumerId)
      set("MeasurementId" to measurementId)
      set("UpdateTime" to Value.COMMIT_TIMESTAMP)
      set("State").toInt64(NEXT_MEASUREMENT_STATE)
    }

    updateMeasurementState(
      measurementConsumerId = measurementConsumerId,
      measurementId = measurementId,
      nextState = NEXT_MEASUREMENT_STATE,
      previousState = measurement.state,
      measurementLogEntryDetails =
        measurementLogEntryDetails { logMessage = "Measurement succeeded" },
    )

    return measurement.copy {
      state = NEXT_MEASUREMENT_STATE
      results += resultInfo {
        externalAggregatorDuchyId = request.externalAggregatorDuchyId
        externalCertificateId = request.externalAggregatorCertificateId
        encryptedResult = request.encryptedResult
        apiVersion = request.publicApiVersion
      }
    }
  }

  /**
   * Sets the plaintext result of a TrusTEE v2 [measurement], which is neither signed nor encrypted
   * and so has no aggregator certificate.
   *
   * The result is stored in the `PlaintextResult` column rather than in `DuchyMeasurementResults`,
   * whose primary key requires a certificate.
   *
   * A retry of a result that is already stored returns [measurement] without writing anything.
   *
   * @throws PermissionDeniedException if [aggregatorDuchyId] is not a participant in the
   *   computation
   * @throws MeasurementStateIllegalException if [measurement] is not in state `PENDING_COMPUTATION`
   *   and does not already hold this result
   */
  private suspend fun TransactionScope.setPlaintextResult(
    measurementConsumerId: InternalId,
    measurementId: InternalId,
    aggregatorDuchyId: InternalId,
    measurement: Measurement,
  ): Measurement {
    try {
      readComputationParticipantState(
        transactionContext,
        measurementConsumerId,
        measurementId,
        aggregatorDuchyId,
      )
    } catch (e: ComputationParticipantNotFoundException) {
      throw PermissionDeniedException {
        "Duchy ${request.externalAggregatorDuchyId} is not a participant in this computation"
      }
    }
    val resultInfo: Measurement.ResultInfo = resultInfo {
      externalAggregatorDuchyId = request.externalAggregatorDuchyId
      multiMeasurementResult = request.multiMeasurementResult
      apiVersion = request.publicApiVersion
    }
    // A retried transaction starts over.
    alreadySet = false
    if (measurement.state == NEXT_MEASUREMENT_STATE && resultInfo in measurement.resultsList) {
      alreadySet = true
      return measurement
    }
    // Unlike an encrypted result, nothing else keys a plaintext result, so a late or repeated call
    // would otherwise overwrite it or revive a terminal Measurement.
    if (measurement.state != Measurement.State.PENDING_COMPUTATION) {
      throw MeasurementStateIllegalException(
        ExternalId(measurement.externalMeasurementConsumerId),
        ExternalId(measurement.externalMeasurementId),
        measurement.state,
      ) {
        "Expected ${Measurement.State.PENDING_COMPUTATION}, got ${measurement.state}"
      }
    }
    transactionContext.bufferUpdateMutation("Measurements") {
      set("MeasurementConsumerId" to measurementConsumerId)
      set("MeasurementId" to measurementId)
      set("PlaintextResult")
        .to(
          resultDetails {
            externalAggregatorDuchyId = request.externalAggregatorDuchyId
            multiMeasurementResult = request.multiMeasurementResult
            apiVersion = request.publicApiVersion
          }
        )
    }

    updateMeasurementState(
      measurementConsumerId = measurementConsumerId,
      measurementId = measurementId,
      nextState = NEXT_MEASUREMENT_STATE,
      previousState = measurement.state,
      measurementLogEntryDetails =
        measurementLogEntryDetails { logMessage = "Measurement succeeded" },
    )

    return measurement.copy {
      state = NEXT_MEASUREMENT_STATE
      results += resultInfo
    }
  }

  override fun ResultScope<Measurement>.buildResult(): Measurement {
    val measurement: Measurement = checkNotNull(transactionResult)
    if (alreadySet) {
      return measurement
    }
    return measurement.copy {
      updateTime = commitTimestamp.toProto()
      etag = ETags.computeETag(commitTimestamp)
    }
  }
}
