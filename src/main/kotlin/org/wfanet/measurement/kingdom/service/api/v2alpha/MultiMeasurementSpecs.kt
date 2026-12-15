// Copyright 2026 The Cross-Media Measurement Authors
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


package org.wfanet.measurement.kingdom.service.api.v2alpha

import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.EncryptionPublicKey
import org.wfanet.measurement.api.v2alpha.EventGroupKey
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.RequisitionSpec
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt
import org.wfanet.measurement.api.v2alpha.encryptionPublicKey
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.api.v2alpha.requisitionSpec
import org.wfanet.measurement.common.identity.externalIdToApiId
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.internal.kingdom.BaseVectorSpec as InternalBaseVectorSpec
import org.wfanet.measurement.internal.kingdom.EncryptionPublicKey as InternalEncryptionPublicKey
import org.wfanet.measurement.internal.kingdom.Measurement as InternalMeasurement
import org.wfanet.measurement.internal.kingdom.ModelLineKey as InternalModelLineKey
import org.wfanet.measurement.internal.kingdom.ReportingMetadata as InternalReportingMetadata
import org.wfanet.measurement.internal.kingdom.Requisition as InternalRequisition
import org.wfanet.measurement.internal.kingdom.VidSamplingInterval as InternalVidSamplingInterval

/**
 * Builders of the public API specs for an internal `Measurement` of type `MULTI`.
 *
 * Data Providers and Duchies each compute a fingerprint from the serialized specs, so every service
 * must build them here in order for the fingerprints to match.
 */
object MultiMeasurementSpecs {
  /** Builds the [MeasurementSpec] of [measurement]. */
  fun buildMeasurementSpec(measurement: InternalMeasurement): MeasurementSpec {
    val details = measurement.details
    return buildMeasurementSpec(
      measurement.modelLine,
      details.vidSamplingInterval,
      if (details.hasReportingMetadata()) details.reportingMetadata else null,
      details.measurementPublicKey,
    )
  }

  /** Builds the [MeasurementSpec] of the `Measurement` that [parentMeasurement] describes. */
  fun buildMeasurementSpec(
    parentMeasurement: InternalRequisition.ParentMeasurement
  ): MeasurementSpec {
    return buildMeasurementSpec(
      parentMeasurement.modelLine,
      parentMeasurement.vidSamplingInterval,
      if (parentMeasurement.hasReportingMetadata()) parentMeasurement.reportingMetadata else null,
      parentMeasurement.measurementPublicKey,
    )
  }

  private fun buildMeasurementSpec(
    internalModelLineKey: InternalModelLineKey,
    internalVidSamplingInterval: InternalVidSamplingInterval,
    internalReportingMetadata: InternalReportingMetadata?,
    internalMeasurementPublicKey: InternalEncryptionPublicKey,
  ): MeasurementSpec = measurementSpec {
    measurementPublicKey = internalMeasurementPublicKey.toEncryptionPublicKey().pack()
    vidSamplingInterval =
      MeasurementSpecKt.vidSamplingInterval {
        start = internalVidSamplingInterval.start
        width = internalVidSamplingInterval.width
      }
    multi = MeasurementSpec.MultiMeasurementSpec.getDefaultInstance()
    modelLine =
      ModelLineKey(
          externalIdToApiId(internalModelLineKey.externalModelProviderId),
          externalIdToApiId(internalModelLineKey.externalModelSuiteId),
          externalIdToApiId(internalModelLineKey.externalModelLineId),
        )
        .toName()
    if (internalReportingMetadata != null) {
      reportingMetadata =
        MeasurementSpecKt.reportingMetadata {
          report = internalReportingMetadata.report
          metric = internalReportingMetadata.metric
          basicReport = internalReportingMetadata.basicReport
          if (internalReportingMetadata.hasReportInterval()) {
            reportInterval = internalReportingMetadata.reportInterval
          }
        }
    }
  }

  /**
   * Builds the [RequisitionSpec] for a base vector.
   *
   * @param externalDataProviderId external ID of the `DataProvider` of the base vector
   * @param baseVectorSpec spec of the base vector
   * @param internalMeasurementPublicKey public key of the `Measurement`
   */
  fun buildRequisitionSpec(
    externalDataProviderId: Long,
    baseVectorSpec: InternalBaseVectorSpec,
    internalMeasurementPublicKey: InternalEncryptionPublicKey,
  ): RequisitionSpec {
    val dataProviderKey = DataProviderKey(externalIdToApiId(externalDataProviderId))
    return requisitionSpec {
      measurementPublicKey = internalMeasurementPublicKey.toEncryptionPublicKey().pack()
      events =
        RequisitionSpecKt.events {
          for (entry in baseVectorSpec.eventGroupsList) {
            eventGroups +=
              RequisitionSpecKt.eventGroupEntry {
                key =
                  EventGroupKey(
                      dataProviderKey.dataProviderId,
                      externalIdToApiId(entry.externalEventGroupId),
                    )
                    .toName()
                value =
                  RequisitionSpecKt.EventGroupEntryKt.value {
                    collectionInterval = entry.collectionInterval
                    if (entry.filter.isNotEmpty()) {
                      filter = RequisitionSpecKt.eventFilter { expression = entry.filter }
                    }
                  }
              }
          }
        }
    }
  }

  private fun InternalEncryptionPublicKey.toEncryptionPublicKey(): EncryptionPublicKey {
    val source = this
    return encryptionPublicKey {
      @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf enum fields are never null.
      format =
        when (source.format) {
          InternalEncryptionPublicKey.Format.TINK_KEYSET -> EncryptionPublicKey.Format.TINK_KEYSET
          InternalEncryptionPublicKey.Format.FORMAT_UNSPECIFIED ->
            EncryptionPublicKey.Format.FORMAT_UNSPECIFIED
          InternalEncryptionPublicKey.Format.UNRECOGNIZED ->
            error("Unrecognized EncryptionPublicKey format")
        }
      data = source.data
    }
  }
}
