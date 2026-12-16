/*
 * Copyright 2021 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.kingdom.service.api.v2alpha

import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.InvalidProtocolBufferException
import com.google.protobuf.kotlin.unpack
import com.google.protobuf.util.Timestamps
import com.google.rpc.errorInfo
import com.google.type.Interval
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span
import java.util.AbstractMap
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.math.min
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.api.v2alpha.BatchCreateMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.BatchCreateMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.BatchGetMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.BatchGetMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.CancelMeasurementRequest
import org.wfanet.measurement.api.v2alpha.CreateMeasurementRequest
import org.wfanet.measurement.api.v2alpha.DataProviderCertificateKey
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.DifferentialPrivacyParams
import org.wfanet.measurement.api.v2alpha.EncryptionPublicKey
import org.wfanet.measurement.api.v2alpha.EventGroupKey
import org.wfanet.measurement.api.v2alpha.GetMeasurementRequest
import org.wfanet.measurement.api.v2alpha.ListMeasurementsPageToken
import org.wfanet.measurement.api.v2alpha.ListMeasurementsPageTokenKt.previousPageEnd
import org.wfanet.measurement.api.v2alpha.ListMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.ListMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.Measurement.DataProviderEntry
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerCertificateKey
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerKey
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerPrincipal
import org.wfanet.measurement.api.v2alpha.MeasurementKey
import org.wfanet.measurement.api.v2alpha.MeasurementPrincipal
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementsGrpcKt.MeasurementsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.NoiseMechanism
import org.wfanet.measurement.api.v2alpha.RequisitionSpec
import org.wfanet.measurement.api.v2alpha.SignedMessage
import org.wfanet.measurement.api.v2alpha.batchCreateMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.batchGetMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.isA
import org.wfanet.measurement.api.v2alpha.listMeasurementsPageToken
import org.wfanet.measurement.api.v2alpha.listMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.principalFromCurrentContext
import org.wfanet.measurement.api.v2alpha.unpack
import org.wfanet.measurement.common.api.grpc.BatchSizeErrors
import org.wfanet.measurement.common.base64UrlDecode
import org.wfanet.measurement.common.base64UrlEncode
import org.wfanet.measurement.common.grpc.asRuntimeException
import org.wfanet.measurement.common.grpc.failGrpc
import org.wfanet.measurement.common.grpc.grpcRequire
import org.wfanet.measurement.common.grpc.grpcRequireNotNull
import org.wfanet.measurement.common.identity.ApiId
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.apiIdToExternalId
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.telemetry.ReportTracing
import org.wfanet.measurement.internal.kingdom.BaseVectorSpec as InternalBaseVectorSpec
import org.wfanet.measurement.internal.kingdom.BaseVectorSpecKt
import org.wfanet.measurement.internal.kingdom.CreateMeasurementRequest as InternalCreateMeasurementRequest
import org.wfanet.measurement.internal.kingdom.DataProviderCapabilities as InternalDataProviderCapabilities
import org.wfanet.measurement.internal.kingdom.DataProvidersGrpcKt.DataProvidersCoroutineStub as InternalDataProvidersCoroutineStub
import org.wfanet.measurement.internal.kingdom.EncryptionPublicKey as InternalEncryptionPublicKey
import org.wfanet.measurement.internal.kingdom.ErrorCode
import org.wfanet.measurement.internal.kingdom.Measurement as InternalMeasurement
import org.wfanet.measurement.internal.kingdom.Measurement.DataProviderValue
import org.wfanet.measurement.internal.kingdom.Measurement.View as InternalMeasurementView
import org.wfanet.measurement.internal.kingdom.MeasurementKt.baseVector
import org.wfanet.measurement.internal.kingdom.MeasurementKt.dataProviderValue
import org.wfanet.measurement.internal.kingdom.MeasurementsGrpcKt.MeasurementsCoroutineStub as InternalMeasurementsCoroutineStub
import org.wfanet.measurement.internal.kingdom.ProtocolConfig as InternalProtocolConfig
import org.wfanet.measurement.internal.kingdom.ProtocolConfig
import org.wfanet.measurement.internal.kingdom.ProtocolConfigKt
import org.wfanet.measurement.internal.kingdom.StreamMeasurementsRequest
import org.wfanet.measurement.internal.kingdom.StreamMeasurementsRequestKt
import org.wfanet.measurement.internal.kingdom.StreamMeasurementsRequestKt.filter
import org.wfanet.measurement.internal.kingdom.baseVectorSpec
import org.wfanet.measurement.internal.kingdom.batchCreateMeasurementsRequest
import org.wfanet.measurement.internal.kingdom.batchGetDataProvidersRequest
import org.wfanet.measurement.internal.kingdom.batchGetMeasurementsRequest
import org.wfanet.measurement.internal.kingdom.cancelMeasurementRequest
import org.wfanet.measurement.internal.kingdom.copy as internalCopy
import org.wfanet.measurement.internal.kingdom.createMeasurementRequest as internalCreateMeasurementRequest
import org.wfanet.measurement.internal.kingdom.getMeasurementRequest
import org.wfanet.measurement.internal.kingdom.measurementKey
import org.wfanet.measurement.internal.kingdom.protocolConfig
import org.wfanet.measurement.internal.kingdom.streamMeasurementsRequest
import org.wfanet.measurement.kingdom.deploy.common.HmssProtocolConfig
import org.wfanet.measurement.kingdom.deploy.common.Llv2ProtocolConfig
import org.wfanet.measurement.kingdom.deploy.common.RoLlv2ProtocolConfig
import org.wfanet.measurement.kingdom.deploy.common.TrusTeeProtocolConfig
import org.wfanet.measurement.reporting.service.api.v2alpha.BasicReportKey
import org.wfanet.measurement.reporting.service.api.v2alpha.MetricKey
import org.wfanet.measurement.reporting.service.api.v2alpha.ReportKey

private const val DEFAULT_PAGE_SIZE = 50
private const val MAX_PAGE_SIZE = 1000
private const val MAX_BATCH_SIZE = 50

private const val MISSING_RESOURCE_NAME_ERROR = "Resource name is either unspecified or invalid"

class MeasurementsService(
  private val internalMeasurementsStub: InternalMeasurementsCoroutineStub,
  private val internalDataProvidersStub: InternalDataProvidersCoroutineStub,
  private val noiseMechanisms: List<NoiseMechanism>,
  private val reachOnlyLlV2Enabled: Boolean = false,
  private val hmssEnabled: Boolean = false,
  private val hmssEnabledMeasurementConsumers: List<String> = emptyList(),
  private val trusTeeEnabled: Boolean = false,
  private val trusTeeEnabledMeasurementConsumers: List<String> = emptyList(),
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : MeasurementsCoroutineImplBase(coroutineContext) {

  override suspend fun getMeasurement(request: GetMeasurementRequest): Measurement {
    val authenticatedMeasurementConsumerKey = getAuthenticatedMeasurementConsumerKey()

    val key =
      grpcRequireNotNull(MeasurementKey.fromName(request.name)) { MISSING_RESOURCE_NAME_ERROR }

    if (authenticatedMeasurementConsumerKey.measurementConsumerId != key.measurementConsumerId) {
      failGrpc(Status.PERMISSION_DENIED) {
        "Cannot get a Measurement from another MeasurementConsumer"
      }
    }

    val internalGetMeasurementRequest = getMeasurementRequest {
      externalMeasurementId = apiIdToExternalId(key.measurementId)
      externalMeasurementConsumerId = apiIdToExternalId(key.measurementConsumerId)
    }

    val internalMeasurement =
      try {
        internalMeasurementsStub.getMeasurement(internalGetMeasurementRequest)
      } catch (ex: StatusException) {
        when (ex.status.code) {
          Status.Code.NOT_FOUND -> throw Status.NOT_FOUND.toExternalStatusRuntimeException(ex)
          else -> throw Status.UNKNOWN.toExternalStatusRuntimeException(ex)
        }
      }

    return internalMeasurement.toMeasurement()
  }

  override suspend fun createMeasurement(request: CreateMeasurementRequest): Measurement {
    return ReportTracing.traceSuspending(
      spanName = "kingdom.measurement.create",
      attributes = measurementCreationTraceAttributes(request),
    ) {
      val authenticatedPrincipal: MeasurementPrincipal = principalFromCurrentContext
      val parentKey =
        grpcRequireNotNull(MeasurementConsumerKey.fromName(request.parent)) {
          "parent is either unspecified or invalid"
        }
      val measurement = createMeasurementInternal(request, authenticatedPrincipal, parentKey)
      Span.current()
        .setAttribute(ReportTraceAttributes.MEASUREMENT_NAME, measurement.name)
        .setAttribute(ReportTraceAttributes.MEASUREMENT_STATE, measurement.state.name)
        .setAttribute(ReportTraceAttributes.OUTCOME, "accepted")
      measurement
    }
  }

  private suspend fun createMeasurementInternal(
    request: CreateMeasurementRequest,
    authenticatedPrincipal: MeasurementPrincipal,
    parentKey: MeasurementConsumerKey,
  ): Measurement {
    if (parentKey != authenticatedPrincipal.resourceKey) {
      failGrpc(Status.PERMISSION_DENIED) {
        "Cannot create a Measurement for another MeasurementConsumer"
      }
    }

    // The vectors of a Measurement of type MULTI are validated with the rest of its fields.
    if (!request.measurement.isMultiMeasurement) {
      grpcRequire(request.measurement.dataProvidersList.isNotEmpty()) {
        "measurement.data_providers is empty"
      }
    }

    val externalDataProviderIds: List<ExternalId> =
      request.measurement.dataProviderNames.distinct().map { dataProviderName ->
        val key =
          grpcRequireNotNull(DataProviderKey.fromName(dataProviderName)) {
            "DataProvider resource name unspecified or invalid"
          }
        ApiId(key.dataProviderId).externalId
      }
    val dataProviderCapabilities: List<InternalDataProviderCapabilities> =
      try {
          internalDataProvidersStub.batchGetDataProviders(
            batchGetDataProvidersRequest {
              this.externalDataProviderIds += externalDataProviderIds.map { it.value }
            }
          )
        } catch (e: StatusException) {
          throw when (e.status.code) {
              Status.Code.NOT_FOUND -> Status.NOT_FOUND.withDescription("DataProvider not found")
              Status.Code.DEADLINE_EXCEEDED -> Status.DEADLINE_EXCEEDED
              Status.Code.INTERNAL -> Status.INTERNAL
              else -> Status.UNKNOWN
            }
            .withCause(e)
            .asRuntimeException()
        }
        .dataProvidersList
        .map { it.details.capabilities }

    // TODO(@SanjayVas): Check required capabilities once we have any.

    val internalRequest =
      request.buildInternalCreateMeasurementRequest(
        dataProviderCapabilities,
        parentKey,
        "measurement",
      )

    val internalMeasurement =
      try {
        internalMeasurementsStub.createMeasurement(internalRequest)
      } catch (ex: StatusException) {
        when (ex.status.code) {
          Status.Code.INVALID_ARGUMENT ->
            throw Status.INVALID_ARGUMENT.toExternalStatusRuntimeException(ex)
          Status.Code.FAILED_PRECONDITION ->
            throw Status.FAILED_PRECONDITION.toExternalStatusRuntimeException(ex)
          Status.Code.NOT_FOUND -> throw Status.NOT_FOUND.toExternalStatusRuntimeException(ex)
          else -> throw Status.UNKNOWN.toExternalStatusRuntimeException(ex)
        }
      }

    return internalMeasurement.toMeasurement()
  }

  override suspend fun listMeasurements(
    request: ListMeasurementsRequest
  ): ListMeasurementsResponse {
    val authenticatedMeasurementConsumerKey = getAuthenticatedMeasurementConsumerKey()

    val listMeasurementsPageToken = request.toListMeasurementsPageToken()

    if (
      apiIdToExternalId(authenticatedMeasurementConsumerKey.measurementConsumerId) !=
        listMeasurementsPageToken.externalMeasurementConsumerId
    ) {
      failGrpc(Status.PERMISSION_DENIED) {
        "Cannot list Measurements for other MeasurementConsumers"
      }
    }

    val results: List<InternalMeasurement> =
      internalMeasurementsStub
        .streamMeasurements(listMeasurementsPageToken.toStreamMeasurementsRequest())
        .toList()

    if (results.isEmpty()) {
      return ListMeasurementsResponse.getDefaultInstance()
    }

    return listMeasurementsResponse {
      measurements +=
        results.subList(0, min(results.size, listMeasurementsPageToken.pageSize)).map {
          internalMeasurement ->
          internalMeasurement.toMeasurement()
        }
      if (results.size > listMeasurementsPageToken.pageSize) {
        val lastReturnedMeasurement = results[listMeasurementsPageToken.pageSize - 1]
        val pageToken =
          listMeasurementsPageToken.copy {
            lastMeasurement = previousPageEnd {
              updateTime = lastReturnedMeasurement.updateTime
              externalMeasurementId = lastReturnedMeasurement.externalMeasurementId
            }
          }
        nextPageToken = pageToken.toByteArray().base64UrlEncode()
      }
    }
  }

  override suspend fun cancelMeasurement(request: CancelMeasurementRequest): Measurement =
    ReportTracing.traceSuspending(
      spanName = "kingdom.measurement.cancel",
      attributes =
        Attributes.builder()
          .put(ReportTraceAttributes.MEASUREMENT_NAME, request.name)
          .put(ReportTraceAttributes.LIFECYCLE_STAGE, "measurement_cancellation")
          .put(
            ReportTraceAttributes.CANCELLATION_ORIGIN,
            ReportTraceAttributes.API_CANCELLATION_ORIGIN,
          )
          .put(ReportTraceAttributes.OUTCOME, "started")
          .build(),
    ) {
      val authenticatedMeasurementConsumerKey = getAuthenticatedMeasurementConsumerKey()

      val key =
        grpcRequireNotNull(MeasurementKey.fromName(request.name)) { MISSING_RESOURCE_NAME_ERROR }

      if (authenticatedMeasurementConsumerKey.measurementConsumerId != key.measurementConsumerId) {
        failGrpc(Status.PERMISSION_DENIED) {
          "Cannot cancel a Measurement for another MeasurementConsumer"
        }
      }

      val internalCancelMeasurementRequest = cancelMeasurementRequest {
        externalMeasurementId = apiIdToExternalId(key.measurementId)
        externalMeasurementConsumerId = apiIdToExternalId(key.measurementConsumerId)
      }

      val internalMeasurement =
        try {
          internalMeasurementsStub.cancelMeasurement(internalCancelMeasurementRequest)
        } catch (ex: StatusException) {
          when (ex.status.code) {
            Status.Code.INVALID_ARGUMENT ->
              throw Status.INVALID_ARGUMENT.toExternalStatusRuntimeException(ex)
            Status.Code.NOT_FOUND -> throw Status.NOT_FOUND.toExternalStatusRuntimeException(ex)
            Status.Code.FAILED_PRECONDITION ->
              throw Status.FAILED_PRECONDITION.toExternalStatusRuntimeException(ex)
            else -> throw Status.UNKNOWN.toExternalStatusRuntimeException(ex)
          }
        }

      val measurement = internalMeasurement.toMeasurement()
      val measurementSpec: MeasurementSpec = measurement.effectiveMeasurementSpec
      Span.current()
        .setAllAttributes(ReportTraceAttributes.fromMeasurementSpec(measurementSpec))
        .setAttribute(ReportTraceAttributes.MEASUREMENT_STATE, measurement.state.name)
        .setAttribute(ReportTraceAttributes.OUTCOME, "accepted")
      measurement
    }

  override suspend fun batchCreateMeasurements(
    request: BatchCreateMeasurementsRequest
  ): BatchCreateMeasurementsResponse {
    return try {
      val authenticatedMeasurementConsumerKey = getAuthenticatedMeasurementConsumerKey()
      val parentKey =
        grpcRequireNotNull(MeasurementConsumerKey.fromName(request.parent)) {
          "parent is either unspecified or invalid"
        }
      batchCreateMeasurementsInternal(request, authenticatedMeasurementConsumerKey, parentKey)
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      for (createMeasurementRequest in request.requestsList) {
        ReportTracing.recordFailure(
          spanName = "kingdom.measurement.creation_failed",
          attributes = measurementCreationTraceAttributes(createMeasurementRequest),
          error = e,
        )
      }
      throw e
    }
  }

  private suspend fun batchCreateMeasurementsInternal(
    request: BatchCreateMeasurementsRequest,
    authenticatedMeasurementConsumerKey: MeasurementConsumerKey,
    parentKey: MeasurementConsumerKey,
  ): BatchCreateMeasurementsResponse {
    if (parentKey != authenticatedMeasurementConsumerKey) {
      failGrpc(Status.PERMISSION_DENIED) {
        "Cannot create a Measurement for another MeasurementConsumer"
      }
    }

    if (request.requestsList.isEmpty()) {
      failGrpc { "requests is empty." }
    }

    if (request.requestsList.size > MAX_BATCH_SIZE) {
      failGrpc { "Number of elements in requests exceeds the maximum batch size." }
    }

    val allExternalDataProviderIds: List<ExternalId> =
      request.requestsList
        .flatMap { it.measurement.dataProviderNames }
        .distinct()
        .map { dataProviderName ->
          val key =
            grpcRequireNotNull(DataProviderKey.fromName(dataProviderName)) {
              "DataProvider resource name unspecified or invalid"
            }
          ApiId(key.dataProviderId).externalId
        }
    val allDataProviderCapabilities: Map<ExternalId, InternalDataProviderCapabilities> =
      try {
          internalDataProvidersStub.batchGetDataProviders(
            batchGetDataProvidersRequest {
              this.externalDataProviderIds += allExternalDataProviderIds.map { it.value }
            }
          )
        } catch (e: StatusException) {
          throw when (e.status.code) {
              Status.Code.NOT_FOUND -> Status.NOT_FOUND.withDescription("DataProvider not found")
              Status.Code.DEADLINE_EXCEEDED -> Status.DEADLINE_EXCEEDED
              Status.Code.INTERNAL -> Status.INTERNAL
              else -> Status.UNKNOWN
            }
            .withCause(e)
            .asRuntimeException()
        }
        .dataProvidersList
        .associateBy { ExternalId(it.externalDataProviderId) }
        .mapValues { it.value.details.capabilities }

    // TODO(@SanjayVas): Check required capabilities once we have any.

    val internalCreateMeasurementRequests = mutableListOf<InternalCreateMeasurementRequest>()
    var isParentEmpty = false
    var isParentNotEmpty = false
    for ((index, createMeasurementRequest) in request.requestsList.withIndex()) {
      if (createMeasurementRequest.parent.isEmpty()) {
        if (isParentNotEmpty) {
          failGrpc(Status.INVALID_ARGUMENT) {
            "Every parent in all child requests must match all other child requests."
          }
        }
        isParentEmpty = true
      } else {
        if (isParentEmpty) {
          failGrpc(Status.INVALID_ARGUMENT) {
            "Every parent in all child requests must match all other child requests."
          }
        }
        isParentNotEmpty = true

        val childParentKey =
          grpcRequireNotNull(MeasurementConsumerKey.fromName(createMeasurementRequest.parent)) {
            "Child request parent is invalid."
          }

        if (childParentKey != parentKey) {
          failGrpc(Status.INVALID_ARGUMENT) {
            "Child request parent does not match parent in parent request."
          }
        }
      }

      val externalDataProviderIds: Set<ExternalId> =
        createMeasurementRequest.measurement.dataProviderNames
          .map { ApiId(DataProviderKey.fromName(it)!!.dataProviderId).externalId }
          .toSet()
      val internalCreateMeasurementRequest =
        createMeasurementRequest.buildInternalCreateMeasurementRequest(
          allDataProviderCapabilities.filterKeys { it in externalDataProviderIds }.values,
          parentKey,
          "requests[$index].measurement",
        )
      internalCreateMeasurementRequests.add(internalCreateMeasurementRequest)
    }

    val internalMeasurements =
      try {
        internalMeasurementsStub
          .batchCreateMeasurements(
            batchCreateMeasurementsRequest {
              externalMeasurementConsumerId = apiIdToExternalId(parentKey.measurementConsumerId)
              requests += internalCreateMeasurementRequests
            }
          )
          .measurementsList
      } catch (ex: StatusException) {
        if (BatchSizeErrors.isMessageSizeError(ex)) {
          throw BatchSizeErrors.asPublicException(ex)
        }
        when (ex.status.code) {
          Status.Code.INVALID_ARGUMENT ->
            throw Status.INVALID_ARGUMENT.toExternalStatusRuntimeException(ex)
          Status.Code.FAILED_PRECONDITION ->
            throw Status.FAILED_PRECONDITION.toExternalStatusRuntimeException(ex)
          Status.Code.NOT_FOUND -> throw Status.NOT_FOUND.toExternalStatusRuntimeException(ex)
          else -> throw Status.UNKNOWN.toExternalStatusRuntimeException(ex)
        }
      }

    return batchCreateMeasurementsResponse {
      for ((index, internalMeasurement) in internalMeasurements.withIndex()) {
        measurements +=
          recordMeasurementCreation(
            internalMeasurement.toMeasurement(),
            request.requestsList.getOrNull(index)?.requestId.orEmpty(),
          )
      }
    }
  }

  override suspend fun batchGetMeasurements(
    request: BatchGetMeasurementsRequest
  ): BatchGetMeasurementsResponse {
    val authenticatedMeasurementConsumerKey = getAuthenticatedMeasurementConsumerKey()

    val parentKey =
      grpcRequireNotNull(MeasurementConsumerKey.fromName(request.parent)) {
        "parent is either unspecified or invalid"
      }

    if (parentKey != authenticatedMeasurementConsumerKey) {
      failGrpc(Status.PERMISSION_DENIED) {
        "Cannot get a Measurement from another MeasurementConsumer"
      }
    }

    if (request.namesList.isEmpty()) {
      failGrpc { "names is empty." }
    }

    if (request.namesList.size > MAX_BATCH_SIZE) {
      failGrpc { "Number of elements in names exceeds the maximum batch size." }
    }

    val externalMeasurementConsumerId = apiIdToExternalId(parentKey.measurementConsumerId)
    val externalMeasurementIds = mutableListOf<Long>()
    for (name in request.namesList) {
      val key = grpcRequireNotNull(MeasurementKey.fromName(name)) { "name is invalid." }

      if (authenticatedMeasurementConsumerKey != key.parentKey) {
        failGrpc(Status.INVALID_ARGUMENT) {
          "MeasurementConsumer in name does not match parent MeasurementConsumer."
        }
      }

      externalMeasurementIds.add(apiIdToExternalId(key.measurementId))
    }

    val internalMeasurements =
      try {
        internalMeasurementsStub
          .batchGetMeasurements(
            batchGetMeasurementsRequest {
              this.externalMeasurementConsumerId = externalMeasurementConsumerId
              this.externalMeasurementIds += externalMeasurementIds
            }
          )
          .measurementsList
      } catch (ex: StatusException) {
        if (BatchSizeErrors.isMessageSizeError(ex)) {
          throw BatchSizeErrors.asPublicException(ex)
        }
        when (ex.status.code) {
          Status.Code.NOT_FOUND -> throw Status.NOT_FOUND.toExternalStatusRuntimeException(ex)
          else -> throw Status.UNKNOWN.toExternalStatusRuntimeException(ex)
        }
      }

    return batchGetMeasurementsResponse {
      measurements += internalMeasurements.map { it.toMeasurement() }
    }
  }

  /**
   * The TrusTEE config to offer for a `Measurement` on these `DataProvider`s, or `null` if neither
   * the configured mechanism nor any fallback is supported by all of them.
   *
   * Prefers [TrusTeeProtocolConfig.protocolConfig]'s own mechanism, then walks
   * [TrusTeeProtocolConfig.fallbackNoiseMechanisms] in order. Only the mechanism varies, so
   * `result_minimum_thresholds` does not depend on `DataProvider` capabilities. A deployment that
   * configures no fallback keeps the previous behavior: TrusTEE is not offered and selection falls
   * through to the next protocol.
   */
  private fun Collection<InternalDataProviderCapabilities>.selectTrusTeeProtocolConfig(
    measurementConsumerName: String
  ): InternalProtocolConfig.TrusTee? {
    if (measurementConsumerName !in trusTeeEnabledMeasurementConsumers && !trusTeeEnabled) {
      return null
    }
    if (!all { it.trusTeeSupported }) {
      return null
    }
    val protocolConfig = TrusTeeProtocolConfig.protocolConfig
    if (supportNoiseMechanism(protocolConfig.noiseMechanism)) {
      return protocolConfig
    }
    val fallbackNoiseMechanism =
      TrusTeeProtocolConfig.fallbackNoiseMechanisms.firstOrNull { supportNoiseMechanism(it) }
        ?: return null
    return protocolConfig.internalCopy { noiseMechanism = fallbackNoiseMechanism }
  }

  /**
   * Whether every `DataProvider` supports [noiseMechanism].
   *
   * The public API also declares `noise_mechanism_none_supported`, which is not propagated to the
   * internal API and not enforced anywhere in this repo, so NONE is treated as supported.
   * See #4347.
   */
  private fun Collection<InternalDataProviderCapabilities>.supportNoiseMechanism(
    noiseMechanism: InternalProtocolConfig.NoiseMechanism
  ): Boolean {
    @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Proto enum fields are never null.
    return when (noiseMechanism) {
      InternalProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE ->
        all { it.noiseMechanismDeterministicTruncatedLaplaceSupported }
      InternalProtocolConfig.NoiseMechanism.NONE,
      InternalProtocolConfig.NoiseMechanism.GEOMETRIC,
      InternalProtocolConfig.NoiseMechanism.DISCRETE_GAUSSIAN,
      InternalProtocolConfig.NoiseMechanism.CONTINUOUS_LAPLACE,
      InternalProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN -> true
      InternalProtocolConfig.NoiseMechanism.NOISE_MECHANISM_UNSPECIFIED,
      InternalProtocolConfig.NoiseMechanism.UNRECOGNIZED -> error("Invalid internal NoiseMechanism")
    }
  }

  private fun buildInternalProtocolConfig(
    measurementSpec: MeasurementSpec,
    dataProviderCapabilities: Collection<InternalDataProviderCapabilities>,
    measurementConsumerName: String,
  ): InternalProtocolConfig {
    val dataProvidersCount = dataProviderCapabilities.size
    val internalNoiseMechanisms = noiseMechanisms.map { it.toInternal() }
    @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Proto enum fields are never null.
    return when (measurementSpec.measurementTypeCase) {
      MeasurementSpec.MeasurementTypeCase.REACH -> {
        if (dataProvidersCount == 1) {
          protocolConfig {
            direct =
              ProtocolConfigKt.direct {
                this.noiseMechanisms += internalNoiseMechanisms
                customDirectMethodology =
                  InternalProtocolConfig.Direct.CustomDirectMethodology.getDefaultInstance()
                deterministicCountDistinct =
                  InternalProtocolConfig.Direct.DeterministicCountDistinct.getDefaultInstance()
                liquidLegionsCountDistinct =
                  InternalProtocolConfig.Direct.LiquidLegionsCountDistinct.getDefaultInstance()
              }
          }
        } else {
          val trusTeeProtocolConfig =
            dataProviderCapabilities.selectTrusTeeProtocolConfig(measurementConsumerName)
          if (trusTeeProtocolConfig != null) {
            protocolConfig {
              externalProtocolConfigId = TrusTeeProtocolConfig.NAME
              trusTee = trusTeeProtocolConfig
            }
          } else if (
            (measurementConsumerName in hmssEnabledMeasurementConsumers || hmssEnabled) &&
              dataProviderCapabilities.all { it.honestMajorityShareShuffleSupported }
          ) {
            protocolConfig {
              externalProtocolConfigId = HmssProtocolConfig.NAME
              honestMajorityShareShuffle = HmssProtocolConfig.protocolConfig
            }
          } else if (reachOnlyLlV2Enabled) {
            protocolConfig {
              externalProtocolConfigId = RoLlv2ProtocolConfig.NAME
              reachOnlyLiquidLegionsV2 = RoLlv2ProtocolConfig.protocolConfig
            }
          } else {
            protocolConfig {
              externalProtocolConfigId = Llv2ProtocolConfig.NAME
              liquidLegionsV2 = Llv2ProtocolConfig.protocolConfig
            }
          }
        }
      }
      MeasurementSpec.MeasurementTypeCase.REACH_AND_FREQUENCY -> {
        if (dataProvidersCount == 1) {
          protocolConfig {
            direct =
              ProtocolConfigKt.direct {
                this.noiseMechanisms += internalNoiseMechanisms
                customDirectMethodology =
                  InternalProtocolConfig.Direct.CustomDirectMethodology.getDefaultInstance()
                deterministicCountDistinct =
                  InternalProtocolConfig.Direct.DeterministicCountDistinct.getDefaultInstance()
                liquidLegionsCountDistinct =
                  InternalProtocolConfig.Direct.LiquidLegionsCountDistinct.getDefaultInstance()
                deterministicDistribution =
                  InternalProtocolConfig.Direct.DeterministicDistribution.getDefaultInstance()
                liquidLegionsDistribution =
                  InternalProtocolConfig.Direct.LiquidLegionsDistribution.getDefaultInstance()
              }
          }
        } else {
          val trusTeeProtocolConfig =
            dataProviderCapabilities.selectTrusTeeProtocolConfig(measurementConsumerName)
          if (trusTeeProtocolConfig != null) {
            protocolConfig {
              externalProtocolConfigId = TrusTeeProtocolConfig.NAME
              trusTee = trusTeeProtocolConfig
            }
          } else if (
            (measurementConsumerName in hmssEnabledMeasurementConsumers || hmssEnabled) &&
              dataProviderCapabilities.all { it.honestMajorityShareShuffleSupported }
          ) {
            protocolConfig {
              externalProtocolConfigId = HmssProtocolConfig.NAME
              honestMajorityShareShuffle = HmssProtocolConfig.protocolConfig
            }
          } else {
            protocolConfig {
              externalProtocolConfigId = Llv2ProtocolConfig.NAME
              liquidLegionsV2 = Llv2ProtocolConfig.protocolConfig
            }
          }
        }
      }
      MeasurementSpec.MeasurementTypeCase.IMPRESSION -> {
        protocolConfig {
          direct =
            ProtocolConfigKt.direct {
              this.noiseMechanisms += internalNoiseMechanisms
              customDirectMethodology =
                InternalProtocolConfig.Direct.CustomDirectMethodology.getDefaultInstance()
              deterministicCount =
                InternalProtocolConfig.Direct.DeterministicCount.getDefaultInstance()
            }
        }
      }
      MeasurementSpec.MeasurementTypeCase.DURATION -> {
        protocolConfig {
          direct =
            ProtocolConfigKt.direct {
              this.noiseMechanisms += internalNoiseMechanisms
              customDirectMethodology =
                InternalProtocolConfig.Direct.CustomDirectMethodology.getDefaultInstance()
              deterministicSum = InternalProtocolConfig.Direct.DeterministicSum.getDefaultInstance()
            }
        }
      }
      MeasurementSpec.MeasurementTypeCase.POPULATION -> {
        protocolConfig {
          direct =
            ProtocolConfigKt.direct {
              this.noiseMechanisms += internalNoiseMechanisms
              deterministicCount =
                InternalProtocolConfig.Direct.DeterministicCount.getDefaultInstance()
            }
        }
      }
      MeasurementSpec.MeasurementTypeCase.MULTI ->
        error("Measurements of type MULTI are built by buildInternalCreateMultiMeasurementRequest.")
      MeasurementSpec.MeasurementTypeCase.MEASUREMENTTYPE_NOT_SET ->
        error("MeasurementType not set.")
    }
  }

  private fun CreateMeasurementRequest.buildInternalCreateMeasurementRequest(
    dataProviderCapabilities: Collection<InternalDataProviderCapabilities>,
    parentKey: MeasurementConsumerKey,
    measurementFieldPath: String,
  ): InternalCreateMeasurementRequest {
    if (measurement.isMultiMeasurement) {
      return buildInternalCreateMultiMeasurementRequest(
        dataProviderCapabilities,
        parentKey,
        measurementFieldPath,
      )
    }
    val measurementConsumerCertificateKey = getMeasurementConsumerCertificateKey(parentKey)

    grpcRequire(measurement.hasMeasurementSpec()) { "measurement_spec is unspecified" }

    val measurementSpec: MeasurementSpec =
      try {
        measurement.measurementSpec.unpack()
      } catch (e: InvalidProtocolBufferException) {
        throw Status.INVALID_ARGUMENT.withCause(e)
          .withDescription("measurement.measurement_spec does not contain a valid MeasurementSpec")
          .asRuntimeException()
      }
    measurementSpec.validate("$measurementFieldPath.measurement_spec")
    measurementSpec.validateReportingMetadata(parentKey)

    grpcRequire(measurement.dataProvidersList.isNotEmpty()) { "Data Providers list is empty" }
    val dataProviderValues: Map<ExternalId, DataProviderValue> = buildMap {
      for (dataProviderEntry in measurement.dataProvidersList) {
        val mapEntry: Map.Entry<ExternalId, DataProviderValue> =
          dataProviderEntry.toValidatedInternalMapEntry()
        grpcRequire(!containsKey(mapEntry.key)) {
          "Duplicated keys found in measurement.data_providers."
        }
        put(mapEntry.key, mapEntry.value)
      }
    }

    grpcRequire(measurementSpec.nonceHashesCount == measurement.dataProvidersCount) {
      "nonce_hash list size is not equal to the data_providers list size."
    }

    val internalProtocolConfig =
      buildInternalProtocolConfig(measurementSpec, dataProviderCapabilities, parentKey.toName())
    validateSamplingInterval(measurementSpec, internalProtocolConfig)

    val internalMeasurement =
      measurement.toInternal(
        measurementConsumerCertificateKey,
        dataProviderValues,
        internalProtocolConfig,
      )

    val requestId = this.requestId

    return internalCreateMeasurementRequest {
      measurement = internalMeasurement
      this.requestId = requestId
    }
  }

  private fun CreateMeasurementRequest.buildInternalCreateMultiMeasurementRequest(
    dataProviderCapabilities: Collection<InternalDataProviderCapabilities>,
    parentKey: MeasurementConsumerKey,
    measurementFieldPath: String,
  ): InternalCreateMeasurementRequest {
    val measurementConsumerCertificateKey = getMeasurementConsumerCertificateKey(parentKey)

    grpcRequire(!measurement.hasMeasurementSpec()) {
      "$measurementFieldPath.measurement_spec must not be set for a Measurement of type MULTI"
    }
    grpcRequire(measurement.dataProvidersList.isEmpty()) {
      "$measurementFieldPath.data_providers must be empty for a Measurement of type MULTI"
    }
    grpcRequire(measurement.hasUnsignedMeasurementSpec()) {
      "$measurementFieldPath.unsigned_measurement_spec is unspecified"
    }
    val measurementSpec: MeasurementSpec = measurement.unsignedMeasurementSpec
    grpcRequire(measurementSpec.hasMulti()) {
      "$measurementFieldPath.unsigned_measurement_spec must be of type multi"
    }
    measurementSpec.validate("$measurementFieldPath.unsigned_measurement_spec")
    measurementSpec.validateReportingMetadata(parentKey)

    grpcRequire(measurement.hasMultiMeasurement()) {
      "$measurementFieldPath.multi_measurement is unspecified"
    }
    val internalMeasurementPublicKey: InternalEncryptionPublicKey =
      try {
        measurementSpec.measurementPublicKey.unpack<EncryptionPublicKey>().toInternal()
      } catch (e: IllegalArgumentException) {
        throw Status.INVALID_ARGUMENT.withCause(e).withDescription(e.message).asRuntimeException()
      }
    val internalBaseVectors: List<InternalMeasurement.BaseVector> =
      measurement.multiMeasurement.toValidatedInternalBaseVectors(
        "$measurementFieldPath.multi_measurement",
        measurementSpec.measurementPublicKey,
      )
    grpcRequire(measurement.multiMeasurement.queriesList.isNotEmpty()) {
      "$measurementFieldPath.multi_measurement.queries is empty"
    }
    // TODO(world-federation-of-advertisers/cross-media-measurement#5244): Reject queries with VID
    // filter reach clauses, which the TrusTEE v2 Mill does not support, before creating
    // Requisitions.

    if (!dataProviderCapabilities.all { it.trusTeeV2Supported }) {
      failGrpc(Status.FAILED_PRECONDITION) { "Not every DataProvider supports TrusTEE v2" }
    }
    val internalProtocolConfig = protocolConfig {
      trusTeeV2 = InternalProtocolConfig.TrusTeeV2.getDefaultInstance()
    }
    validateSamplingInterval(measurementSpec, internalProtocolConfig)

    // The Kingdom pins the PopulationSpec of the model line's latest ModelRollout at creation.
    val modelLineKey: ModelLineKey =
      grpcRequireNotNull(ModelLineKey.fromName(measurementSpec.modelLine)) {
        "$measurementFieldPath.unsigned_measurement_spec.model_line is unspecified or invalid"
      }
    val internalMeasurement =
      measurement.toInternalMultiMeasurement(
        measurementConsumerCertificateKey,
        modelLineKey,
        internalMeasurementPublicKey,
        internalBaseVectors,
        internalProtocolConfig,
      )

    val requestId = this.requestId
    return internalCreateMeasurementRequest {
      measurement = internalMeasurement
      this.requestId = requestId
    }
  }

  private fun CreateMeasurementRequest.getMeasurementConsumerCertificateKey(
    parentKey: MeasurementConsumerKey
  ): MeasurementConsumerCertificateKey {
    val measurementConsumerCertificateKey =
      grpcRequireNotNull(
        MeasurementConsumerCertificateKey.fromName(measurement.measurementConsumerCertificate)
      ) {
        "measurement_consumer_certificate is either unspecified or invalid"
      }
    grpcRequire(
      measurementConsumerCertificateKey.measurementConsumerId == parentKey.measurementConsumerId
    ) {
      "measurement_consumer_certificate does not belong to $parent"
    }
    return measurementConsumerCertificateKey
  }

  private fun measurementCreationTraceAttributes(request: CreateMeasurementRequest): Attributes {
    return Attributes.builder()
      .put(ReportTraceAttributes.LIFECYCLE_STAGE, "measurement_creation")
      .put(ReportTraceAttributes.OUTCOME, "started")
      .also { builder ->
        if (request.requestId.isNotEmpty()) {
          builder.put(ReportTraceAttributes.MEASUREMENT_REQUEST_ID, request.requestId)
        }
        val measurementSpec =
          runCatching { request.measurement.effectiveMeasurementSpec }.getOrNull()
        if (measurementSpec != null) {
          builder.putAll(ReportTraceAttributes.fromMeasurementSpec(measurementSpec))
        }
      }
      .build()
  }

  private fun recordMeasurementCreation(measurement: Measurement, requestId: String): Measurement {
    val measurementSpec: MeasurementSpec = measurement.effectiveMeasurementSpec
    val attributes =
      Attributes.builder()
        .putAll(ReportTraceAttributes.fromMeasurementSpec(measurementSpec))
        .put(ReportTraceAttributes.MEASUREMENT_NAME, measurement.name)
        .put(ReportTraceAttributes.LIFECYCLE_STAGE, "measurement_creation")
        .put(ReportTraceAttributes.OUTCOME, "accepted")
        .also { builder ->
          if (requestId.isNotEmpty()) {
            builder.put(ReportTraceAttributes.MEASUREMENT_REQUEST_ID, requestId)
          }
        }
        .build()
    ReportTracing.recordSuccess("kingdom.measurement.created", attributes)
    return measurement
  }
}

/** Whether this [Measurement] is of type `MULTI`. */
private val Measurement.isMultiMeasurement: Boolean
  get() = hasUnsignedMeasurementSpec() || hasMultiMeasurement()

/** Resource names of the `DataProvider`s this [Measurement] names, possibly with duplicates. */
private val Measurement.dataProviderNames: List<String>
  get() =
    if (isMultiMeasurement) {
      multiMeasurement.dataProviderVectorsList.map { it.dataProvider }
    } else {
      dataProvidersList.map { it.key }
    }

/** The [MeasurementSpec] of this [Measurement], whether signed or unsigned. */
private val Measurement.effectiveMeasurementSpec: MeasurementSpec
  get() =
    if (hasUnsignedMeasurementSpec()) unsignedMeasurementSpec
    else measurementSpec.unpack<MeasurementSpec>()

/**
 * Validates this [Measurement.MultiMeasurement]'s `data_provider_vectors` and converts them to
 * internal base vectors.
 *
 * @param measurementPublicKey the `MeasurementSpec`'s measurement public key
 */
private fun Measurement.MultiMeasurement.toValidatedInternalBaseVectors(
  fieldPath: String,
  measurementPublicKey: ProtoAny,
): List<InternalMeasurement.BaseVector> {
  grpcRequire(dataProviderVectorsList.isNotEmpty()) { "$fieldPath.data_provider_vectors is empty" }
  val dataProviderKeys = mutableSetOf<DataProviderKey>()
  val baseVectors: List<InternalMeasurement.BaseVector> = buildList {
    for ((entryIndex, entry) in dataProviderVectorsList.withIndex()) {
      val entryPath = "$fieldPath.data_provider_vectors[$entryIndex]"
      val dataProviderKey =
        grpcRequireNotNull(DataProviderKey.fromName(entry.dataProvider)) {
          "$entryPath.data_provider is either unspecified or invalid"
        }
      grpcRequire(dataProviderKeys.add(dataProviderKey)) {
        "$entryPath.data_provider is duplicated"
      }
      grpcRequire(entry.vectorsList.isNotEmpty()) { "$entryPath.vectors is empty" }
      for ((vectorListIndex, vector) in entry.vectorsList.withIndex()) {
        val vectorPath = "$entryPath.vectors[$vectorListIndex]"
        grpcRequire(vector.hasIndex()) { "$vectorPath.index is unspecified" }
        grpcRequire(vector.hasRequisitionSpec()) { "$vectorPath.requisition_spec is unspecified" }
        add(
          baseVector {
            externalDataProviderId = ApiId(dataProviderKey.dataProviderId).externalId.value
            vectorIndex = vector.index
            spec =
              vector.requisitionSpec.toValidatedInternalBaseVectorSpec(
                "$vectorPath.requisition_spec",
                dataProviderKey,
                measurementPublicKey,
              )
          }
        )
      }
    }
  }
  val indexes: List<Int> = baseVectors.map { it.vectorIndex }.sorted()
  grpcRequire(indexes == indexes.indices.toList()) {
    "$fieldPath vector indexes must cover 0 to ${indexes.size - 1} exactly once"
  }
  return baseVectors
}

/**
 * Validates this [RequisitionSpec] of a base vector and converts it to an [InternalBaseVectorSpec].
 *
 * Fields that have no effect on a base vector are rejected, as they are not stored.
 */
@Suppress("DEPRECATION") // Deprecated fields are read in order to reject them.
private fun RequisitionSpec.toValidatedInternalBaseVectorSpec(
  fieldPath: String,
  dataProviderKey: DataProviderKey,
  measurementPublicKey: ProtoAny,
): InternalBaseVectorSpec {
  val source = this
  grpcRequire(source.measurementPublicKey == measurementPublicKey) {
    "$fieldPath.measurement_public_key does not match the MeasurementSpec"
  }
  grpcRequire(source.serializedMeasurementPublicKey.isEmpty) {
    "$fieldPath.serialized_measurement_public_key must not be set"
  }
  grpcRequire(source.nonce == 0L) { "$fieldPath.nonce must not be set" }
  grpcRequire(source.eventGroupsList.isEmpty()) { "$fieldPath.event_groups must not be set" }
  grpcRequire(source.events.eventGroupsList.isNotEmpty()) {
    "$fieldPath.events.event_groups is empty"
  }
  return baseVectorSpec {
    for ((index, entry) in source.events.eventGroupsList.withIndex()) {
      val eventGroupPath = "$fieldPath.events.event_groups[$index]"
      val eventGroupKey =
        grpcRequireNotNull(EventGroupKey.fromName(entry.key)) {
          "$eventGroupPath.key is either unspecified or invalid"
        }
      grpcRequire(eventGroupKey.parentKey == dataProviderKey) {
        "$eventGroupPath.key does not belong to ${dataProviderKey.toName()}"
      }
      grpcRequire(entry.value.collectionInterval.isValid()) {
        "$eventGroupPath.value.collection_interval is unspecified or invalid"
      }
      eventGroups +=
        BaseVectorSpecKt.eventGroupEntry {
          externalEventGroupId = ApiId(eventGroupKey.eventGroupId).externalId.value
          collectionInterval = entry.value.collectionInterval
          filter = entry.value.filter.expression
        }
    }
  }
}

/** Whether this [Interval] has both a start and an end, and the start is before the end. */
private fun Interval.isValid(): Boolean =
  hasStartTime() &&
    hasEndTime() &&
    Timestamps.isValid(startTime) &&
    Timestamps.isValid(endTime) &&
    Timestamps.compare(startTime, endTime) < 0

private fun MeasurementSpec.validateReportingMetadata(parentKey: MeasurementConsumerKey) {
  val metadata = reportingMetadata
  fun requireChildResource(
    name: String,
    fieldName: String,
    parentFromName: (String) -> MeasurementConsumerKey?,
  ) {
    if (name.isEmpty()) return
    grpcRequire(parentFromName(name) == parentKey) {
      "measurement_spec.reporting_metadata.$fieldName is invalid or has incorrect parent"
    }
  }
  requireChildResource(metadata.basicReport, "basic_report") {
    BasicReportKey.fromName(it)?.parentKey
  }
  requireChildResource(metadata.report, "report") { ReportKey.fromName(it)?.parentKey }
  requireChildResource(metadata.metric, "metric") { MetricKey.fromName(it)?.parentKey }
  if (metadata.hasReportInterval()) {
    grpcRequire(metadata.reportInterval.isValid()) {
      "measurement_spec.reporting_metadata.report_interval is invalid"
    }
  }
}

private fun DifferentialPrivacyParams.hasValidEpsilonAndDelta(): Boolean {
  return this.epsilon > 0 && this.delta >= 0
}

/** Validates a [MeasurementSpec] for a request. */
private fun MeasurementSpec.validate(fieldPath: String) {
  grpcRequire(hasMeasurementPublicKey()) { "Measurement public key is unspecified" }
  try {
    measurementPublicKey.unpack<EncryptionPublicKey>()
  } catch (e: InvalidProtocolBufferException) {
    throw Status.INVALID_ARGUMENT.withCause(e)
      .withDescription("measurement_public_key does not contain a valid EncryptionPublicKey")
      .asRuntimeException()
  }

  grpcRequire(nonceHashesCount == nonceHashesList.toSet().size) {
    "Duplicated values found in nonce_hashes"
  }

  @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA")
  when (measurementTypeCase) {
    MeasurementSpec.MeasurementTypeCase.REACH -> {
      grpcRequire(reach.privacyParams.hasValidEpsilonAndDelta()) {
        "Reach privacy params are invalid"
      }

      grpcRequire(vidSamplingInterval.width > 0 && vidSamplingInterval.width <= 1.0) {
        "Vid sampling interval is invalid"
      }

      require(vidSamplingInterval.start in 0.0..1.0) {
        "Vid sampling interval start must be >= 0 and <= 1"
      }
    }
    MeasurementSpec.MeasurementTypeCase.REACH_AND_FREQUENCY -> {
      grpcRequire(reachAndFrequency.reachPrivacyParams.hasValidEpsilonAndDelta()) {
        "Reach privacy params are invalid"
      }

      grpcRequire(reachAndFrequency.frequencyPrivacyParams.hasValidEpsilonAndDelta()) {
        "Frequency privacy params are invalid"
      }
      grpcRequire(reachAndFrequency.maximumFrequency > 1) {
        "maximum_frequency must be greater than 1"
      }

      grpcRequire(vidSamplingInterval.width > 0 && vidSamplingInterval.width <= 1.0) {
        "Vid sampling interval is invalid"
      }

      grpcRequire(vidSamplingInterval.start in 0.0..1.0) {
        "Vid sampling interval start should be within [0, 1]"
      }
    }
    MeasurementSpec.MeasurementTypeCase.IMPRESSION -> {
      grpcRequire(impression.privacyParams.hasValidEpsilonAndDelta()) {
        "Impressions privacy params are invalid"
      }

      grpcRequire(impression.maximumFrequencyPerUser > 0) {
        "Maximum frequency per user is unspecified"
      }
    }
    MeasurementSpec.MeasurementTypeCase.DURATION -> {
      grpcRequire(duration.privacyParams.hasValidEpsilonAndDelta()) {
        "Duration privacy params are invalid"
      }

      grpcRequire(duration.hasMaximumWatchDurationPerUser()) {
        "Maximum watch duration per user is unspecified"
      }
    }
    MeasurementSpec.MeasurementTypeCase.POPULATION -> {
      if (modelLine.isEmpty()) {
        throw Status.INVALID_ARGUMENT.withDescription("Model Line is unspecified")
          .asRuntimeException(
            errorInfo {
              domain = Errors.DOMAIN
              reason = ErrorCode.REQUIRED_FIELD_NOT_SET.name
              metadata["fieldName"] = "$fieldPath.model_line"
            }
          )
      }
    }
    MeasurementSpec.MeasurementTypeCase.MULTI -> {
      grpcRequire(nonceHashesList.isEmpty()) {
        "$fieldPath.nonce_hashes must be empty for a Measurement of type MULTI"
      }
      grpcRequire(vidSamplingInterval.width > 0) { "Vid sampling interval is invalid" }
    }
    MeasurementSpec.MeasurementTypeCase.MEASUREMENTTYPE_NOT_SET ->
      failGrpc(Status.INVALID_ARGUMENT) { "Measurement type is unspecified" }
  }
}

/** Validates a [DataProviderEntry] for a request and then creates a map entry from it. */
private fun DataProviderEntry.toValidatedInternalMapEntry():
  Map.Entry<ExternalId, DataProviderValue> {
  val dataProviderKey = checkNotNull(DataProviderKey.fromName(key))

  val dataProviderCertificateKey =
    grpcRequireNotNull(DataProviderCertificateKey.fromName(value.dataProviderCertificate)) {
      "Data Provider certificate resource name is either unspecified or invalid"
    }

  val publicKey: ProtoAny = value.dataProviderPublicKey
  try {
    publicKey.unpack<EncryptionPublicKey>()
  } catch (e: InvalidProtocolBufferException) {
    throw Status.INVALID_ARGUMENT.withCause(e)
      .withDescription(
        "data_provider_public_key.message does not contain a valid EncryptionPublicKey"
      )
      .asRuntimeException()
  }

  grpcRequire(value.hasEncryptedRequisitionSpec()) { "Encrypted requisition spec is unspecified" }
  grpcRequire(value.encryptedRequisitionSpec.isA(SignedMessage.getDescriptor())) {
    "encrypted_requisition_spec must contain a SignedMessage"
  }
  grpcRequire(!value.nonceHash.isEmpty) { "Nonce hash is unspecified" }

  val dataProviderValue = dataProviderValue {
    externalDataProviderCertificateId = apiIdToExternalId(dataProviderCertificateKey.certificateId)
    dataProviderPublicKey = publicKey.value
    encryptedRequisitionSpec = value.encryptedRequisitionSpec.ciphertext
    nonceHash = value.nonceHash
  }

  return AbstractMap.SimpleEntry(
    ApiId(dataProviderKey.dataProviderId).externalId,
    dataProviderValue,
  )
}

/** Converts a public [ListMeasurementsRequest] to an internal [ListMeasurementsPageToken]. */
private fun ListMeasurementsRequest.toListMeasurementsPageToken(): ListMeasurementsPageToken {
  val source = this

  val key =
    grpcRequireNotNull(MeasurementConsumerKey.fromName(source.parent)) {
      MISSING_RESOURCE_NAME_ERROR
    }
  grpcRequire(source.pageSize >= 0) { "Page size cannot be less than 0" }

  val externalMeasurementConsumerId = apiIdToExternalId(key.measurementConsumerId)

  val measurementStatesList = source.filter.statesList

  return if (source.pageToken.isNotBlank()) {
    ListMeasurementsPageToken.parseFrom(source.pageToken.base64UrlDecode()).copy {
      grpcRequire(this.externalMeasurementConsumerId == externalMeasurementConsumerId) {
        "Arguments must be kept the same when using a page token"
      }

      grpcRequire(
        measurementStatesList.containsAll(states) && states.containsAll(measurementStatesList)
      ) {
        "Arguments must be kept the same when using a page token"
      }

      grpcRequire(source.filter.createdAfter == this.createdAfter) {
        "Arguments must be kept the same when using a page token"
      }

      grpcRequire(source.filter.createdBefore == this.createdBefore) {
        "Arguments must be kept the same when using a page token"
      }

      grpcRequire(source.filter.updatedBefore == this.updatedBefore) {
        "Arguments must be kept the same when using a page token"
      }

      grpcRequire(source.filter.updatedAfter == this.updatedAfter) {
        "Arguments must be kept the same when using a page token"
      }

      if (source.pageSize in 1..MAX_PAGE_SIZE) {
        pageSize = source.pageSize
      }
    }
  } else {
    listMeasurementsPageToken {
      pageSize =
        when {
          source.pageSize == 0 -> DEFAULT_PAGE_SIZE
          source.pageSize > MAX_PAGE_SIZE -> MAX_PAGE_SIZE
          else -> source.pageSize
        }

      this.externalMeasurementConsumerId = externalMeasurementConsumerId
      states += measurementStatesList
      if (source.filter.hasUpdatedBefore()) {
        updatedBefore = source.filter.updatedBefore
      }
      if (source.filter.hasUpdatedAfter()) {
        updatedAfter = source.filter.updatedAfter
      }
      if (source.filter.hasCreatedBefore()) {
        createdBefore = source.filter.createdBefore
      }
      if (source.filter.hasCreatedAfter()) {
        createdAfter = source.filter.createdAfter
      }
    }
  }
}

/** Converts an internal [ListMeasurementsPageToken] to an internal [StreamMeasurementsRequest]. */
private fun ListMeasurementsPageToken.toStreamMeasurementsRequest(): StreamMeasurementsRequest {
  val source = this
  return streamMeasurementsRequest {
    // get 1 more than the actual page size for deciding whether to set page token
    limit = source.pageSize + 1
    measurementView = InternalMeasurementView.DEFAULT
    filter = filter {
      externalMeasurementConsumerId = source.externalMeasurementConsumerId
      states += source.statesList.map { it.toInternalState() }.flatten()
      if (source.hasUpdatedBefore()) {
        updatedBefore = source.updatedBefore
      }
      if (source.hasUpdatedAfter()) {
        updatedAfter = source.updatedAfter
      }
      if (source.hasCreatedBefore()) {
        createdBefore = source.createdBefore
      }
      if (source.hasCreatedAfter()) {
        createdAfter = source.createdAfter
      }
      if (source.hasLastMeasurement()) {
        after =
          StreamMeasurementsRequestKt.FilterKt.after {
            updateTime = source.lastMeasurement.updateTime
            measurement = measurementKey {
              externalMeasurementConsumerId = source.externalMeasurementConsumerId
              externalMeasurementId = source.lastMeasurement.externalMeasurementId
            }
          }
      }
    }
  }
}

private fun getAuthenticatedMeasurementConsumerKey(): MeasurementConsumerKey {
  val principal: MeasurementPrincipal = principalFromCurrentContext

  if (principal !is MeasurementConsumerPrincipal) {
    failGrpc(Status.PERMISSION_DENIED) { "Caller does not have access to Measurements." }
  }

  return principal.resourceKey
}

/**
 * Check whether the VidSamplingInterval have valid value.
 *
 * For HMSS protocol, it is allowed to wrap the interval around 1.
 */
private fun validateSamplingInterval(
  measurementSpec: MeasurementSpec,
  internalProtocolConfig: InternalProtocolConfig,
) {
  val interval = measurementSpec.vidSamplingInterval
  when (internalProtocolConfig.protocolCase) {
    ProtocolConfig.ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE,
    ProtocolConfig.ProtocolCase.TRUS_TEE,
    ProtocolConfig.ProtocolCase.TRUS_TEE_V2 -> {
      grpcRequire(interval.start in 0.0..1.0) {
        "VidSamplingInterval start should be within [0, 1]"
      }
      grpcRequire(interval.width <= 1.0) { "VidSamplingInterval width cannot be larger than 1.0" }
    }
    else -> {
      grpcRequire(interval.start + interval.width <= 1.0) {
        "VidSamplingInterval end cannot be larger than 1.0"
      }
    }
  }
}
