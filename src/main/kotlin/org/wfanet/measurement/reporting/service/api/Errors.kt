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

package org.wfanet.measurement.reporting.service.api

import com.google.rpc.errorInfo
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import org.wfanet.measurement.common.grpc.Errors as CommonErrors
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.internal.reporting.ErrorCode
import org.wfanet.measurement.reporting.service.api.v2alpha.ReportingSetKey
import org.wfanet.measurement.reporting.service.internal.Errors as InternalErrors
import org.wfanet.measurement.reporting.service.internal.ReportingInternalException
import org.wfanet.measurement.reporting.v2alpha.Metric

object Errors {
  const val DOMAIN = "reporting.halo-cmm.org"

  enum class Reason {
    BASIC_REPORT_NOT_FOUND,
    BASIC_REPORT_ALREADY_EXISTS,
    BASIC_REPORT_RETRY_LOOKUP_UNAVAILABLE,
    REPORTING_SET_NOT_FOUND,
    METRIC_NOT_FOUND,
    CAMPAIGN_GROUP_INVALID,
    REQUIRED_FIELD_NOT_SET,
    INVALID_FIELD_VALUE,
    FIELD_UNIMPLEMENTED,
    INVALID_METRIC_STATE_TRANSITION,
    ARGUMENT_CHANGED_IN_REQUEST_FOR_NEXT_PAGE,
    IMPRESSION_QUALIFICATION_FILTER_NOT_FOUND,
    MODEL_LINE_NOT_FOUND,
    MODEL_LINE_NOT_ACTIVE,
    NO_ACTIVE_MODEL_LINE,
    DATA_PROVIDER_NOT_FOUND_FOR_CAMPAIGN_GROUP,
    /** A reference to a field in an event template is invalid for the Event message type. */
    EVENT_TEMPLATE_FIELD_INVALID,
    MEASUREMENT_CONSUMER_NOT_FOUND,
    REPORTING_SET_ALREADY_EXISTS,
    BASIC_REPORT_MODEL_LINE_MISMATCH,
  }

  enum class Metadata(val key: String) {
    BASIC_REPORT("basicReport"),
    METRIC("metric"),
    METRIC_STATE("metricState"),
    NEW_METRIC_STATE("newMetricState"),
    REPORTING_SET("reportingSet"),
    FIELD_NAME("fieldName"),
    IMPRESSION_QUALIFICATION_FILTER("impressionQualificationFilter"),
    MODEL_LINE("modelLine"),
    DATA_PROVIDER("dataProvider"),
    EVENT_TEMPLATE_FIELD_PATH("eventTemplateFieldPath"),
    MEASUREMENT_CONSUMER("measurementConsumer");

    companion object {
      private val METADATA_BY_KEY by lazy { entries.associateBy { it.key } }

      fun fromKey(key: String): Metadata = METADATA_BY_KEY.getValue(key)
    }
  }
}

sealed class ServiceException(
  val reason: Errors.Reason,
  message: String,
  private val metadata: Map<Errors.Metadata, String>,
  cause: Throwable?,
) : Exception(message, cause) {
  override val message: String
    get() = super.message!!

  fun asStatusRuntimeException(code: Status.Code): StatusRuntimeException {
    val source = this
    val errorInfo = errorInfo {
      domain = Errors.DOMAIN
      reason = source.reason.name
      metadata.putAll(source.metadata.mapKeys { it.key.key })
    }
    return CommonErrors.buildStatusRuntimeException(code, message, errorInfo, this)
  }

  abstract class Factory<T : ServiceException> {
    protected abstract val reason: Errors.Reason

    protected abstract fun fromInternal(
      internalMetadata: Map<InternalErrors.Metadata, String>,
      cause: Throwable,
    ): T

    fun fromInternal(cause: StatusException): T {
      val errorInfo = requireNotNull(cause.errorInfo)
      require(errorInfo.domain == InternalErrors.DOMAIN)
      require(errorInfo.reason == reason.name)
      return fromInternal(InternalErrors.parseMetadata(errorInfo), cause)
    }
  }

  abstract class LegacyFactory<T : ServiceException> {
    protected abstract val code: ErrorCode

    protected abstract fun fromLegacyInternal(
      internalMetadata: Map<String, String>,
      cause: Throwable,
    ): T

    fun fromLegacyInternal(cause: StatusException): T {
      val errorInfo = requireNotNull(cause.errorInfo)
      require(errorInfo.domain == ReportingInternalException.DOMAIN)
      require(errorInfo.reason == code.name)
      return fromLegacyInternal(errorInfo.metadataMap, cause)
    }
  }
}

class BasicReportNotFoundException(name: String, cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.BASIC_REPORT_NOT_FOUND,
    "BasicReport $name not found",
    mapOf(Errors.Metadata.BASIC_REPORT to name),
    cause,
  )

class BasicReportAlreadyExistsException(name: String, cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.BASIC_REPORT_ALREADY_EXISTS,
    "BasicReport $name already exists",
    mapOf(Errors.Metadata.BASIC_REPORT to name),
    cause,
  )

class BasicReportRetryLookupUnavailableException :
  ServiceException(
    Errors.Reason.BASIC_REPORT_RETRY_LOOKUP_UNAVAILABLE,
    "Could not check the existing BasicReport. Retry the request.",
    emptyMap(),
    null,
  )

class ReportingSetNotFoundException(name: String, cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.REPORTING_SET_NOT_FOUND,
    "ReportingSet $name not found",
    mapOf(Errors.Metadata.REPORTING_SET to name),
    cause,
  ) {
  companion object : LegacyFactory<ReportingSetNotFoundException>() {
    override val code: ErrorCode
      get() = ErrorCode.REPORTING_SET_NOT_FOUND

    override fun fromLegacyInternal(
      internalMetadata: Map<String, String>,
      cause: Throwable,
    ): ReportingSetNotFoundException {
      val cmmsMeasurementConsumerId = internalMetadata.getValue("cmmsMeasurementConsumerId")
      val externalReportingSetId = internalMetadata.getValue("externalReportingSetId")
      val key = ReportingSetKey(cmmsMeasurementConsumerId, externalReportingSetId)
      return ReportingSetNotFoundException(key.toName(), cause)
    }
  }
}

class ReportingSetAlreadyExistsException(cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.REPORTING_SET_ALREADY_EXISTS,
    "ReportingSet already exists",
    emptyMap(),
    cause,
  )

class MetricNotFoundException(name: String, cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.METRIC_NOT_FOUND,
    "Metric $name not found",
    mapOf(Errors.Metadata.METRIC to name),
    cause,
  )

class MeasurementConsumerNotFoundException(name: String, cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.MEASUREMENT_CONSUMER_NOT_FOUND,
    "MeasurementConsumer $name not found",
    mapOf(Errors.Metadata.MEASUREMENT_CONSUMER to name),
    cause,
  )

class CampaignGroupInvalidException(reportingSet: String, cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.CAMPAIGN_GROUP_INVALID,
    "$reportingSet is not a valid Campaign Group",
    mapOf(Errors.Metadata.REPORTING_SET to reportingSet),
    cause,
  )

class RequiredFieldNotSetException(
  fieldName: String,
  cause: Throwable? = null,
  buildMessage: (fieldName: String) -> String = { "$fieldName not set" },
) :
  ServiceException(
    Errors.Reason.REQUIRED_FIELD_NOT_SET,
    buildMessage(fieldName),
    mapOf(Errors.Metadata.FIELD_NAME to fieldName),
    cause,
  )

class InvalidFieldValueException(
  fieldName: String,
  cause: Throwable? = null,
  buildMessage: (fieldName: String) -> String = { "Invalid value for field $fieldName" },
) :
  ServiceException(
    Errors.Reason.INVALID_FIELD_VALUE,
    buildMessage(fieldName),
    mapOf(Errors.Metadata.FIELD_NAME to fieldName),
    cause,
  )

class FieldUnimplementedException(
  fieldName: String,
  cause: Throwable? = null,
  buildMessage: (fieldName: String) -> String = { "$fieldName is currently unimplemented" },
) :
  ServiceException(
    Errors.Reason.FIELD_UNIMPLEMENTED,
    buildMessage(fieldName),
    mapOf(Errors.Metadata.FIELD_NAME to fieldName),
    cause,
  )

class ArgumentChangedInRequestForNextPageException(
  fieldName: String,
  cause: Throwable? = null,
  buildMessage: (fieldName: String) -> String = {
    "Value for field $fieldName does not match page token."
  },
) :
  ServiceException(
    Errors.Reason.ARGUMENT_CHANGED_IN_REQUEST_FOR_NEXT_PAGE,
    buildMessage(fieldName),
    mapOf(Errors.Metadata.FIELD_NAME to fieldName),
    cause,
  )

class InvalidMetricStateTransitionException(
  name: String,
  metricState: Metric.State,
  newMetricState: Metric.State,
  cause: Throwable? = null,
) :
  ServiceException(
    Errors.Reason.INVALID_METRIC_STATE_TRANSITION,
    "Metric $name cannot be transitioned from $metricState to $newMetricState",
    mapOf(
      Errors.Metadata.METRIC to name,
      Errors.Metadata.METRIC_STATE to metricState.name,
      Errors.Metadata.NEW_METRIC_STATE to newMetricState.name,
    ),
    cause,
  )

class ImpressionQualificationFilterNotFoundException(name: String, cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.IMPRESSION_QUALIFICATION_FILTER_NOT_FOUND,
    "ImpressionQualificationFilter $name not found",
    mapOf(Errors.Metadata.IMPRESSION_QUALIFICATION_FILTER to name),
    cause,
  )

class BasicReportModelLineMismatchException(name: String) :
  ServiceException(
    Errors.Reason.BASIC_REPORT_MODEL_LINE_MISMATCH,
    "The saved Report uses a different ModelLine than BasicReport $name. " +
      "Create a new BasicReport with a new request ID.",
    mapOf(Errors.Metadata.BASIC_REPORT to name),
    null,
  ) {
  companion object {
    fun matches(exception: StatusException): Boolean {
      val errorInfo = exception.errorInfo ?: return false
      return errorInfo.domain == Errors.DOMAIN &&
        errorInfo.reason == Errors.Reason.BASIC_REPORT_MODEL_LINE_MISMATCH.name
    }
  }
}

class ModelLineNotFoundException(name: String, cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.MODEL_LINE_NOT_FOUND,
    "ModelLine $name not found",
    mapOf(Errors.Metadata.MODEL_LINE to name),
    cause,
  )

class ModelLineNotActiveException(name: String, cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.MODEL_LINE_NOT_ACTIVE,
    "ModelLine $name not active for the DataProviders within the interval",
    mapOf(Errors.Metadata.MODEL_LINE to name),
    cause,
  )

class NoActiveModelLineException(cause: Throwable? = null) :
  ServiceException(
    Errors.Reason.NO_ACTIVE_MODEL_LINE,
    "No ModelLine active for the DataProviders within the interval",
    emptyMap(),
    cause,
  )

class DataProviderNotFoundForCampaignGroupException(
  dataProviderName: String,
  reportingSetName: String,
  cause: Throwable? = null,
) :
  ServiceException(
    Errors.Reason.DATA_PROVIDER_NOT_FOUND_FOR_CAMPAIGN_GROUP,
    "$dataProviderName has no EventGroups in Campaign Group $reportingSetName",
    mapOf(
      Errors.Metadata.DATA_PROVIDER to dataProviderName,
      Errors.Metadata.REPORTING_SET to reportingSetName,
    ),
    cause,
  )

class EventTemplateFieldInvalidException(
  eventTemplateFieldPath: String,
  cause: Throwable? = null,
  buildMessage: (eventTemplateFieldPath: String) -> String = {
    "Reference to field $eventTemplateFieldPath is invalid for the event message type"
  },
) :
  ServiceException(
    Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID,
    buildMessage(eventTemplateFieldPath),
    mapOf(Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH to eventTemplateFieldPath),
    cause,
  )
