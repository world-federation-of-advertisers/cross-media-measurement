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

package org.wfanet.measurement.reporting.service.api.v2alpha

import com.google.protobuf.InvalidProtocolBufferException
import com.google.protobuf.util.Durations
import com.google.type.DateTime
import com.google.type.copy
import com.google.type.dateTime
import com.google.type.interval
import com.google.type.timeZone
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID
import java.util.logging.Logger
import kotlin.collections.List
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.random.Random
import kotlinx.coroutines.flow.filter
import org.projectnessie.cel.Env
import org.wfanet.measurement.access.client.v1alpha.Authorization
import org.wfanet.measurement.access.client.v1alpha.check
import org.wfanet.measurement.access.client.v1alpha.withForwardedTrustedCredentials
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.EventGroupKey
import org.wfanet.measurement.api.v2alpha.EventMessageDescriptor
import org.wfanet.measurement.api.v2alpha.EventTemplates
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerKey
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLineEventTemplateVersions
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub as KingdomModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.ModelSuiteKey
import org.wfanet.measurement.api.v2alpha.enumerateValidModelLinesRequest
import org.wfanet.measurement.api.v2alpha.getModelLineRequest
import org.wfanet.measurement.api.withAuthenticationKey
import org.wfanet.measurement.common.api.ResourceKey
import org.wfanet.measurement.common.api.grpc.AdaptiveRequestSize
import org.wfanet.measurement.common.api.grpc.BatchSizeErrors
import org.wfanet.measurement.common.base64UrlDecode
import org.wfanet.measurement.common.base64UrlEncode
import org.wfanet.measurement.common.cel.CelPredicates
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.telemetry.ReportTracing
import org.wfanet.measurement.common.toTimestamp
import org.wfanet.measurement.config.reporting.MeasurementConsumerConfigs
import org.wfanet.measurement.config.reporting.MetricSpecConfig
import org.wfanet.measurement.internal.reporting.ErrorCode
import org.wfanet.measurement.internal.reporting.v2.BasicReport as InternalBasicReport
import org.wfanet.measurement.internal.reporting.v2.BasicReportsGrpcKt.BasicReportsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.ImpressionQualificationFilter as InternalImpressionQualificationFilter
import org.wfanet.measurement.internal.reporting.v2.ImpressionQualificationFiltersGrpcKt.ImpressionQualificationFiltersCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsPageToken
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsRequest as InternalListBasicReportsRequest
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsRequestKt as InternalListBasicReportsRequestKt
import org.wfanet.measurement.internal.reporting.v2.ListMetricCalculationSpecsRequestKt
import org.wfanet.measurement.internal.reporting.v2.MetricCalculationSpec as InternalMetricCalculationSpec
import org.wfanet.measurement.internal.reporting.v2.MetricCalculationSpec
import org.wfanet.measurement.internal.reporting.v2.MetricCalculationSpecsGrpcKt.MetricCalculationSpecsCoroutineStub as InternalMetricCalculationSpecsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.MetricSpec
import org.wfanet.measurement.internal.reporting.v2.MetricSpecKt
import org.wfanet.measurement.internal.reporting.v2.ReportComputation
import org.wfanet.measurement.internal.reporting.v2.ReportingSet as InternalReportingSet
import org.wfanet.measurement.internal.reporting.v2.ReportingSetsGrpcKt.ReportingSetsCoroutineStub as InternalReportingSetsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.StreamReportingSetsRequestKt
import org.wfanet.measurement.internal.reporting.v2.batchGetReportingSetsRequest
import org.wfanet.measurement.internal.reporting.v2.copy
import org.wfanet.measurement.internal.reporting.v2.createBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.createMetricCalculationSpecRequest
import org.wfanet.measurement.internal.reporting.v2.createReportingSetRequest as internalCreateReportingSetRequest
import org.wfanet.measurement.internal.reporting.v2.ensureSynthesizedCampaignGroupReportingSetRequest
import org.wfanet.measurement.internal.reporting.v2.getBasicReportRequest as internalGetBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.getImpressionQualificationFilterRequest
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsRequest as internalListBasicReportsRequest
import org.wfanet.measurement.internal.reporting.v2.listMetricCalculationSpecsRequest
import org.wfanet.measurement.internal.reporting.v2.metricCalculationSpec
import org.wfanet.measurement.internal.reporting.v2.metricSpec
import org.wfanet.measurement.internal.reporting.v2.reportingSet as internalReportingSet
import org.wfanet.measurement.internal.reporting.v2.setExternalReportIdRequest
import org.wfanet.measurement.internal.reporting.v2.streamReportingSetsRequest
import org.wfanet.measurement.reporting.service.api.ArgumentChangedInRequestForNextPageException
import org.wfanet.measurement.reporting.service.api.BasicReportAlreadyExistsException
import org.wfanet.measurement.reporting.service.api.BasicReportModelLineMismatchException
import org.wfanet.measurement.reporting.service.api.BasicReportNotFoundException
import org.wfanet.measurement.reporting.service.api.BasicReportRetryLookupUnavailableException
import org.wfanet.measurement.reporting.service.api.CampaignGroupInvalidException
import org.wfanet.measurement.reporting.service.api.DataProviderNotFoundForCampaignGroupException
import org.wfanet.measurement.reporting.service.api.EventTemplateFieldInvalidException
import org.wfanet.measurement.reporting.service.api.FieldUnimplementedException
import org.wfanet.measurement.reporting.service.api.ImpressionQualificationFilterNotFoundException
import org.wfanet.measurement.reporting.service.api.InvalidFieldValueException
import org.wfanet.measurement.reporting.service.api.ModelLineNotActiveException
import org.wfanet.measurement.reporting.service.api.NoActiveModelLineException
import org.wfanet.measurement.reporting.service.api.ReportingSetNotFoundException
import org.wfanet.measurement.reporting.service.api.RequiredFieldNotSetException
import org.wfanet.measurement.reporting.service.internal.Errors as InternalErrors
import org.wfanet.measurement.reporting.service.internal.Normalization
import org.wfanet.measurement.reporting.service.internal.ReportingInternalException
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.BasicReportsGrpcKt.BasicReportsCoroutineImplBase
import org.wfanet.measurement.reporting.v2alpha.CreateBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.GetBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.ImpressionQualificationFilterSpec
import org.wfanet.measurement.reporting.v2alpha.ListBasicReportsRequest
import org.wfanet.measurement.reporting.v2alpha.ListBasicReportsResponse
import org.wfanet.measurement.reporting.v2alpha.Report
import org.wfanet.measurement.reporting.v2alpha.ReportKt
import org.wfanet.measurement.reporting.v2alpha.ReportingImpressionQualificationFilter
import org.wfanet.measurement.reporting.v2alpha.ReportingInterval
import org.wfanet.measurement.reporting.v2alpha.ReportingSet
import org.wfanet.measurement.reporting.v2alpha.ReportingSetKt
import org.wfanet.measurement.reporting.v2alpha.ReportsGrpcKt.ReportsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.ResultGroupSpec
import org.wfanet.measurement.reporting.v2alpha.copy
import org.wfanet.measurement.reporting.v2alpha.createReportRequest
import org.wfanet.measurement.reporting.v2alpha.createReportingSetRequest
import org.wfanet.measurement.reporting.v2alpha.listBasicReportsResponse
import org.wfanet.measurement.reporting.v2alpha.report
import org.wfanet.measurement.reporting.v2alpha.reportingImpressionQualificationFilter

/**
 * Public `BasicReports` service.
 *
 * @param multimeasurementBasicReportsEnabled whether every [BasicReport] takes the multimeasurement
 *   path
 * @param multimeasurementBasicReportsMeasurementConsumers resource names of the
 *   `MeasurementConsumer`s whose [BasicReport]s take the multimeasurement path when
 *   [multimeasurementBasicReportsEnabled] is `false`
 */
class BasicReportsService(
  private val internalBasicReportsStub: BasicReportsCoroutineStub,
  private val internalImpressionQualificationFiltersStub:
    ImpressionQualificationFiltersCoroutineStub,
  private val internalReportingSetsStub: InternalReportingSetsCoroutineStub,
  private val internalMetricCalculationSpecsStub: InternalMetricCalculationSpecsCoroutineStub,
  private val reportsStub: ReportsCoroutineStub,
  private val kingdomModelLinesStub: KingdomModelLinesCoroutineStub,
  private val eventMessageDescriptor: EventMessageDescriptor,
  private val metricSpecConfig: MetricSpecConfig,
  private val secureRandom: Random,
  private val authorization: Authorization,
  private val measurementConsumerConfigs: MeasurementConsumerConfigs,
  private val defaultReportStartHour: ZonedHour? = null,
  private val baseExternalImpressionQualificationFilterIds: Iterable<String>,
  private val enableReportingSetReportingUnitComponents: Boolean = false,
  private val emitCelNullGuardsForNestedMembers: Boolean = false,
  private val multimeasurementBasicReportsEnabled: Boolean,
  private val multimeasurementBasicReportsMeasurementConsumers: Set<String>,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : BasicReportsCoroutineImplBase(coroutineContext) {
  data class ZonedHour(val hour: Int, val zoneId: ZoneId)

  private val filterEnv: Env = CelPredicates.buildEnvironment(eventMessageDescriptor.descriptor)
  private val maxEventTemplateVersion =
    EventTemplates.getEventDescriptor(eventMessageDescriptor.descriptor).currentVersion

  private val multimeasurementCompiler =
    MultimeasurementCompiler(
      eventMessageDescriptor.eventTemplateFieldsByPath,
      emitCelNullGuardsForNestedMembers,
    )

  private sealed class ReportingSetMapKey {
    data class Composite(val composite: ReportingSet.Composite) : ReportingSetMapKey()

    data class Primitive(val cmmsEventGroups: Set<String>) : ReportingSetMapKey()
  }

  /**
   * The primitive [ReportingSet] to use for each ReportingUnit component (keyed by the component's
   * [ResourceKey]) plus the resource name of each existing composite [ReportingSet] under the
   * Campaign Group (for reuse).
   */
  private sealed interface ReportingSetMaps<T : ResourceKey> {
    /** Map of ReportingUnit component key to the Primitive [ReportingSet] used for it. */
    val primitiveReportingSetsByComponentKey: Map<T, ReportingSet>
    /** Map of composite [ReportingSet] to its resource name. */
    val nameByReportingSetComposite: Map<ReportingSet.Composite, String>
  }

  /** [ReportingSetMaps] where the ReportingUnit components are DataProviders. */
  private data class DataProviderReportingSetMaps(
    override val primitiveReportingSetsByComponentKey: Map<DataProviderKey, ReportingSet>,
    override val nameByReportingSetComposite: Map<ReportingSet.Composite, String>,
  ) : ReportingSetMaps<DataProviderKey>

  /** [ReportingSetMaps] where the ReportingUnit components are ReportingSets. */
  private data class ReportingSetComponentReportingSetMaps(
    override val primitiveReportingSetsByComponentKey: Map<ReportingSetKey, ReportingSet>,
    override val nameByReportingSetComposite: Map<ReportingSet.Composite, String>,
  ) : ReportingSetMaps<ReportingSetKey>

  /**
   * The effective Campaign Group for a [CreateBasicReportRequest] and the derived facts the request
   * flow needs, resolved from either a caller-supplied Campaign Group (when `campaign_group` is
   * specified) or a server-synthesized one (when it is not).
   */
  private data class CampaignGroupResolution(
    /** The effective Campaign Group [ReportingSet] (caller-supplied or server-synthesized). */
    val campaignGroup: ReportingSet,
    /** Key of [campaignGroup]. */
    val campaignGroupKey: ReportingSetKey,
    /**
     * The ReportingUnit's ReportingSet components keyed by resource name. Empty when
     * `campaign_group` was specified (components are DataProviders); otherwise these
     * caller-supplied primitive ReportingSets are used directly as the per-component primitives (no
     * per-DataProvider auto-mint), and the Campaign Group is synthesized from them.
     */
    val reportingSetComponentsByName: Map<String, ReportingSet>,
  ) {
    /** Whether the Campaign Group was synthesized (i.e. `campaign_group` was not specified). */
    val synthesized: Boolean
      get() = reportingSetComponentsByName.isNotEmpty()
  }

  /**
   * A custom-IQF spec list tagged with its position in
   * `basic_report.impression_qualification_filters`. Carries the index alongside the spec list so
   * that the downstream Sourced... construction does not need to zip two parallel lists by position
   * -- a coupling that would silently break under a future reorder of either list.
   */
  private data class IndexedCustomImpressionQualificationFilterSpec(
    val requestIndex: Int,
    val specs: List<ImpressionQualificationFilterSpec>,
  )

  private data class PreparedBasicReport(
    val campaignGroup: CampaignGroupResolution,
    val reportingSetMaps: ReportingSetMaps<*>,
    val effectiveFilters: List<ReportingImpressionQualificationFilter>,
    val filterSpecsByName: Map<String, List<ImpressionQualificationFilterSpec>>,
    val metricSpecsByReportingSet: Map<ReportingSet, List<InternalMetricCalculationSpec.Details>>,
  )

  override suspend fun createBasicReport(request: CreateBasicReportRequest): BasicReport {
    val parentKey = MeasurementConsumerKey.fromName(request.parent)
    if (parentKey == null || request.basicReportId.isEmpty()) {
      return createBasicReportInternal(request)
    }
    val basicReportName =
      BasicReportKey(parentKey.measurementConsumerId, request.basicReportId).toName()
    return ReportTracing.traceSuspending(
      spanName = "reporting.basic_report.create",
      attributes =
        Attributes.builder()
          .put(ReportTraceAttributes.BASIC_REPORT_NAME, basicReportName)
          .put(ReportTraceAttributes.LIFECYCLE_STAGE, "basic_report_creation")
          .put(ReportTraceAttributes.OUTCOME, "started")
          .build(),
    ) {
      val basicReport = createBasicReportInternal(request)
      Span.current()
        .setAttribute(ReportTraceAttributes.BASIC_REPORT_STATE, basicReport.state.name)
        .setAttribute(ReportTraceAttributes.OUTCOME, "succeeded")
      basicReport
    }
  }

  private suspend fun createBasicReportInternal(request: CreateBasicReportRequest): BasicReport {
    val eventTemplateFieldsByPath = eventMessageDescriptor.eventTemplateFieldsByPath

    // The Campaign Group is either supplied by the caller (when campaign_group is specified) or,
    // when campaign_group is empty, synthesized by the server from the ReportingSet components.
    // Read the supplied Campaign Group (if any) up front so request validation can enforce the
    // corresponding component-type rules; synthesis runs after validation.
    val suppliedCampaignGroup: ReportingSet? =
      if (request.basicReport.campaignGroup.isEmpty()) {
        // ReportingSet ReportingUnit components (the only case where campaign_group may be omitted)
        // are gated behind a deployment flag. When disabled, campaign_group is required as before.
        if (!enableReportingSetReportingUnitComponents) {
          throw RequiredFieldNotSetException("basic_report.campaign_group") { fieldPath ->
              "$fieldPath must be specified when ReportingSet ReportingUnits are not enabled"
            }
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
        null
      } else {
        val campaignGroupKey =
          ReportingSetKey.fromName(request.basicReport.campaignGroup)
            ?: throw InvalidFieldValueException("basic_report.campaign_group") { fieldPath ->
                "$fieldPath is not a valid ReportingSet resource name"
              }
              .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        val campaignGroup: ReportingSet =
          try {
            getReportingSet(campaignGroupKey)
          } catch (e: ReportingSetNotFoundException) {
            throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          } catch (e: InternalReportingSetsException) {
            throw Status.INTERNAL.withDescription(e.message).withCause(e).asRuntimeException()
          }
        if (campaignGroup.campaignGroup != campaignGroup.name) {
          throw CampaignGroupInvalidException(request.basicReport.campaignGroup)
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        }
        campaignGroup
      }

    val (parentKey: MeasurementConsumerKey, requestImpressionQualificationFilterKeys) =
      try {
        CreateBasicReportRequestValidation.validateRequest(
          request,
          suppliedCampaignGroup,
          defaultReportStartHour != null,
          eventTemplateFieldsByPath,
        )
      } catch (e: RequiredFieldNotSetException) {
        throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      } catch (e: InvalidFieldValueException) {
        throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      } catch (e: FieldUnimplementedException) {
        throw e.asStatusRuntimeException(Status.Code.UNIMPLEMENTED)
      } catch (e: DataProviderNotFoundForCampaignGroupException) {
        throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
      } catch (e: EventTemplateFieldInvalidException) {
        throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

    val reportingSetComponentsByName =
      if (suppliedCampaignGroup == null) {
        try {
          getCampaignGroupComponents(request, parentKey)
        } catch (e: ReportingSetNotFoundException) {
          throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        } catch (e: InvalidFieldValueException) {
          throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        } catch (e: InternalReportingSetsException) {
          throw Status.INTERNAL.withDescription(e.message).withCause(e).asRuntimeException()
        }
      } else {
        emptyMap()
      }
    val campaignDataProviderNames =
      suppliedCampaignGroup?.let(::dataProviderNames)
        ?: reportingSetComponentsByName.values.flatMapTo(mutableSetOf(), ::dataProviderNames)

    val effectiveReportStart =
      if (defaultReportStartHour != null) {
        if (request.basicReport.reportingInterval.hasReportStartDate()) {
          dateTime {
            year = request.basicReport.reportingInterval.reportStartDate.year
            month = request.basicReport.reportingInterval.reportStartDate.month
            day = request.basicReport.reportingInterval.reportStartDate.day
            hours = defaultReportStartHour.hour
            val zoneId = defaultReportStartHour.zoneId
            if (zoneId is ZoneOffset) {
              utcOffset = Durations.fromSeconds(zoneId.totalSeconds.toLong())
            } else {
              timeZone = timeZone { id = zoneId.id }
            }
          }
        } else {
          request.basicReport.reportingInterval.reportStart
        }
      } else {
        request.basicReport.reportingInterval.reportStart
      }

    val requestedModelLine = request.basicReport.modelLine
    val validModelLines =
      enumerateDataEligibleModelLines(
        requestedModelLine,
        request.basicReport.reportingInterval,
        effectiveReportStart,
        campaignDataProviderNames,
        parentKey,
      )
    val initialModelLine = validModelLines.findDataEligibleModelLine(requestedModelLine)

    val requiredPermissionIds = buildSet {
      add(Permission.CREATE)

      if (initialModelLine?.type == ModelLine.Type.DEV) {
        add(Permission.CREATE_WITH_DEV_MODEL_LINE)
      }
    }

    authorization.check(request.parent, requiredPermissionIds)

    fun findVersionError(modelLine: ModelLine): StatusRuntimeException? {
      val eventTemplateVersion = ModelLineEventTemplateVersions.resolve(modelLine)
      unsupportedEventTemplateVersion(modelLine.name, eventTemplateVersion)?.let {
        return it
      }
      return try {
        CreateBasicReportRequestValidation.validateEventTemplateVersion(
          request.basicReport,
          eventTemplateFieldsByPath,
          eventTemplateVersion,
          modelLine.name,
        )
        null
      } catch (e: EventTemplateFieldInvalidException) {
        e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }

    val initialValidationError =
      if (initialModelLine != null) findVersionError(initialModelLine)
      else dataIneligibleModelLineError(requestedModelLine)
    val selectedModelLine =
      when {
        initialValidationError == null -> initialModelLine
        initialModelLine != null && requestedModelLine.isEmpty() ->
          validModelLines.asSequence().drop(1).firstOrNull { findVersionError(it) == null }
        else -> null
      }

    fun checkSavedRequestInputs(report: InternalBasicReport) {
      if (!matchesSavedCreateRequest(report, request)) {
        throw InvalidFieldValueException("request_id") {
            "The request ID is already associated with different report inputs"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }

    suspend fun checkSavedModelLine(modelLineName: String, reportStart: DateTime) {
      val savedModelLine =
        enumerateDataEligibleModelLines(
            modelLineName,
            request.basicReport.reportingInterval,
            reportStart,
            campaignDataProviderNames,
            parentKey,
          )
          .findDataEligibleModelLine(modelLineName)
          ?: throw dataIneligibleModelLineError(modelLineName)
      if (savedModelLine.type == ModelLine.Type.DEV) {
        authorization.check(request.parent, setOf(Permission.CREATE_WITH_DEV_MODEL_LINE))
      }
      findVersionError(savedModelLine)?.let { throw it }
    }

    suspend fun prepareReport(
      savedReport: InternalBasicReport? = null,
      previousPreparation: PreparedBasicReport? = null,
    ): PreparedBasicReport {
      val campaignGroupResolution =
        previousPreparation?.campaignGroup
          ?: if (suppliedCampaignGroup != null) {
            resolveSuppliedCampaignGroup(suppliedCampaignGroup)
          } else {
            try {
              synthesizeCampaignGroup(reportingSetComponentsByName, parentKey)
            } catch (e: InternalReportingSetsException) {
              throw Status.INTERNAL.withDescription(e.message).withCause(e).asRuntimeException()
            }
          }

      // Creates ReportingSets after authorization and validation, or when resuming a saved request.
      val reportingSetMaps =
        previousPreparation?.reportingSetMaps ?: buildReportingSetMaps(campaignGroupResolution)

      val savedEffectiveFilters =
        savedReport?.details?.effectiveImpressionQualificationFiltersList?.takeIf {
          it.isNotEmpty()
        }

      val baseImpressionQualificationFilterKeys: List<ImpressionQualificationFilterKey> =
        if (savedEffectiveFilters == null) {
          baseExternalImpressionQualificationFilterIds.map { ImpressionQualificationFilterKey(it) }
        } else {
          savedEffectiveFilters
            .mapNotNull {
              it.externalImpressionQualificationFilterId
                .takeIf(String::isNotEmpty)
                ?.let(::ImpressionQualificationFilterKey)
            }
            .filter { it !in requestImpressionQualificationFilterKeys }
        }

      val baseImpressionQualificationFilterNames =
        baseImpressionQualificationFilterKeys.map { it.toName() }

      val impressionQualificationFilterKeyByName: Map<String, ImpressionQualificationFilterKey> =
        (baseImpressionQualificationFilterKeys + requestImpressionQualificationFilterKeys)
          .associateBy { it.toName() }
      val effectiveReportingImpressionQualificationFilters:
        List<ReportingImpressionQualificationFilter> =
        savedEffectiveFilters?.map { it.toReportingImpressionQualificationFilter() }
          ?: (baseImpressionQualificationFilterNames.map {
            reportingImpressionQualificationFilter { impressionQualificationFilter = it }
          } +
            request.basicReport.impressionQualificationFiltersList.filter {
              it.impressionQualificationFilter !in baseImpressionQualificationFilterNames
            })
      if (effectiveReportingImpressionQualificationFilters.isEmpty()) {
        throw RequiredFieldNotSetException("basic_report.impression_qualification_filters") {
            fieldPath ->
            "$fieldPath must be set when there are no base ImpressionQualificationFilters configured"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

      // Validates that IQFs exist as in addition to creating the Map
      val impressionQualificationFilterSpecsByName:
        Map<String, List<ImpressionQualificationFilterSpec>> =
        if (savedEffectiveFilters != null) {
          savedEffectiveFilters
            .filter { it.externalImpressionQualificationFilterId.isNotEmpty() }
            .associate { savedFilter ->
              ImpressionQualificationFilterKey(savedFilter.externalImpressionQualificationFilterId)
                .toName() to
                savedFilter.filterSpecsList.map { it.toImpressionQualificationFilterSpec() }
            }
        } else {
          effectiveReportingImpressionQualificationFilters
            .filter { it.hasImpressionQualificationFilter() }
            .associate {
              val impressionQualificationFilterKey =
                impressionQualificationFilterKeyByName.getValue(it.impressionQualificationFilter)
              val internalImpressionQualificationFilter: InternalImpressionQualificationFilter =
                try {
                  getInternalImpressionQualificationFilter(impressionQualificationFilterKey)
                } catch (e: ImpressionQualificationFilterNotFoundException) {
                  throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
                }
              val filterSpecs =
                internalImpressionQualificationFilter.filterSpecsList.map { internalFilterSpec ->
                  internalFilterSpec.toImpressionQualificationFilterSpec()
                }

              it.impressionQualificationFilter to filterSpecs
            }
        }

      val customFilterSpecs: List<IndexedCustomImpressionQualificationFilterSpec> = buildList {
        addAll(
          request.basicReport.impressionQualificationFiltersList
            .withIndex()
            .filter { it.value.hasCustom() }
            .map { (requestIndex, customIqf) ->
              val normalizedCustomSpecs: Iterable<ImpressionQualificationFilterSpec> =
                normalizeImpressionQualificationFilterSpecs(customIqf.custom.filterSpecList)

              // Check if custom ImpressionQualificationFilter already exists
              impressionQualificationFilterSpecsByName.forEach { (iqFName, existingIqfSpecs) ->
                val normalizedExistingIqfSpecs =
                  normalizeImpressionQualificationFilterSpecs(existingIqfSpecs)

                if (normalizedCustomSpecs == normalizedExistingIqfSpecs) {
                  throw InvalidFieldValueException(
                      "basic_report.impression_qualification_filters"
                    ) { fieldPath ->
                      "$fieldPath contains a custom ReportingImpressionQualificationFilter that matches $iqFName"
                    }
                    .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
                }
              }
              IndexedCustomImpressionQualificationFilterSpec(
                requestIndex = requestIndex,
                specs = customIqf.custom.filterSpecList,
              )
            }
        )
      }

      // Tag each effective IQF's filter specs with its provenance so CEL-validation failures inside
      // buildReportingSetMetricCalculationSpecDetailsMap can be routed back to a meaningful error
      // site: user-supplied entries to INVALID_ARGUMENT with the request index, server-configured
      // base IQFs to INTERNAL. The request-index for user entries is the position in
      // `request.basicReport.impression_qualification_filters` -- NOT the position in the merged
      // effective list, which prepends base IQFs and reorders.
      //
      // Named IQFs: build a (name -> request index) map once and look up by name, so the source
      // construction does not silently depend on `effectiveReportingImpressionQualificationFilters`
      // preserving request order.
      //
      // Custom IQFs: take the index directly from `customFilterSpecs`, which carries the request
      // index alongside the spec list (see [IndexedCustomImpressionQualificationFilterSpec]).
      val namedRequestIndexByName: Map<String, Int> =
        request.basicReport.impressionQualificationFiltersList
          .withIndex()
          .filter { it.value.hasImpressionQualificationFilter() }
          .associate { (index, iqf) -> iqf.impressionQualificationFilter to index }
      val sourcedImpressionQualificationFilterSpecs:
        List<SourcedImpressionQualificationFilterSpecs> =
        buildList {
          for ((name, specs) in impressionQualificationFilterSpecsByName) {
            val source =
              if (name in baseImpressionQualificationFilterNames) {
                ImpressionQualificationFilterSpecsSource.Base(
                  externalImpressionQualificationFilterId =
                    impressionQualificationFilterKeyByName
                      .getValue(name)
                      .impressionQualificationFilterId
                )
              } else {
                ImpressionQualificationFilterSpecsSource.Named(
                  requestIndex = namedRequestIndexByName.getValue(name),
                  impressionQualificationFilterName = name,
                )
              }
            add(SourcedImpressionQualificationFilterSpecs(specs, source))
          }
          for (indexedCustom in customFilterSpecs) {
            add(
              SourcedImpressionQualificationFilterSpecs(
                specs = indexedCustom.specs,
                source =
                  ImpressionQualificationFilterSpecsSource.Custom(
                    requestIndex = indexedCustom.requestIndex
                  ),
              )
            )
          }
        }

      // CEL compile-check the generated filter strings BEFORE the internal create call below. A
      // bad-CEL request must surface as a failure on `createBasicReport` and leave no internal
      // BasicReport row -- the EDP requisition path would otherwise fail at fulfillment time with
      // an opaque "does not evaluate to a boolean" error against a row that the user thought
      // succeeded. Any future refactor that reorders these blocks (or pushes CEL validation into a
      // post-create step) reintroduces the orphan-row bug PR #4077 was written to prevent. The
      // exception routing (Custom -> INVALID_ARGUMENT, Base/Named -> INTERNAL) is enforced inside
      // `validateImpressionQualificationFilterCel` -- see its KDoc for the rationale.
      val reportingSetsMetricCalculationSpecDetailsMap:
        Map<ReportingSet, List<InternalMetricCalculationSpec.Details>> =
        try {
          buildReportingSetMetricCalculationSpecDetailsMap(
            campaignGroupName = campaignGroupResolution.campaignGroup.name,
            impressionQualificationFilterSpecs = sourcedImpressionQualificationFilterSpecs,
            dataProviderPrimitiveReportingSetMap =
              reportingSetMaps.primitiveReportingSetsByComponentKey.mapKeys { it.key.toName() },
            resultGroupSpecs = request.basicReport.resultGroupSpecsList,
            eventTemplateFieldsByPath = eventTemplateFieldsByPath,
            env = filterEnv,
            emitCelNullGuardsForNestedMembers = emitCelNullGuardsForNestedMembers,
          )
        } catch (e: InvalidFieldValueException) {
          throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }

      return PreparedBasicReport(
        campaignGroupResolution,
        reportingSetMaps,
        effectiveReportingImpressionQualificationFilters,
        impressionQualificationFilterSpecsByName,
        reportingSetsMetricCalculationSpecDetailsMap,
      )
    }

    var validationError =
      if (selectedModelLine == null) checkNotNull(initialValidationError) else null
    val preparation =
      if (validationError == null) {
        try {
          prepareReport()
        } catch (e: StatusRuntimeException) {
          when (e.status.code) {
            Status.Code.INVALID_ARGUMENT,
            Status.Code.FAILED_PRECONDITION -> {
              validationError = e
              null
            }
            else -> throw e
          }
        }
      } else {
        null
      }
    // An existing report with matching inputs is a candidate for a retry. Its report ID
    // is unique within the consumer, so create can only reuse it via the request ID binding.
    val retryCandidate =
      validationError?.let { error ->
        if (request.requestId.isEmpty()) {
          throw error
        }
        val candidate = findBasicReportById(parentKey.measurementConsumerId, request.basicReportId)
        if (candidate == null || !matchesSavedCreateRequest(candidate, request)) {
          throw error
        }
        candidate
      }
    val proposedBasicReport =
      retryCandidate?.copy { clearResultDetails() }
        ?: checkNotNull(preparation).let { prepared ->
          request.basicReport.toInternal(
            cmmsMeasurementConsumerId = parentKey.measurementConsumerId,
            basicReportId = request.basicReportId,
            campaignGroupId = prepared.campaignGroup.campaignGroupKey.reportingSetId,
            campaignGroupSynthesized = prepared.campaignGroup.synthesized,
            createReportRequestId = UUID.randomUUID().toString(),
            reportingImpressionQualificationFilters =
              request.basicReport.impressionQualificationFiltersList,
            effectiveReportingImpressionQualificationFilters = prepared.effectiveFilters,
            impressionQualificationFilterSpecsByName = prepared.filterSpecsByName,
            effectiveModelLine = checkNotNull(selectedModelLine).name,
            effectiveReportStart = effectiveReportStart,
          )
        }
    // A multimeasurement BasicReport is planned before anything is created, so that one with no
    // multimeasurement form leaves nothing behind. A retry of an existing BasicReport plans
    // nothing, since the create call returns the existing one, which may have been created on the
    // legacy path and so not fit the multimeasurement limits.
    val reportComputations: List<ReportComputation> =
      if (preparation == null || !isMultimeasurement(parentKey) || isRetryOfSavedReport(request)) {
        emptyList()
      } else {
        val components: Map<String, ReportingSet> =
          preparation.reportingSetMaps.primitiveReportingSetsByComponentKey.mapKeys {
            it.key.toName()
          }
        val plan: MultimeasurementCompiler.Plan =
          try {
            multimeasurementCompiler.plan(proposedBasicReport, components.toCompilerComponents())
          } catch (e: IllegalArgumentException) {
            throw Status.INVALID_ARGUMENT.withDescription(e.message)
              .withCause(e)
              .asRuntimeException()
          }
        // Results are written under the composite ReportingSets, so they exist before creation.
        val nameByReportingSetComposite: Map<ReportingSet.Composite, String> =
          try {
            getOrCreateCompositeReportingSets(
              preparation.metricSpecsByReportingSet.keys,
              preparation.reportingSetMaps.nameByReportingSetComposite,
              parentKey,
            )
          } catch (e: ReportingSetNotFoundException) {
            throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          } catch (e: InternalReportingSetsException) {
            throw Status.INTERNAL.withDescription(e.message).withCause(e).asRuntimeException()
          }
        compileMultimeasurements(
          plan,
          request.basicReport,
          preparation.campaignGroup.campaignGroup.name,
          components,
          nameByReportingSetComposite,
        )
      }

    val createdInternalBasicReport =
      try {
        internalBasicReportsStub.createBasicReport(
          createBasicReportRequest {
            basicReport = proposedBasicReport
            requestId = request.requestId
            this.reportComputations += reportComputations
          }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.BASIC_REPORT_ALREADY_EXISTS ->
            validationError
              ?: BasicReportAlreadyExistsException(
                  BasicReportKey(
                      cmmsMeasurementConsumerId = parentKey.measurementConsumerId,
                      basicReportId = request.basicReportId,
                    )
                    .toName()
                )
                .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          InternalErrors.Reason.IMPRESSION_QUALIFICATION_FILTER_NOT_FOUND,
          InternalErrors.Reason.BASIC_REPORT_NOT_FOUND,
          InternalErrors.Reason.MEASUREMENT_CONSUMER_NOT_FOUND,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.METRIC_NOT_FOUND,
          InternalErrors.Reason.INVALID_METRIC_STATE_TRANSITION,
          InternalErrors.Reason.REPORT_RESULT_NOT_FOUND,
          InternalErrors.Reason.REPORTING_SET_RESULT_NOT_FOUND,
          InternalErrors.Reason.REPORTING_WINDOW_RESULT_NOT_FOUND,
          InternalErrors.Reason.BASIC_REPORT_STATE_INVALID,
          InternalErrors.Reason.INVALID_BASIC_REPORT,
          InternalErrors.Reason.REPORT_COMPUTATION_NOT_FOUND,
          InternalErrors.Reason.REPORT_COMPUTATION_STATE_INVALID,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }

    // An existing request ID can belong to a different report or a different input payload.
    checkSavedRequestInputs(createdInternalBasicReport)
    createResponseIfAdvanced(createdInternalBasicReport)?.let { response ->
      if (initialModelLine == null && requestedModelLine.isNotEmpty()) {
        // No current eligibility result tells us the type of this explicitly requested line.
        // Keep the DEV permission check on replays without requiring historical data coverage.
        val savedModelLine =
          try {
            authenticatedModelLinesStub(parentKey)
              .getModelLine(getModelLineRequest { name = requestedModelLine })
          } catch (e: StatusException) {
            if (e.status.code == Status.Code.NOT_FOUND) {
              throw checkNotNull(initialValidationError)
            }
            throw Status.INTERNAL.withDescription("Could not check the saved ModelLine.")
              .withCause(e)
              .asRuntimeException()
          }
        when (savedModelLine.type) {
          ModelLine.Type.PROD -> {}
          ModelLine.Type.DEV ->
            authorization.check(request.parent, setOf(Permission.CREATE_WITH_DEV_MODEL_LINE))
          else -> throw checkNotNull(initialValidationError)
        }
      }
      return response
    }

    val selectedModelLineName = (selectedModelLine ?: initialModelLine)?.name
    val persistedModelLine =
      createdInternalBasicReport.effectiveModelLineName
        ?: selectedModelLineName
        ?: throw checkNotNull(initialValidationError)
    val persistedReportStart = createdInternalBasicReport.savedReportStart()
    if (
      persistedModelLine != selectedModelLineName || persistedReportStart != effectiveReportStart
    ) {
      checkSavedModelLine(persistedModelLine, persistedReportStart)
    } else if (selectedModelLine == null) {
      throw checkNotNull(initialValidationError)
    }

    val savedFilters =
      createdInternalBasicReport.details.effectiveImpressionQualificationFiltersList
    val preparedReport =
      if (
        preparation != null &&
          savedFilters == proposedBasicReport.details.effectiveImpressionQualificationFiltersList
      ) {
        preparation
      } else {
        prepareReport(createdInternalBasicReport, preparation)
      }

    val basicReportName =
      BasicReportKey(parentKey.measurementConsumerId, request.basicReportId).toName()
    val report: Report =
      try {
        buildReport(
          request.basicReport,
          basicReportName,
          preparedReport.campaignGroup.campaignGroupKey,
          getOrCreateCompositeReportingSets(
            preparedReport.metricSpecsByReportingSet.keys,
            preparedReport.reportingSetMaps.nameByReportingSetComposite,
            parentKey,
          ),
          preparedReport.metricSpecsByReportingSet,
          persistedModelLine,
          persistedReportStart,
        )
      } catch (e: ReportingSetNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
      } catch (e: InternalReportingSetsException) {
        throw Status.INTERNAL.withDescription(e.message).withCause(e).asRuntimeException()
      }

    val createReportRequest = createReportRequest {
      parent = request.parent
      this.report = report
      requestId = createdInternalBasicReport.createReportRequestId
      reportId = "a${UUID.randomUUID()}"
    }

    val createdReport: Report =
      try {
        reportsStub.withForwardedTrustedCredentials().createReport(createReportRequest)
      } catch (e: StatusException) {
        if (BasicReportModelLineMismatchException.matches(e)) {
          throw e.status.asRuntimeException(e.trailers)
        }
        throw Status.INTERNAL.withCause(e).asRuntimeException()
      }
    val createdReportKey = checkNotNull(ReportKey.fromName(createdReport.name))

    try {
      internalBasicReportsStub.setExternalReportId(
        setExternalReportIdRequest {
          cmmsMeasurementConsumerId = parentKey.measurementConsumerId
          externalBasicReportId = request.basicReportId
          externalReportId = createdReportKey.reportId
        }
      )
    } catch (e: StatusException) {
      throw when (InternalErrors.getReason(e)) {
        InternalErrors.Reason.BASIC_REPORT_STATE_INVALID ->
          Status.ABORTED.withCause(e)
            .withDescription("BasicReport is no longer in a state that can be advanced")
            .asRuntimeException()
        InternalErrors.Reason.BASIC_REPORT_NOT_FOUND,
        InternalErrors.Reason.BASIC_REPORT_ALREADY_EXISTS,
        InternalErrors.Reason.IMPRESSION_QUALIFICATION_FILTER_NOT_FOUND,
        InternalErrors.Reason.MEASUREMENT_CONSUMER_NOT_FOUND,
        InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
        InternalErrors.Reason.INVALID_FIELD_VALUE,
        InternalErrors.Reason.METRIC_NOT_FOUND,
        InternalErrors.Reason.INVALID_METRIC_STATE_TRANSITION,
        InternalErrors.Reason.REPORT_RESULT_NOT_FOUND,
        InternalErrors.Reason.REPORTING_SET_RESULT_NOT_FOUND,
        InternalErrors.Reason.REPORTING_WINDOW_RESULT_NOT_FOUND,
        InternalErrors.Reason.INVALID_BASIC_REPORT,
        InternalErrors.Reason.REPORT_COMPUTATION_NOT_FOUND,
        InternalErrors.Reason.REPORT_COMPUTATION_STATE_INVALID,
        null -> Status.INTERNAL.withCause(e).asRuntimeException()
      }
    }

    logger.info {
      "Associated xmm.basic_report.name=$basicReportName xmm.report.name=${createdReport.name}"
    }
    Span.current()
      .setAttribute(ReportTraceAttributes.BASIC_REPORT_NAME, basicReportName)
      .setAttribute(ReportTraceAttributes.REPORT_NAME, createdReport.name)

    return createdInternalBasicReport.toBasicReport(
      populateDeprecatedReportingUnitEventGroupSummaries = false
    )
  }

  /**
   * Returns whether a [BasicReport] created under [measurementConsumerKey] takes the
   * multimeasurement path, in which case the BasicReports create job creates its CMMS Measurements
   * instead of a [Report] being created here.
   */
  private fun isMultimeasurement(measurementConsumerKey: MeasurementConsumerKey): Boolean =
    multimeasurementBasicReportsEnabled ||
      measurementConsumerKey.toName() in multimeasurementBasicReportsMeasurementConsumers

  /**
   * Gets an [InternalImpressionQualificationFilter].
   *
   * @throws ImpressionQualificationFilterNotFoundException
   */
  private suspend fun getInternalImpressionQualificationFilter(
    key: ImpressionQualificationFilterKey
  ): InternalImpressionQualificationFilter {
    return try {
      internalImpressionQualificationFiltersStub.getImpressionQualificationFilter(
        getImpressionQualificationFilterRequest {
          externalImpressionQualificationFilterId = key.impressionQualificationFilterId
        }
      )
    } catch (e: StatusException) {
      throw when (InternalErrors.getReason(e)) {
        InternalErrors.Reason.IMPRESSION_QUALIFICATION_FILTER_NOT_FOUND ->
          ImpressionQualificationFilterNotFoundException(key.toName())
        InternalErrors.Reason.BASIC_REPORT_NOT_FOUND,
        InternalErrors.Reason.MEASUREMENT_CONSUMER_NOT_FOUND,
        InternalErrors.Reason.BASIC_REPORT_ALREADY_EXISTS,
        InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
        InternalErrors.Reason.INVALID_FIELD_VALUE,
        InternalErrors.Reason.METRIC_NOT_FOUND,
        InternalErrors.Reason.INVALID_METRIC_STATE_TRANSITION,
        InternalErrors.Reason.REPORT_RESULT_NOT_FOUND,
        InternalErrors.Reason.REPORTING_SET_RESULT_NOT_FOUND,
        InternalErrors.Reason.REPORTING_WINDOW_RESULT_NOT_FOUND,
        InternalErrors.Reason.BASIC_REPORT_STATE_INVALID,
        InternalErrors.Reason.INVALID_BASIC_REPORT,
        InternalErrors.Reason.REPORT_COMPUTATION_NOT_FOUND,
        InternalErrors.Reason.REPORT_COMPUTATION_STATE_INVALID,
        null -> Exception("Error retrieving internal ImpressionQualificationFilter", e)
      }
    }
  }

  /** Returns the ranked Kingdom lines covering the requested dates and providers. */
  private suspend fun enumerateDataEligibleModelLines(
    requestModelLine: String,
    reportingInterval: ReportingInterval,
    effectiveReportStart: DateTime,
    dataProviderNames: Iterable<String>,
    measurementConsumerKey: MeasurementConsumerKey,
  ): List<ModelLine> {
    val validModelLines: List<ModelLine> =
      try {
          authenticatedModelLinesStub(measurementConsumerKey)
            .enumerateValidModelLines(
              enumerateValidModelLinesRequest {
                parent = ModelSuiteKey(ResourceKey.WILDCARD_ID, ResourceKey.WILDCARD_ID).toName()
                timeInterval = interval {
                  startTime = effectiveReportStart.toTimestamp()
                  endTime =
                    effectiveReportStart
                      .copy {
                        day = reportingInterval.reportEnd.day
                        month = reportingInterval.reportEnd.month
                        year = reportingInterval.reportEnd.year
                      }
                      .toTimestamp()
                }
                dataProviders += dataProviderNames
                if (requestModelLine.isNotEmpty()) {
                  types += listOf(ModelLine.Type.PROD, ModelLine.Type.DEV)
                }
              }
            )
        } catch (e: StatusException) {
          throw Exception("Error enumerating valid ModelLines", e)
        }
        .modelLinesList
    return validModelLines
  }

  private fun authenticatedModelLinesStub(
    measurementConsumerKey: MeasurementConsumerKey
  ): KingdomModelLinesCoroutineStub {
    val measurementConsumerName = measurementConsumerKey.toName()
    val measurementConsumerConfig =
      checkNotNull(measurementConsumerConfigs.configsMap[measurementConsumerName]) {
        "Config not found for $measurementConsumerName"
      }
    val measurementConsumerCredentials =
      MeasurementConsumerCredentials.fromConfig(measurementConsumerKey, measurementConsumerConfig)
    return kingdomModelLinesStub.withAuthenticationKey(
      measurementConsumerCredentials.callCredentials.apiAuthenticationKey
    )
  }

  private fun List<ModelLine>.findDataEligibleModelLine(requestModelLine: String): ModelLine? {
    return if (requestModelLine.isEmpty()) firstOrNull() else find { it.name == requestModelLine }
  }

  private fun dataIneligibleModelLineError(requestModelLine: String): StatusRuntimeException {
    return if (requestModelLine.isEmpty()) {
      NoActiveModelLineException().asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } else {
      ModelLineNotActiveException(requestModelLine)
        .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }
  }

  private fun unsupportedEventTemplateVersion(
    modelLine: String,
    eventTemplateVersion: Int,
  ): StatusRuntimeException? {
    if (eventTemplateVersion <= maxEventTemplateVersion) return null

    return Status.FAILED_PRECONDITION.withDescription(
        "ModelLine $modelLine requires event template version $eventTemplateVersion; " +
          "Reporting supports versions up to $maxEventTemplateVersion."
      )
      .asRuntimeException()
  }

  /**
   * Returns whether [request] is a retry of a saved `BasicReport` with the same inputs, which the
   * create call returns as is.
   */
  private suspend fun isRetryOfSavedReport(request: CreateBasicReportRequest): Boolean {
    if (request.requestId.isEmpty()) {
      return false
    }
    val parentKey = checkNotNull(MeasurementConsumerKey.fromName(request.parent))
    val saved: InternalBasicReport =
      findBasicReportById(parentKey.measurementConsumerId, request.basicReportId) ?: return false
    return matchesSavedCreateRequest(saved, request)
  }

  /** Finds a candidate for an idempotent retry by its public report ID. */
  private suspend fun findBasicReportById(
    measurementConsumerId: String,
    basicReportId: String,
  ): InternalBasicReport? {
    return try {
      internalBasicReportsStub.getBasicReport(
        internalGetBasicReportRequest {
          cmmsMeasurementConsumerId = measurementConsumerId
          externalBasicReportId = basicReportId
        }
      )
    } catch (e: StatusException) {
      when (e.status.code) {
        Status.Code.NOT_FOUND -> null
        Status.Code.UNAVAILABLE ->
          throw BasicReportRetryLookupUnavailableException()
            .asStatusRuntimeException(Status.Code.UNAVAILABLE)
        else -> throw Status.INTERNAL.withCause(e).asRuntimeException()
      }
    }
  }

  /** Checks the saved inputs before allowing a request to bypass the new version validation. */
  private fun matchesSavedCreateRequest(
    existing: InternalBasicReport,
    request: CreateBasicReportRequest,
  ): Boolean {
    val requested = request.basicReport
    val saved = existing.details
    val savedInterval = saved.reportingInterval
    val requestedInterval = requested.reportingInterval
    val savedCampaignGroup =
      if (saved.campaignGroupSynthesized) {
        ""
      } else {
        ReportingSetKey(existing.cmmsMeasurementConsumerId, existing.externalCampaignGroupId)
          .toName()
      }
    return existing.externalBasicReportId == request.basicReportId &&
      savedCampaignGroup == requested.campaignGroup &&
      (if (existing.hasModelLineKey() && !existing.modelLineSystemSpecified) {
        existing.effectiveModelLineName == requested.modelLine
      } else {
        requested.modelLine.isEmpty()
      }) &&
      saved.title == requested.title &&
      savedInterval.reportStart == requestedInterval.reportStart &&
      savedInterval.reportStartDate == requestedInterval.reportStartDate &&
      savedInterval.reportEnd == requestedInterval.reportEnd &&
      saved.resultGroupSpecsList == requested.resultGroupSpecsList.map { it.toInternal() } &&
      saved.impressionQualificationFiltersList.map {
        it.toReportingImpressionQualificationFilter().toReplayInput()
      } == requested.impressionQualificationFiltersList.map { it.toReplayInput() }
  }

  // Compare only fields CreateBasicReport persists from the caller's filter. The resolved specs
  // for a named filter come from the server, and protobuf unknown fields are ignored on create.
  private fun ReportingImpressionQualificationFilter.toReplayInput() =
    toInternal(mapOf(impressionQualificationFilter to emptyList()))

  private fun InternalBasicReport.savedReportStart(): DateTime =
    details.reportingInterval.let { interval ->
      if (interval.hasEffectiveReportStart()) interval.effectiveReportStart
      else interval.reportStart
    }

  /** Returns the create response if the existing report can be replayed without resuming work. */
  private fun createResponseIfAdvanced(report: InternalBasicReport): BasicReport? {
    @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf enums cannot be null.
    return when (report.state) {
      InternalBasicReport.State.CREATED -> null
      InternalBasicReport.State.CREATED_MULTIMEASUREMENT,
      InternalBasicReport.State.MEASUREMENTS_CREATED,
      InternalBasicReport.State.REPORT_CREATED,
      InternalBasicReport.State.UNPROCESSED_RESULTS_READY,
      InternalBasicReport.State.SUCCEEDED ->
        report.toBasicReport(populateDeprecatedReportingUnitEventGroupSummaries = false)
      InternalBasicReport.State.FAILED,
      InternalBasicReport.State.INVALID ->
        throw Status.ABORTED.withDescription(
            "BasicReport is in a terminal state and cannot be advanced"
          )
          .asRuntimeException()
      InternalBasicReport.State.STATE_UNSPECIFIED,
      InternalBasicReport.State.UNRECOGNIZED ->
        throw Status.INTERNAL.withDescription("BasicReport has an unrecognized state")
          .asRuntimeException()
    }
  }

  override suspend fun getBasicReport(request: GetBasicReportRequest): BasicReport {
    if (request.name.isEmpty()) {
      throw RequiredFieldNotSetException("name")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val (measurementConsumerKey, basicReportId) =
      BasicReportKey.fromName(request.name)
        ?: throw InvalidFieldValueException("name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    return ReportTracing.traceSuspending(
      spanName = "reporting.basic_report.get",
      attributes =
        Attributes.builder()
          .put(ReportTraceAttributes.BASIC_REPORT_NAME, request.name)
          .put(ReportTraceAttributes.LIFECYCLE_STAGE, "basic_report_api_fetch")
          .put(ReportTraceAttributes.OUTCOME, "started")
          .build(),
    ) {
      getBasicReportInternal(request, measurementConsumerKey, basicReportId)
    }
  }

  private suspend fun getBasicReportInternal(
    request: GetBasicReportRequest,
    measurementConsumerKey: MeasurementConsumerKey,
    basicReportId: String,
  ): BasicReport {
    authorization.check(listOf(request.name, measurementConsumerKey.toName()), Permission.GET)

    val internalBasicReport: InternalBasicReport =
      try {
        internalBasicReportsStub.getBasicReport(
          internalGetBasicReportRequest {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalBasicReportId = basicReportId
            excludeDeprecatedEventGroupSummaries = request.excludeDeprecatedEventGroupSummaries
          }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.BASIC_REPORT_NOT_FOUND ->
            BasicReportNotFoundException(request.name, e)
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.MEASUREMENT_CONSUMER_NOT_FOUND,
          InternalErrors.Reason.BASIC_REPORT_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.METRIC_NOT_FOUND,
          InternalErrors.Reason.INVALID_METRIC_STATE_TRANSITION,
          InternalErrors.Reason.IMPRESSION_QUALIFICATION_FILTER_NOT_FOUND,
          InternalErrors.Reason.REPORT_RESULT_NOT_FOUND,
          InternalErrors.Reason.REPORTING_SET_RESULT_NOT_FOUND,
          InternalErrors.Reason.REPORTING_WINDOW_RESULT_NOT_FOUND,
          InternalErrors.Reason.BASIC_REPORT_STATE_INVALID,
          InternalErrors.Reason.INVALID_BASIC_REPORT,
          InternalErrors.Reason.REPORT_COMPUTATION_NOT_FOUND,
          InternalErrors.Reason.REPORT_COMPUTATION_STATE_INVALID,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }

    val basicReport =
      internalBasicReport.toBasicReport(!request.excludeDeprecatedEventGroupSummaries)
    Span.current()
      .setAttribute(ReportTraceAttributes.BASIC_REPORT_STATE, basicReport.state.name)
      .setAttribute(ReportTraceAttributes.OUTCOME, "succeeded")
      .addEvent(
        "reporting.basic_report.returned",
        io.opentelemetry.api.common.Attributes.builder()
          .put(ReportTraceAttributes.LIFECYCLE_STAGE, "basic_report_api_fetch")
          .put(ReportTraceAttributes.BASIC_REPORT_STATE, basicReport.state.name)
          .put(ReportTraceAttributes.OUTCOME, "succeeded")
          .build(),
      )
    return basicReport
  }

  override suspend fun listBasicReports(
    request: ListBasicReportsRequest
  ): ListBasicReportsResponse {
    if (request.parent.isEmpty()) {
      throw RequiredFieldNotSetException("parent")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    if (request.pageSize < 0) {
      throw InvalidFieldValueException("page_size")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    authorization.check(request.parent, Permission.LIST)

    val internalListBasicReportsResponse =
      try {
        val internalRequest: InternalListBasicReportsRequest = request.toInternal()
        // Retry the same cursor with fewer reports; only a successful page advances it.
        AdaptiveRequestSize.call(
            startingSize = internalRequest.pageSize,
            minimumSize = 1,
            shouldReduceSize = BatchSizeErrors::isMessageSizeError,
            onSizeReduced = { oldSize, newSize ->
              logger.info("Reducing BasicReport list page size from $oldSize to $newSize")
            },
          ) { pageSize ->
            internalBasicReportsStub.listBasicReports(
              internalRequest.copy { this.pageSize = pageSize }
            )
          }
          .response
      } catch (e: InvalidFieldValueException) {
        throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      } catch (e: ArgumentChangedInRequestForNextPageException) {
        throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.INVALID_FIELD_VALUE ->
            Status.INVALID_ARGUMENT.withCause(e).asRuntimeException()
          InternalErrors.Reason.BASIC_REPORT_NOT_FOUND,
          InternalErrors.Reason.MEASUREMENT_CONSUMER_NOT_FOUND,
          InternalErrors.Reason.BASIC_REPORT_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.METRIC_NOT_FOUND,
          InternalErrors.Reason.INVALID_METRIC_STATE_TRANSITION,
          InternalErrors.Reason.IMPRESSION_QUALIFICATION_FILTER_NOT_FOUND,
          InternalErrors.Reason.REPORT_RESULT_NOT_FOUND,
          InternalErrors.Reason.REPORTING_SET_RESULT_NOT_FOUND,
          InternalErrors.Reason.REPORTING_WINDOW_RESULT_NOT_FOUND,
          InternalErrors.Reason.BASIC_REPORT_STATE_INVALID,
          InternalErrors.Reason.INVALID_BASIC_REPORT,
          InternalErrors.Reason.REPORT_COMPUTATION_NOT_FOUND,
          InternalErrors.Reason.REPORT_COMPUTATION_STATE_INVALID,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }
    if (
      internalListBasicReportsResponse.basicReportsList.isEmpty() &&
        internalListBasicReportsResponse.unreachableList.isEmpty()
    ) {
      return ListBasicReportsResponse.getDefaultInstance()
    }

    val populateDeprecated = !request.excludeDeprecatedEventGroupSummaries
    return listBasicReportsResponse {
      this.basicReports +=
        internalListBasicReportsResponse.basicReportsList
          .map { it.toBasicReport(populateDeprecated) }
          .toList()
      unreachable += internalListBasicReportsResponse.unreachableList
      if (internalListBasicReportsResponse.hasNextPageToken()) {
        nextPageToken =
          internalListBasicReportsResponse.nextPageToken.toByteString().base64UrlEncode()
      }
    }
  }

  /**
   * Gets a single [ReportingSet].
   *
   * @throws ReportingSetNotFoundException
   * @throws InternalReportingSetsException
   */
  private suspend fun getReportingSet(key: ReportingSetKey): ReportingSet {
    return try {
      internalReportingSetsStub
        .batchGetReportingSets(
          batchGetReportingSetsRequest {
            cmmsMeasurementConsumerId = key.cmmsMeasurementConsumerId
            externalReportingSetIds += key.reportingSetId
          }
        )
        .reportingSetsList
        .first()
        .toReportingSet()
    } catch (e: StatusException) {
      throw when (ReportingInternalException.getErrorCode(e)) {
        ErrorCode.REPORTING_SET_NOT_FOUND -> ReportingSetNotFoundException(key.toName())
        ErrorCode.MEASUREMENT_CONSUMER_NOT_FOUND,
        ErrorCode.REPORTING_SET_ALREADY_EXISTS,
        ErrorCode.CAMPAIGN_GROUP_INVALID,
        ErrorCode.UNKNOWN_ERROR,
        ErrorCode.MEASUREMENT_ALREADY_EXISTS,
        ErrorCode.MEASUREMENT_NOT_FOUND,
        ErrorCode.MEASUREMENT_CALCULATION_TIME_INTERVAL_NOT_FOUND,
        ErrorCode.REPORT_NOT_FOUND,
        ErrorCode.MEASUREMENT_STATE_INVALID,
        ErrorCode.MEASUREMENT_CONSUMER_ALREADY_EXISTS,
        ErrorCode.METRIC_ALREADY_EXISTS,
        ErrorCode.REPORT_ALREADY_EXISTS,
        ErrorCode.REPORT_SCHEDULE_ALREADY_EXISTS,
        ErrorCode.REPORT_SCHEDULE_NOT_FOUND,
        ErrorCode.REPORT_SCHEDULE_STATE_INVALID,
        ErrorCode.REPORT_SCHEDULE_ITERATION_NOT_FOUND,
        ErrorCode.REPORT_SCHEDULE_ITERATION_STATE_INVALID,
        ErrorCode.METRIC_CALCULATION_SPEC_NOT_FOUND,
        ErrorCode.METRIC_CALCULATION_SPEC_ALREADY_EXISTS,
        ErrorCode.UNRECOGNIZED,
        null -> InternalReportingSetsException("Error retrieving ReportingSet", e)
      }
    }
  }

  private fun ListBasicReportsRequest.toInternal(): InternalListBasicReportsRequest {
    val source = this

    val measurementConsumerKey =
      MeasurementConsumerKey.fromName(source.parent) ?: throw InvalidFieldValueException("parent")

    val cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId

    val pageSize =
      if (source.pageSize in 1..MAX_PAGE_SIZE) {
        source.pageSize
      } else if (source.pageSize > MAX_PAGE_SIZE) {
        MAX_PAGE_SIZE
      } else {
        DEFAULT_PAGE_SIZE
      }

    val decodedPageToken =
      if (source.pageToken.isNotEmpty()) {
        try {
          ListBasicReportsPageToken.parseFrom(source.pageToken.base64UrlDecode())
        } catch (e: InvalidProtocolBufferException) {
          throw InvalidFieldValueException("page_token", e)
        }
        // TODO(@SanjayVas): Check if filter changed since previous page or delegate the check to
        // the internal API. The former requires putting filter information into the public API's
        // page token, and the latter requires putting filter information into the internal API's
        // page token.
      } else {
        null
      }

    return internalListBasicReportsRequest {
      filter =
        InternalListBasicReportsRequestKt.filter {
          this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
          if (source.filter.hasCreateTimeAfter()) {
            createTimeAfter = source.filter.createTimeAfter
          }
        }
      this.pageSize = pageSize
      excludeDeprecatedEventGroupSummaries = source.excludeDeprecatedEventGroupSummaries
      if (decodedPageToken != null) {
        pageToken = decodedPageToken
      }
    }
  }

  /**
   * Builds the [ReportingSetMaps] for the effective Campaign Group: the Primitive ReportingSet to
   * use for each ReportingUnit component, and a map of composite ReportingSet to resource name (for
   * reusing composites already created under the Campaign Group).
   *
   * When `campaign_group` was specified, a primitive is reused or auto-minted per DataProvider
   * spanned by the Campaign Group. Otherwise the caller-supplied ReportingSet components are the
   * per-component primitives directly, so no auto-mint occurs.
   */
  private suspend fun buildReportingSetMaps(
    campaignGroupResolution: CampaignGroupResolution
  ): ReportingSetMaps<*> {
    val campaignGroupKey = campaignGroupResolution.campaignGroupKey

    // Existing ReportingSets under the effective Campaign Group, indexed for reuse: composites by
    // their set expression, primitives by their EventGroup set.
    val campaignGroupReportingSetMap: Map<ReportingSetMapKey, ReportingSet> =
      try {
        buildMap {
          internalReportingSetsStub
            .streamReportingSets(
              streamReportingSetsRequest {
                filter =
                  StreamReportingSetsRequestKt.filter {
                    cmmsMeasurementConsumerId = campaignGroupKey.cmmsMeasurementConsumerId
                    externalCampaignGroupId = campaignGroupKey.reportingSetId
                  }
                limit = 1000
              }
            )
            // Only unfiltered ReportingSets are valid reuse targets, since minted and synthesized
            // ReportingSets never have a filter. Filtered ReportingSets under the Campaign Group
            // are silently skipped here.
            // TODO(world-federation-of-advertisers/cross-media-measurement#4144): Reject filtered
            //   ReportingSets at request time instead of silently ignoring them.
            .filter { it.filter.isEmpty() }
            .collect {
              val reportingSet = it.toReportingSet()
              if (reportingSet.hasComposite()) {
                put(ReportingSetMapKey.Composite(composite = reportingSet.composite), reportingSet)
              } else {
                put(
                  ReportingSetMapKey.Primitive(
                    cmmsEventGroups = reportingSet.primitive.cmmsEventGroupsList.toSet()
                  ),
                  reportingSet,
                )
              }
            }
        }
      } catch (e: StatusException) {
        throw Status.INTERNAL.withCause(e).asRuntimeException()
      }

    // Map of composite ReportingSet to resource name.
    val reportingSetCompositeToNameMap: Map<ReportingSet.Composite, String> = buildMap {
      campaignGroupReportingSetMap
        .filter { it.key is ReportingSetMapKey.Composite }
        .forEach { put((it.key as ReportingSetMapKey.Composite).composite, it.value.name) }
    }

    if (campaignGroupResolution.synthesized) {
      // The caller-supplied ReportingSet components are the per-component primitives.
      val primitiveReportingSetsByComponentKey: Map<ReportingSetKey, ReportingSet> =
        campaignGroupResolution.reportingSetComponentsByName.mapKeys {
          checkNotNull(ReportingSetKey.fromName(it.key))
        }
      return ReportingSetComponentReportingSetMaps(
        primitiveReportingSetsByComponentKey,
        reportingSetCompositeToNameMap,
      )
    }

    // Reuse or auto-mint a primitive per DataProvider spanned by the Campaign Group's EventGroup
    // universe.
    val eventGroupsByDataProviderKey: Map<DataProviderKey, List<String>> =
      campaignGroupResolution.campaignGroup.primitive.cmmsEventGroupsList.groupBy {
        checkNotNull(EventGroupKey.fromName(it)).parentKey
      }

    val primitiveReportingSetsByComponentKey: Map<DataProviderKey, ReportingSet> = buildMap {
      for ((dataProviderKey, eventGroupNames) in eventGroupsByDataProviderKey) {
        val reportingSetMapKey =
          ReportingSetMapKey.Primitive(cmmsEventGroups = eventGroupNames.toSet())

        if (campaignGroupReportingSetMap.containsKey(reportingSetMapKey)) {
          put(dataProviderKey, campaignGroupReportingSetMap.getValue(reportingSetMapKey))
        } else {
          val id = "a${UUID.randomUUID()}"

          val primitiveReportingSet =
            try {
              internalReportingSetsStub
                .createReportingSet(
                  internalCreateReportingSetRequest {
                    externalReportingSetId = id
                    reportingSet = internalReportingSet {
                      cmmsMeasurementConsumerId = campaignGroupKey.parentKey.measurementConsumerId
                      this.externalCampaignGroupId = campaignGroupKey.reportingSetId
                      primitive =
                        ReportingSetKt.primitive { cmmsEventGroups += eventGroupNames }.toInternal()
                    }
                  }
                )
                .toReportingSet()
            } catch (e: StatusException) {
              throw Status.INTERNAL.withCause(e).asRuntimeException()
            }

          put(dataProviderKey, primitiveReportingSet)
        }
      }
    }

    return DataProviderReportingSetMaps(
      primitiveReportingSetsByComponentKey,
      reportingSetCompositeToNameMap,
    )
  }

  /**
   * Resolves a caller-supplied Campaign Group (when `campaign_group` is specified) into a
   * [CampaignGroupResolution].
   */
  private fun resolveSuppliedCampaignGroup(campaignGroup: ReportingSet): CampaignGroupResolution {
    val campaignGroupKey = checkNotNull(ReportingSetKey.fromName(campaignGroup.name))
    return CampaignGroupResolution(
      campaignGroup = campaignGroup,
      campaignGroupKey = campaignGroupKey,
      reportingSetComponentsByName = emptyMap(),
    )
  }

  /**
   * Resolves the primitive ReportingSet components for a report with no supplied Campaign Group.
   *
   * @throws ReportingSetNotFoundException if a ReportingSet component does not exist
   * @throws InvalidFieldValueException if a component is not a primitive ReportingSet
   * @throws InternalReportingSetsException on other internal errors
   */
  private suspend fun getCampaignGroupComponents(
    request: CreateBasicReportRequest,
    parentKey: MeasurementConsumerKey,
  ): Map<String, ReportingSet> {
    val componentsFieldPath = "basic_report.result_group_specs.reporting_unit.components"

    // Distinct ReportingSet components across all ResultGroupSpecs.
    val componentNames: Set<String> =
      request.basicReport.resultGroupSpecsList.flatMap { it.reportingUnit.componentsList }.toSet()

    val componentKeys: List<ReportingSetKey> =
      componentNames.map { name ->
        val key =
          ReportingSetKey.fromName(name)
            ?: throw InvalidFieldValueException(componentsFieldPath) { fieldPath ->
              "$fieldPath is not a valid ReportingSet resource name"
            }
        if (key.cmmsMeasurementConsumerId != parentKey.measurementConsumerId) {
          throw InvalidFieldValueException(componentsFieldPath) { fieldPath ->
            "$fieldPath must reference ReportingSets owned by the parent MeasurementConsumer"
          }
        }
        key
      }

    val reportingSetComponentsByName: Map<String, ReportingSet> =
      getReportingSets(parentKey, componentKeys)

    // Each component must be a primitive ReportingSet. Two components that resolve to the same
    // DataProvider set are permitted: the report post-processor keys each measured set by its
    // primitive ReportingSet id (not by DataProvider combination), so distinct ReportingSets that
    // span the same DataProviders map to distinct buckets and do not collide. (Literally-identical
    // components are already deduplicated by componentNames above.)
    for ((name, reportingSet) in reportingSetComponentsByName) {
      if (!reportingSet.hasPrimitive()) {
        throw InvalidFieldValueException(componentsFieldPath) { fieldPath ->
          "$fieldPath must each reference a primitive ReportingSet; $name is not primitive"
        }
      }
    }

    return reportingSetComponentsByName
  }

  /** Gets or creates the self-referencing Campaign Group for the validated component universe. */
  private suspend fun synthesizeCampaignGroup(
    reportingSetComponentsByName: Map<String, ReportingSet>,
    parentKey: MeasurementConsumerKey,
  ): CampaignGroupResolution {
    // Universe = union of all components' EventGroups.
    val eventGroupNames: List<String> =
      reportingSetComponentsByName.values.flatMap { it.primitive.cmmsEventGroupsList }.distinct()

    val synthesizedId = "a${UUID.randomUUID()}"
    val ensuredInternalReportingSet =
      try {
        internalReportingSetsStub.ensureSynthesizedCampaignGroupReportingSet(
          ensureSynthesizedCampaignGroupReportingSetRequest {
            externalReportingSetId = synthesizedId
            reportingSet = internalReportingSet {
              cmmsMeasurementConsumerId = parentKey.measurementConsumerId
              externalCampaignGroupId = synthesizedId
              primitive =
                ReportingSetKt.primitive { cmmsEventGroups += eventGroupNames }.toInternal()
            }
          }
        )
      } catch (e: StatusException) {
        throw InternalReportingSetsException("Error synthesizing campaign group ReportingSet", e)
      }

    val synthesizedCampaignGroup = ensuredInternalReportingSet.toReportingSet()
    return CampaignGroupResolution(
      campaignGroup = synthesizedCampaignGroup,
      campaignGroupKey =
        ReportingSetKey(
          ensuredInternalReportingSet.cmmsMeasurementConsumerId,
          ensuredInternalReportingSet.externalReportingSetId,
        ),
      reportingSetComponentsByName = reportingSetComponentsByName,
    )
  }

  /** Resource names of the DataProviders spanned by [reportingSet]'s primitive EventGroups. */
  private fun dataProviderNames(reportingSet: ReportingSet): Set<String> = buildSet {
    for (eventGroupName in reportingSet.primitive.cmmsEventGroupsList) {
      add(checkNotNull(EventGroupKey.fromName(eventGroupName)).parentKey.toName())
    }
  }

  /**
   * Batch-retrieves the [ReportingSet]s for [keys] under [parentKey], returned keyed by resource
   * name.
   *
   * @throws ReportingSetNotFoundException if any ReportingSet does not exist
   * @throws InternalReportingSetsException on other internal errors
   */
  private suspend fun getReportingSets(
    parentKey: MeasurementConsumerKey,
    keys: Collection<ReportingSetKey>,
  ): Map<String, ReportingSet> {
    return try {
      internalReportingSetsStub
        .batchGetReportingSets(
          batchGetReportingSetsRequest {
            cmmsMeasurementConsumerId = parentKey.measurementConsumerId
            externalReportingSetIds += keys.map { it.reportingSetId }
          }
        )
        .reportingSetsList
        .associate {
          val reportingSet = it.toReportingSet()
          reportingSet.name to reportingSet
        }
    } catch (e: StatusException) {
      throw when (ReportingInternalException.getErrorCode(e)) {
        ErrorCode.REPORTING_SET_NOT_FOUND -> ReportingSetNotFoundException(keys.first().toName())
        ErrorCode.MEASUREMENT_CONSUMER_NOT_FOUND,
        ErrorCode.REPORTING_SET_ALREADY_EXISTS,
        ErrorCode.CAMPAIGN_GROUP_INVALID,
        ErrorCode.UNKNOWN_ERROR,
        ErrorCode.MEASUREMENT_ALREADY_EXISTS,
        ErrorCode.MEASUREMENT_NOT_FOUND,
        ErrorCode.MEASUREMENT_CALCULATION_TIME_INTERVAL_NOT_FOUND,
        ErrorCode.REPORT_NOT_FOUND,
        ErrorCode.MEASUREMENT_STATE_INVALID,
        ErrorCode.MEASUREMENT_CONSUMER_ALREADY_EXISTS,
        ErrorCode.METRIC_ALREADY_EXISTS,
        ErrorCode.REPORT_ALREADY_EXISTS,
        ErrorCode.REPORT_SCHEDULE_ALREADY_EXISTS,
        ErrorCode.REPORT_SCHEDULE_NOT_FOUND,
        ErrorCode.REPORT_SCHEDULE_STATE_INVALID,
        ErrorCode.REPORT_SCHEDULE_ITERATION_NOT_FOUND,
        ErrorCode.REPORT_SCHEDULE_ITERATION_STATE_INVALID,
        ErrorCode.METRIC_CALCULATION_SPEC_NOT_FOUND,
        ErrorCode.METRIC_CALCULATION_SPEC_ALREADY_EXISTS,
        ErrorCode.UNRECOGNIZED,
        null -> InternalReportingSetsException("Error retrieving ReportingSets", e)
      }
    }
  }

  /**
   * Build map of MetricCalculationSpec to MetricCalculationSpec resource name using CampaignGroup
   * resource name as filter.
   */
  private suspend fun buildMetricCalculationSpecToNameMap(
    campaignGroupKey: ReportingSetKey
  ): Map<InternalMetricCalculationSpec, String> {
    // Map of MetricCalculationSpec to MetricCalculationSpec resource name for
    // MetricCalculationSpecs that already exist for the campaign group.
    return internalMetricCalculationSpecsStub
      .listMetricCalculationSpecs(
        listMetricCalculationSpecsRequest {
          cmmsMeasurementConsumerId = campaignGroupKey.cmmsMeasurementConsumerId
          filter =
            ListMetricCalculationSpecsRequestKt.filter {
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          limit = 1000
        }
      )
      .metricCalculationSpecsList
      .associate {
        it.copy {
          clearExternalMetricCalculationSpecId()
          details =
            details.copy {
              val realMetricSpecs = metricSpecs
              metricSpecs.clear()
              for (realMetricSpec in realMetricSpecs) {
                @Suppress(
                  "WHEN_ENUM_CAN_BE_NULL_IN_JAVA"
                ) // Protobuf oneof case enums cannot be null.
                when (realMetricSpec.typeCase) {
                  MetricSpec.TypeCase.REACH_AND_FREQUENCY -> {
                    metricSpecs += metricSpec {
                      reachAndFrequency = MetricSpecKt.reachAndFrequencyParams {}
                    }
                  }

                  MetricSpec.TypeCase.REACH -> {
                    metricSpecs += metricSpec { reach = MetricSpecKt.reachParams {} }
                  }

                  MetricSpec.TypeCase.IMPRESSION_COUNT -> {
                    metricSpecs += metricSpec {
                      impressionCount = MetricSpecKt.impressionCountParams {}
                    }
                  }

                  MetricSpec.TypeCase.POPULATION_COUNT -> {
                    metricSpecs += metricSpec {
                      populationCount = MetricSpecKt.populationCountParams {}
                    }
                  }

                  MetricSpec.TypeCase.WATCH_DURATION,
                  MetricSpec.TypeCase.TYPE_NOT_SET -> {}
                }
              }
            }
        } to
          MetricCalculationSpecKey(it.cmmsMeasurementConsumerId, it.externalMetricCalculationSpecId)
            .toName()
      }
  }

  /**
   * Builds a [Report]
   *
   * @param basicReport [BasicReport]
   * @param campaignGroupKey [ReportingSetKey] representing CampaignGroup
   * @param nameByReportingSetComposite Map of [ReportingSet.Composite] to ReportingSet resource
   *   name, including every composite in [reportingSetMetricCalculationSpecDetailsMap]
   * @param reportingSetMetricCalculationSpecDetailsMap Map of [ReportingSet] to List of
   *   [InternalMetricCalculationSpec.Details]
   * @param modelLine The model line to use for the report.
   * @param effectiveReportStart The report start to use for the report.
   */
  private suspend fun buildReport(
    basicReport: BasicReport,
    basicReportName: String,
    campaignGroupKey: ReportingSetKey,
    nameByReportingSetComposite: Map<ReportingSet.Composite, String>,
    reportingSetMetricCalculationSpecDetailsMap:
      Map<ReportingSet, List<InternalMetricCalculationSpec.Details>>,
    modelLine: String,
    effectiveReportStart: DateTime,
  ): Report {
    val existingMetricCalculationSpecsMap =
      buildMetricCalculationSpecToNameMap(campaignGroupKey).toMutableMap()

    return report {
      this.basicReport = basicReportName
      for (reportingSetMetricCalculationSpecDetailsEntry in
        reportingSetMetricCalculationSpecDetailsMap.entries) {
        reportingMetricEntries +=
          ReportKt.reportingMetricEntry {
            // All required ReportingSets have already been created so the name exists
            key =
              if (reportingSetMetricCalculationSpecDetailsEntry.key.hasPrimitive()) {
                reportingSetMetricCalculationSpecDetailsEntry.key.name
              } else {
                nameByReportingSetComposite.getValue(
                  reportingSetMetricCalculationSpecDetailsEntry.key.composite
                )
              }

            value =
              ReportKt.reportingMetricCalculationSpec {
                // Reuse MetricCalculationSpec or create a new one if it doesn't exist
                for (metricCalculationSpecDetails in
                  reportingSetMetricCalculationSpecDetailsEntry.value) {
                  val metricCalculationSpec = metricCalculationSpec {
                    cmmsMeasurementConsumerId = campaignGroupKey.cmmsMeasurementConsumerId
                    externalCampaignGroupId = campaignGroupKey.reportingSetId
                    cmmsModelLine = modelLine
                    details = metricCalculationSpecDetails
                  }
                  metricCalculationSpecs +=
                    existingMetricCalculationSpecsMap.getOrPut(metricCalculationSpec) {
                      val createdMetricCalculationSpec =
                        createMetricCalculationSpec(metricCalculationSpec)

                      MetricCalculationSpecKey(
                          createdMetricCalculationSpec.cmmsMeasurementConsumerId,
                          createdMetricCalculationSpec.externalMetricCalculationSpecId,
                        )
                        .toName()
                    }
                }
              }
          }
      }

      reportingInterval =
        ReportKt.reportingInterval {
          reportStart = effectiveReportStart
          reportEnd = basicReport.reportingInterval.reportEnd
        }
    }
  }

  /**
   * Compiles [plan], the multimeasurements of [publicBasicReport].
   *
   * @param primitiveReportingSetsByComponentName the primitive [ReportingSet] of each
   *   `ReportingUnit` component, by component resource name
   * @param nameByReportingSetComposite the resource name of each composite [ReportingSet],
   *   including the union of each `ReportingUnit` with more than one component whose reporting unit
   *   as a whole is written, and the unions unique and stacked incremental reach are derived from
   */
  private fun compileMultimeasurements(
    plan: MultimeasurementCompiler.Plan,
    publicBasicReport: BasicReport,
    campaignGroupName: String,
    primitiveReportingSetsByComponentName: Map<String, ReportingSet>,
    nameByReportingSetComposite: Map<ReportingSet.Composite, String>,
  ): List<ReportComputation> {
    // Written under the same ReportingSet that `GetBasicReport` reads a ReportingUnit from. Only a
    // spec that writes its reporting unit as a whole has one.
    /**
     * Returns the external ID of the `ReportingSet` of the union of the components of
     * `ResultGroupSpec` [specIndex] at [componentIndexes]: the primitive of a single component,
     * otherwise the composite union that results are also read from.
     */
    fun unionReportingSetId(specIndex: Int, componentIndexes: List<Int>): String {
      val spec: ResultGroupSpec = publicBasicReport.resultGroupSpecsList[specIndex]
      val primitiveNames: List<String> =
        componentIndexes.map {
          primitiveReportingSetsByComponentName.getValue(spec.reportingUnit.componentsList[it]).name
        }
      val name: String =
        if (primitiveNames.size == 1) {
          primitiveNames.single()
        } else {
          nameByReportingSetComposite.getValue(
            buildUnionCompositeReportingSet(campaignGroupName, primitiveNames).composite
          )
        }
      return checkNotNull(ReportingSetKey.fromName(name)).reportingSetId
    }

    val reportingUnitReportingSetIds: Map<Int, String> =
      plan.reportingUnitSpecIndexes.associateWith { specIndex ->
        val componentCount: Int =
          publicBasicReport.resultGroupSpecsList[specIndex].reportingUnit.componentsCount
        unionReportingSetId(specIndex, (0 until componentCount).toList())
      }
    val componentUnionReportingSetIds: Map<MultimeasurementCompiler.ComponentUnionKey, String> =
      plan.componentUnions.associateWith {
        unionReportingSetId(it.resultGroupSpecIndex, it.componentIndexes)
      }
    return plan.compile(reportingUnitReportingSetIds, componentUnionReportingSetIds)
  }

  private fun Map<String, ReportingSet>.toCompilerComponents():
    Map<String, MultimeasurementCompiler.ReportingUnitComponent> = mapValues { (_, reportingSet) ->
    MultimeasurementCompiler.ReportingUnitComponent(
      externalReportingSetId =
        checkNotNull(ReportingSetKey.fromName(reportingSet.name)).reportingSetId,
      cmmsEventGroups = reportingSet.primitive.cmmsEventGroupsList,
    )
  }

  /**
   * Returns the resource name of the [ReportingSet] for each composite in [reportingSets], creating
   * those not already in [nameByReportingSetComposite].
   *
   * @throws ReportingSetNotFoundException if a [ReportingSets] referenced in a set expression is
   *   not found
   * @throws InternalReportingSetsException if there was another error from the internal API
   */
  private suspend fun getOrCreateCompositeReportingSets(
    reportingSets: Collection<ReportingSet>,
    nameByReportingSetComposite: Map<ReportingSet.Composite, String>,
    parentKey: MeasurementConsumerKey,
  ): Map<ReportingSet.Composite, String> {
    val names = nameByReportingSetComposite.toMutableMap()
    for (reportingSet in reportingSets) {
      if (reportingSet.hasComposite()) {
        names.getOrPut(reportingSet.composite) {
          val createdReportingSet = createCompositeReportingSet(reportingSet, parentKey)
          ReportingSetKey(
              createdReportingSet.cmmsMeasurementConsumerId,
              createdReportingSet.externalReportingSetId,
            )
            .toName()
        }
      }
    }
    return names
  }

  /**
   * Creates a composite [ReportingSet] via the internal API.
   *
   * @param [reportingSet] Request [ReportingSet] which has not been created
   * @param [parentKey] Key of the parent of the [ReportingSet] to create
   * @throws ReportingSetNotFoundException if a [ReportingSets] referenced in the set expression is
   *   not found
   * @throws InternalReportingSetsException if there was another error from the internal API
   */
  private suspend fun createCompositeReportingSet(
    reportingSet: ReportingSet,
    parentKey: MeasurementConsumerKey,
  ): InternalReportingSet {
    require(reportingSet.hasComposite())

    val referencedReportingSets: Map<ReportingSetKey, InternalReportingSet> =
      ReportingSets.getReferencedReportingSets(
        internalReportingSetsStub,
        ReportingSets.getReferencedReportingSetKeys(reportingSet.composite.expression),
      )
    val campaignGroupKey = checkNotNull(ReportingSetKey.fromName(reportingSet.campaignGroup))
    val reportingSetId = "a${UUID.randomUUID()}"
    val request =
      ReportingSets.buildInternalCreateReportingSetRequest(
        createReportingSetRequest {
          this.reportingSetId = reportingSetId
          this.reportingSet = reportingSet
        },
        parentKey,
        campaignGroupKey,
        referencedReportingSets,
      )

    return try {
      internalReportingSetsStub.createReportingSet(request)
    } catch (e: StatusException) {
      throw InternalReportingSetsException("Error creating composite ReportingSet", e)
    }
  }

  private suspend fun createMetricCalculationSpec(
    metricCalculationSpec: MetricCalculationSpec
  ): MetricCalculationSpec {
    return internalMetricCalculationSpecsStub.createMetricCalculationSpec(
      createMetricCalculationSpecRequest {
        this.metricCalculationSpec =
          metricCalculationSpec.copy {
            details =
              details.copy {
                val metricSpecsWithDefault =
                  metricSpecs.map { it.withDefaults(metricSpecConfig, secureRandom) }
                metricSpecs.clear()
                metricSpecs += metricSpecsWithDefault
              }
          }
        externalMetricCalculationSpecId = "a${UUID.randomUUID()}"
      }
    )
  }

  /** Normalize an iteration of [ImpressionQualificationFilterSpec]. */
  private fun normalizeImpressionQualificationFilterSpecs(
    impressionQualificationFilterSpecs: Iterable<ImpressionQualificationFilterSpec>
  ): Iterable<ImpressionQualificationFilterSpec> {
    return impressionQualificationFilterSpecs
      .sortedBy { it.mediaType }
      .map { impressionQualificationFilterSpec ->
        impressionQualificationFilterSpec.copy {
          filters.clear()
          val normalizedEventFilters =
            Normalization.normalizeEventFilters(
              impressionQualificationFilterSpec.filtersList.map { it.toInternal() }
            )
          filters += normalizedEventFilters.map { it.toEventFilter() }
        }
      }
  }

  object Permission {
    private const val TYPE = "reporting.basicReports"
    const val CREATE = "$TYPE.create"
    const val CREATE_WITH_DEV_MODEL_LINE = "$TYPE.createWithDevModelLine"
    const val GET = "$TYPE.get"
    const val LIST = "$TYPE.list"
  }

  companion object {
    private val logger: Logger = Logger.getLogger(BasicReportsService::class.java.name)
    private const val DEFAULT_PAGE_SIZE = 10
    private const val MAX_PAGE_SIZE = 25
    private const val SCALING_FACTOR = 10000

    /** Specifies default values using [MetricSpecConfig] */
    private fun MetricSpec.withDefaults(
      metricSpecConfig: MetricSpecConfig,
      secureRandom: Random,
      allowSamplingIntervalWrapping: Boolean = false,
    ): MetricSpec {
      return copy {
        when (typeCase) {
          MetricSpec.TypeCase.REACH -> {
            reach =
              defaultReachParams(metricSpecConfig, secureRandom, allowSamplingIntervalWrapping)
          }
          MetricSpec.TypeCase.REACH_AND_FREQUENCY -> {
            reachAndFrequency =
              defaultReachAndFrequencyParams(
                metricSpecConfig,
                secureRandom,
                allowSamplingIntervalWrapping,
              )
          }
          MetricSpec.TypeCase.IMPRESSION_COUNT -> {
            impressionCount = defaultImpressionCountParams(metricSpecConfig, secureRandom)
          }
          MetricSpec.TypeCase.POPULATION_COUNT,
          MetricSpec.TypeCase.WATCH_DURATION,
          MetricSpec.TypeCase.TYPE_NOT_SET -> {}
        }
      }
    }

    /** Specifies default values using [MetricSpecConfig] */
    private fun defaultReachParams(
      metricSpecConfig: MetricSpecConfig,
      secureRandom: Random,
      allowSamplingIntervalWrapping: Boolean,
    ): MetricSpec.ReachParams {
      return MetricSpecKt.reachParams {
        multipleDataProviderParams =
          MetricSpecKt.samplingAndPrivacyParams {
            privacyParams =
              defaultDifferentialPrivacyParams(
                defaultEpsilon =
                  metricSpecConfig.reachParams.multipleDataProviderParams.privacyParams.epsilon,
                defaultDelta =
                  metricSpecConfig.reachParams.multipleDataProviderParams.privacyParams.delta,
              )
            vidSamplingInterval =
              metricSpecConfig.reachParams.multipleDataProviderParams.vidSamplingInterval
                .toVidSamplingInterval(secureRandom, allowSamplingIntervalWrapping)
          }

        singleDataProviderParams =
          MetricSpecKt.samplingAndPrivacyParams {
            privacyParams =
              defaultDifferentialPrivacyParams(
                defaultEpsilon =
                  metricSpecConfig.reachParams.singleDataProviderParams.privacyParams.epsilon,
                defaultDelta =
                  metricSpecConfig.reachParams.singleDataProviderParams.privacyParams.delta,
              )
            vidSamplingInterval =
              metricSpecConfig.reachParams.singleDataProviderParams.vidSamplingInterval
                .toVidSamplingInterval(secureRandom)
          }
      }
    }

    /** Specifies default values using [MetricSpecConfig] */
    private fun defaultReachAndFrequencyParams(
      metricSpecConfig: MetricSpecConfig,
      secureRandom: Random,
      allowSamplingIntervalWrapping: Boolean,
    ): MetricSpec.ReachAndFrequencyParams {
      return MetricSpecKt.reachAndFrequencyParams {
        maximumFrequency = metricSpecConfig.reachAndFrequencyParams.maximumFrequency

        multipleDataProviderParams =
          MetricSpecKt.reachAndFrequencySamplingAndPrivacyParams {
            reachPrivacyParams =
              defaultDifferentialPrivacyParams(
                defaultEpsilon =
                  metricSpecConfig.reachAndFrequencyParams.multipleDataProviderParams
                    .reachPrivacyParams
                    .epsilon,
                defaultDelta =
                  metricSpecConfig.reachAndFrequencyParams.multipleDataProviderParams
                    .reachPrivacyParams
                    .delta,
              )
            frequencyPrivacyParams =
              defaultDifferentialPrivacyParams(
                defaultEpsilon =
                  metricSpecConfig.reachAndFrequencyParams.multipleDataProviderParams
                    .frequencyPrivacyParams
                    .epsilon,
                defaultDelta =
                  metricSpecConfig.reachAndFrequencyParams.multipleDataProviderParams
                    .frequencyPrivacyParams
                    .delta,
              )
            vidSamplingInterval =
              metricSpecConfig.reachAndFrequencyParams.multipleDataProviderParams
                .vidSamplingInterval
                .toVidSamplingInterval(secureRandom, allowSamplingIntervalWrapping)
          }

        singleDataProviderParams =
          MetricSpecKt.reachAndFrequencySamplingAndPrivacyParams {
            reachPrivacyParams =
              defaultDifferentialPrivacyParams(
                defaultEpsilon =
                  metricSpecConfig.reachAndFrequencyParams.singleDataProviderParams
                    .reachPrivacyParams
                    .epsilon,
                defaultDelta =
                  metricSpecConfig.reachAndFrequencyParams.singleDataProviderParams
                    .reachPrivacyParams
                    .delta,
              )
            frequencyPrivacyParams =
              defaultDifferentialPrivacyParams(
                defaultEpsilon =
                  metricSpecConfig.reachAndFrequencyParams.singleDataProviderParams
                    .frequencyPrivacyParams
                    .epsilon,
                defaultDelta =
                  metricSpecConfig.reachAndFrequencyParams.singleDataProviderParams
                    .frequencyPrivacyParams
                    .delta,
              )
            vidSamplingInterval =
              metricSpecConfig.reachAndFrequencyParams.singleDataProviderParams.vidSamplingInterval
                .toVidSamplingInterval(secureRandom)
          }
      }
    }

    /** Specifies default values using [MetricSpecConfig] */
    private fun defaultImpressionCountParams(
      metricSpecConfig: MetricSpecConfig,
      secureRandom: Random,
    ): MetricSpec.ImpressionCountParams {
      return MetricSpecKt.impressionCountParams {
        maximumFrequencyPerUser = metricSpecConfig.impressionCountParams.maximumFrequencyPerUser

        params =
          MetricSpecKt.samplingAndPrivacyParams {
            privacyParams =
              defaultDifferentialPrivacyParams(
                defaultEpsilon =
                  metricSpecConfig.impressionCountParams.params.privacyParams.epsilon,
                defaultDelta = metricSpecConfig.impressionCountParams.params.privacyParams.delta,
              )
            vidSamplingInterval =
              metricSpecConfig.impressionCountParams.params.vidSamplingInterval
                .toVidSamplingInterval(secureRandom)
          }
      }
    }

    /** Specifies the values in the optional fields of [MetricSpec.DifferentialPrivacyParams] */
    private fun defaultDifferentialPrivacyParams(
      defaultEpsilon: Double,
      defaultDelta: Double,
    ): MetricSpec.DifferentialPrivacyParams {
      return MetricSpecKt.differentialPrivacyParams {
        epsilon = defaultEpsilon
        delta = defaultDelta
      }
    }

    /** Converts an [MetricSpecConfig.VidSamplingInterval] to a [MetricSpec.VidSamplingInterval]. */
    private fun MetricSpecConfig.VidSamplingInterval.toVidSamplingInterval(
      secureRandom: Random,
      allowSamplingIntervalWrapping: Boolean = false,
    ): MetricSpec.VidSamplingInterval {
      val source = this
      if (source.hasFixedStart()) {
        return MetricSpecKt.vidSamplingInterval {
          start = source.fixedStart.start
          width = source.fixedStart.width
        }
      } else {
        // The SCALING_FACTOR is to help turn the float into an int without losing too much data.
        val maxStart =
          if (allowSamplingIntervalWrapping) {
            SCALING_FACTOR
          } else {
            SCALING_FACTOR - (source.randomStart.width * SCALING_FACTOR).toInt()
          }
        val randomStart = secureRandom.nextInt(maxStart) % maxStart
        return MetricSpecKt.vidSamplingInterval {
          start = randomStart.toFloat() / SCALING_FACTOR
          width = source.randomStart.width
        }
      }
    }
  }
}
