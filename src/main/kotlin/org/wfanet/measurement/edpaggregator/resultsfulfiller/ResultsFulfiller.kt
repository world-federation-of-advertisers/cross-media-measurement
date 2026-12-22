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

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import com.google.crypto.tink.KmsClient
import com.google.protobuf.DescriptorProtos.FileDescriptorProto
import com.google.protobuf.DescriptorProtos.FileOptions
import com.google.protobuf.Descriptors
import com.google.protobuf.Message
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.DoubleHistogram
import io.opentelemetry.api.trace.Span
import java.security.GeneralSecurityException
import java.time.Duration
import java.time.Instant
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.withContext
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLineEventTemplateVersions
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.Requisition
import org.wfanet.measurement.api.v2alpha.RequisitionKt
import org.wfanet.measurement.api.v2alpha.RequisitionSpec
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineStub
import org.wfanet.measurement.api.v2alpha.getModelLineRequest
import org.wfanet.measurement.api.v2alpha.getRequisitionRequest
import org.wfanet.measurement.api.v2alpha.refuseRequisitionRequest
import org.wfanet.measurement.common.ExceptionDiagnostics
import org.wfanet.measurement.common.ExponentialBackoff
import org.wfanet.measurement.common.api.grpc.ResourceList
import org.wfanet.measurement.common.api.grpc.flattenConcat
import org.wfanet.measurement.common.api.grpc.listResources
import org.wfanet.measurement.common.crypto.PrivateKeyHandle
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.telemetry.ReportTraceLogging
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.dataprovider.InvalidRequisitionException
import org.wfanet.measurement.dataprovider.RequisitionRefusalException
import org.wfanet.measurement.edpaggregator.EventGroupReferenceIdEntityKeyMapping
import org.wfanet.measurement.edpaggregator.RequisitionSpecs
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.telemetry.Tracing
import org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitions
import org.wfanet.measurement.edpaggregator.v1alpha.ListRequisitionMetadataRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListRequisitionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadataServiceGrpcKt.RequisitionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.fulfillRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markWithdrawnRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.refuseRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.startProcessingRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.validation.EdpValidationPostProcessor

/**
 * Fulfills event-level measurement requisitions using protocol-specific fulfillers.
 *
 * This orchestrates the lifecycle for a batch of requisitions: it processes grouped requisitions,
 * calculates frequency vectors via the event processing pipeline, and dispatches fulfillment using
 * a FulfillerSelector to choose the appropriate protocol implementation.
 *
 * Concurrency: supports concurrent fulfillment per batch via Kotlin coroutines. Long-running or
 * blocking operations (storage access, crypto, and RPC) execute on the IO dispatcher as
 * appropriate.
 *
 * @param dataProvider [DataProvider] resource name.
 * @param requisitionMetadataStub used to sync [Requisition]s with the RequisitionMetadataStorage
 * @param requisitionsThrottler paces outbound `GetRequisition` calls to Kingdom. Shared with the
 *   fulfillers this class dispatches to via [fulfillerSelector], so the throttle budget covers all
 *   `GetRequisition` traffic this process makes, not just [shouldBeProcessed]'s.
 * @param kingdomThrottler paces outbound `RefuseRequisition` and `GetModelLine` calls to Kingdom,
 *   which share Kingdom's default per-principal rate-limit bucket with other Kingdom RPC methods
 *   without a dedicated per-method limit (`GetRequisition` and `ListRequisitions` each have their
 *   own).
 * @param privateEncryptionKey Private key used to decrypt `RequisitionSpec`s.
 * @param groupedRequisitions The grouped requisitions to fulfill.
 * @param modelLineInfoMap Map of model line to [ModelLineInfo] providing descriptors and indexes.
 * @param pipelineConfiguration Configuration for the event processing pipeline.
 * @param impressionDataSourceProvider Service to resolve impression metadata and sources.
 * @param kmsClient KMS client for accessing encrypted resources in storage.
 * @param impressionsStorageConfig Storage configuration for impression/event ingestion.
 * @param fulfillerSelector Selector for choosing the appropriate fulfiller based on protocol.
 * @param wholeBlobEntityTypes entity types whose blob metadata IDs are exhaustive at that level.
 * @param modelLinesStub Kingdom client for the model line whose events are read. By default it uses
 *   the requisition client's channel and credentials.
 * @param responsePageSize
 * @param listMaxAttempts maximum total attempts for each `ListRequisitionMetadata` page before
 *   giving up. Transient gRPC failures (`UNAVAILABLE` / `DEADLINE_EXCEEDED`, e.g. a server-side
 *   rate limit or an overloaded metadata service) are retried so they do not fail the whole report.
 * @param listRetryBackoff exponential backoff applied between transient list retries.
 * @param metrics Metrics recorder for telemetry.
 * @param impressionValidator compares each impression requisition's count with the `DataProvider`'s
 *   own count before the requisition is fulfilled. A `FAILED` result refuses the requisition; a
 *   validation that cannot complete is logged and does not prevent fulfillment. Null disables
 *   validation.
 */
class ResultsFulfiller(
  private val dataProvider: String,
  private val requisitionMetadataStub: RequisitionMetadataServiceCoroutineStub,
  private val requisitionsStub: RequisitionsCoroutineStub,
  private val requisitionsThrottler: Throttler,
  private val kingdomThrottler: Throttler,
  private val privateEncryptionKey: PrivateKeyHandle,
  private val groupedRequisitions: GroupedRequisitions,
  private val modelLineInfoMap: Map<String, ModelLineInfo>,
  private val pipelineConfiguration: PipelineConfiguration,
  private val impressionDataSourceProvider: ImpressionDataSourceProvider,
  private val kmsClient: KmsClient?,
  private val impressionsStorageConfig: StorageConfig,
  private val fulfillerSelector: FulfillerSelector,
  private val wholeBlobEntityTypes: Set<String>,
  private val modelLinesStub: ModelLinesCoroutineStub =
    ModelLinesCoroutineStub(requisitionsStub.channel, requisitionsStub.callOptions),
  private val eventGroupReferenceIdEntityKeyMapping: EventGroupReferenceIdEntityKeyMapping? = null,
  private val responsePageSize: Int? = null,
  private val listMaxAttempts: Int = DEFAULT_LIST_MAX_ATTEMPTS,
  private val listRetryBackoff: ExponentialBackoff = ExponentialBackoff(),
  private val metrics: ResultsFulfillerMetrics,
  private val impressionValidator: RequisitionImpressionValidator? = null,
) {

  private val providerMetricAttributes =
    Attributes.of(ResultsFulfillerMetrics.dataProviderKey, dataProvider)
  private val requisitionSuccessAttributesByProvider =
    ResultsFulfillerMetrics.statusSuccess.toBuilder().putAll(providerMetricAttributes).build()
  private val requisitionFailureAttributesByProvider =
    ResultsFulfillerMetrics.statusFailure.toBuilder().putAll(providerMetricAttributes).build()

  private val selectedKingdomModelLine =
    groupedRequisitions.selectedKingdomModelLine.takeIf {
      groupedRequisitions.hasSelectedKingdomModelLine()
    }

  private val selectedModelLine =
    groupedRequisitions.selectedModelLine.takeIf(String::isNotEmpty)?.takeUnless { selected ->
      // Legacy routing can persist the configured storage alias in selected_model_line.
      // Only a recognized storage alias for a non-cutover group uses the visible Kingdom line.
      !groupedRequisitions.requireModelLineFinalization &&
        modelLineInfoMap[groupedRequisitions.modelLine]?.localAlias == selected
    }

  init {
    val visibleModelLine = groupedRequisitions.modelLine
    require(
      selectedKingdomModelLine == null ||
        selectedKingdomModelLine == visibleModelLine ||
        selectedKingdomModelLine == selectedModelLine
    ) {
      "Invalid selected_kingdom_model_line $selectedKingdomModelLine for storage line " +
        "$selectedModelLine and external model line $visibleModelLine"
    }
    // Newly grouped legacy routes carry their original Kingdom name even after the map is removed.
    val hasSavedLegacyAlias =
      !groupedRequisitions.requireModelLineFinalization &&
        selectedKingdomModelLine == visibleModelLine
    require(
      selectedModelLine == null || selectedModelLine in modelLineInfoMap || hasSavedLegacyAlias
    ) {
      "Selected model line $selectedModelLine has no fulfillment configuration"
    }
    if (groupedRequisitions.requireModelLineFinalization) {
      checkNotNull(selectedModelLine) { "Missing selected model line for cutover fulfillment" }
      val visibleModelInfo = modelLineInfoMap.getValue(groupedRequisitions.modelLine)
      val selectedModelInfo = modelLineInfoMap.getValue(selectedModelLine)
      require(selectedModelInfo.populationSpec == visibleModelInfo.populationSpec) {
        "Selected model line $selectedModelLine has an incompatible PopulationSpec"
      }
      require(
        selectedModelInfo.eventDescriptor.fullName == visibleModelInfo.eventDescriptor.fullName &&
          eventSchema(selectedModelInfo.eventDescriptor) ==
            eventSchema(visibleModelInfo.eventDescriptor)
      ) {
        "Selected model line $selectedModelLine has an incompatible EventTemplate descriptor"
      }
    }
  }

  private fun eventSchema(descriptor: Descriptors.Descriptor): Map<String, Message> = buildMap {
    fun addFileContext(typeName: String, file: Descriptors.FileDescriptor) {
      val proto = file.toProto()
      put(
        "$typeName#file-context",
        FileDescriptorProto.newBuilder()
          .setSyntax(proto.syntax.ifEmpty { "proto2" })
          .setEdition(proto.edition)
          .setOptions(FileOptions.newBuilder().setFeatures(proto.options.features))
          .build(),
      )
    }
    fun addMessage(message: Descriptors.Descriptor) {
      if (put(message.fullName, message.toProto()) != null) return
      addFileContext(message.fullName, message.file)
      for (field in message.fields + message.extensions) {
        if (field.javaType == Descriptors.FieldDescriptor.JavaType.MESSAGE) {
          addMessage(field.messageType)
        } else if (field.javaType == Descriptors.FieldDescriptor.JavaType.ENUM) {
          put(field.enumType.fullName, field.enumType.toProto())
          addFileContext(field.enumType.fullName, field.enumType.file)
        }
      }
    }
    addMessage(descriptor)
  }

  private val orchestrator: EventProcessingOrchestrator<Message> by lazy {
    EventProcessingOrchestrator<Message>(
      privateEncryptionKey = privateEncryptionKey,
      trackTrusTeeV2Clipping = fulfillerSelector.tracksTrusTeeV2Clipping,
    )
  }

  /**
   * Processes and fulfills all requisitions in the grouped requisitions.
   *
   * Steps:
   * - Builds frequency vectors via the event-processing pipeline.
   * - Selects a protocol-specific fulfiller for each requisition and submits results.
   *
   * @param parallelism Maximum number of requisitions to fulfill concurrently.
   * @throws IllegalArgumentException If a requisition specifies an unsupported protocol.
   * @throws Exception If decryption or RPC fulfillment fails.
   */
  suspend fun fulfillRequisitions(parallelism: Int = DEFAULT_FULFILLMENT_PARALLELISM) {
    try {
      Tracing.traceSuspending(
        spanName = SPAN_PROCESS_GROUP,
        attributes =
          Attributes.builder()
            .put(ReportTraceAttributes.GROUP_ID, groupedRequisitions.groupId)
            .also { builder ->
              if (groupedRequisitions.report.isNotEmpty()) {
                builder.put(ReportTraceAttributes.REPORT_NAME, groupedRequisitions.report)
              }
              if (groupedRequisitions.basicReport.isNotEmpty()) {
                builder.put(
                  ReportTraceAttributes.BASIC_REPORT_NAME,
                  groupedRequisitions.basicReport,
                )
              }
            }
            .build(),
      ) {
        fulfillRequisitionsInternal(parallelism)
      }
    } catch (e: CancellationException) {
      throw e
    } catch (e: RequisitionProcessingException) {
      logGroupFailure(e.failure)
      throw e.failure
    } catch (e: Exception) {
      recordSharedFailure(e)
      logGroupFailure(e)
      throw e
    }
  }

  private fun recordSharedFailure(error: Exception) {
    for (entry in groupedRequisitions.requisitionsList) {
      val requisition =
        runCatching { entry.requisition.unpack(Requisition::class.java) }.getOrNull() ?: continue
      Tracing.recordFailure(
        spanName = "edp_aggregator.results_fulfiller.shared_failure",
        attributes = requisitionTraceAttributes(requisition.name),
        error = error,
      )
    }
  }

  private fun logGroupFailure(error: Exception) {
    ReportTraceLogging.log(
      logger,
      Level.SEVERE,
      ExceptionDiagnostics.forLogging(error),
      "edp_aggregator.results_fulfiller.group_failed",
      ReportTraceAttributes.BASIC_REPORT_NAME_STRING to groupedRequisitions.basicReport,
      ReportTraceAttributes.REPORT_NAME_STRING to groupedRequisitions.report,
      ReportTraceAttributes.GROUP_ID_STRING to groupedRequisitions.groupId,
      ReportTraceAttributes.LIFECYCLE_STAGE_STRING to "results_fulfillment",
      ReportTraceAttributes.OUTCOME_STRING to "failed",
      ReportTraceAttributes.ERROR_TYPE_STRING to ReportTraceAttributes.errorType(error),
      ReportTraceAttributes.ERROR_CODE_STRING to ReportTraceAttributes.errorCode(error),
    )
  }

  private fun requisitionTraceAttributes(requisitionName: String): Attributes {
    return Attributes.builder()
      .put(ReportTraceAttributes.REQUISITION_NAME, requisitionName)
      .put(ReportTraceAttributes.GROUP_ID, groupedRequisitions.groupId)
      .put(ReportTraceAttributes.LIFECYCLE_STAGE, "results_fulfillment")
      .also { builder ->
        if (groupedRequisitions.report.isNotEmpty()) {
          builder.put(ReportTraceAttributes.REPORT_NAME, groupedRequisitions.report)
        }
        if (groupedRequisitions.basicReport.isNotEmpty()) {
          builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, groupedRequisitions.basicReport)
        }
      }
      .build()
  }

  @OptIn(ExperimentalCoroutinesApi::class)
  private suspend fun fulfillRequisitionsInternal(parallelism: Int) {
    val reportProcessingTimer = TimeSource.Monotonic.markNow()
    val requisitions =
      groupedRequisitions.requisitionsList.mapIndexed { index, entry ->
        entry.requisition.unpack(Requisition::class.java)
      }

    val resolvedEventGroups: ResolvedEventGroups =
      ResolvedEventGroups.fromEventGroupMapEntries(
        groupedRequisitions.eventGroupMapList,
        eventGroupReferenceIdEntityKeyMapping,
        wholeBlobEntityTypes,
      )

    // Filter requisitions that are not in the requisitions metadata storage or have been either
    // fulfilled or refused already
    val requisitionsMetadata: List<RequisitionMetadata> = listRequisitionMetadata()

    // RequisitionFetcher queues metadata before creating the WorkItem, so empty metadata indicates
    // orphaned work. Throwing retries the attempt up to the queue's max delivery count and then
    // dead-letters it instead of silently abandoning the requisitions. emptyMetadataRetries is the
    // observability hook for finding these orphans.
    if (requisitionsMetadata.isEmpty()) {
      metrics.emptyMetadataRetries.add(
        1,
        Attributes.of(ATTR_GROUP_ID_KEY, groupedRequisitions.groupId),
      )
      throw IllegalStateException(
        "No requisition metadata for groupId=${groupedRequisitions.groupId}; the metadata write " +
          "likely has not committed yet. Failing this attempt so the control plane can retry; if " +
          "this persists for a groupId the blob may be a true orphan from a fetcher crash between " +
          "blob and metadata writes."
      )
    }

    val requisitionMetadataByName: Map<String, RequisitionMetadata> =
      requisitionsMetadata.associateBy { it.cmmsRequisition }

    val filteredRequisitions =
      requisitions.filter { requisition ->
        try {
          Tracing.traceSuspending(
            spanName = "edp_aggregator.results_fulfiller.preflight_requisition",
            attributes =
              requisitionTraceAttributes(requisition.name)
                .toBuilder()
                .put(ReportTraceAttributes.OUTCOME, "started")
                .build(),
          ) {
            val shouldBeProcessed = requisition.shouldBeProcessed(requisitionMetadataByName)
            if (shouldBeProcessed) {
              Span.current().setAttribute(ReportTraceAttributes.OUTCOME, "prepared")
            }
            shouldBeProcessed
          }
        } catch (e: CancellationException) {
          throw e
        } catch (e: Exception) {
          throw RequisitionProcessingException(e)
        }
      }
    if (filteredRequisitions.isEmpty()) {
      return
    }

    val metadataReportId: String =
      requireNotNull(requisitionsMetadata.first().report) {
        "Report ID is missing from requisition metadata for group id: ${groupedRequisitions.groupId}"
      }
    val reportId = groupedRequisitions.report.ifBlank { metadataReportId }
    val basicReportName = groupedRequisitions.basicReport
    val earliestCreateTime: Instant =
      requireNotNull(requisitionsMetadata.mapNotNull { it.createTime?.toInstant() }.minOrNull()) {
        "Create time is missing from requisition metadata for group id: ${groupedRequisitions.groupId}"
      }
    val modelLineKey = groupedRequisitions.modelLine
    val modelInfo = modelLineInfoMap.getValue(modelLineKey)
    val modelLine = selectedModelLine ?: modelInfo.localAlias ?: modelLineKey
    val eventDescriptor = modelInfo.eventDescriptor
    // Older blobs used the selected source itself unless it was a configured legacy alias.
    val versionModelLine = selectedKingdomModelLine ?: selectedModelLine ?: modelLineKey
    val eventTemplateVersion = resolveEventTemplateVersion(versionModelLine)
    if (groupedRequisitions.requireModelLineFinalization && versionModelLine != modelLineKey) {
      val visibleVersion = resolveEventTemplateVersion(modelLineKey)
      require(eventTemplateVersion == visibleVersion) {
        "Selected model line $versionModelLine resolves to event template version " +
          "$eventTemplateVersion, but $modelLineKey resolves to version $visibleVersion"
      }
    }

    val populationSpec = modelInfo.populationSpec
    val vidIndexMap = modelInfo.vidIndexMap

    val eventSource =
      StorageEventSource(
        impressionDataSourceProvider = impressionDataSourceProvider,
        resolvedEventGroups = resolvedEventGroups,
        modelLine = modelLine,
        kmsClient = kmsClient,
        impressionsStorageConfig = impressionsStorageConfig,
        descriptor = eventDescriptor,
        batchSize = pipelineConfiguration.batchSize,
        reportInterval =
          groupedRequisitions.reportInterval.takeIf { groupedRequisitions.hasReportInterval() },
        requireModelLineFinalization = groupedRequisitions.requireModelLineFinalization,
        readConcurrency = pipelineConfiguration.readConcurrency,
      )

    // Get the KEK URI from BlobDetails.encryptedDek for TrusTee protocol encryption
    val kekUri = eventSource.getKekUri()

    Tracing.traceSuspending(
      spanName = SPAN_REPORT_FULFILLMENT,
      attributes =
        Attributes.builder()
          .put(ReportTraceAttributes.REPORT_NAME, reportId)
          .put(ReportTraceAttributes.GROUP_ID, groupedRequisitions.groupId)
          .put(ReportTraceAttributes.LIFECYCLE_STAGE, "results_fulfillment")
          .also { builder ->
            if (basicReportName.isNotEmpty()) {
              builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, basicReportName)
            }
          }
          .build(),
    ) {
      val span = Span.current()
      val frequencyVectorResults =
        metrics.frequencyVectorDuration.measureSuspending {
          orchestrator.run(
            eventSource = eventSource,
            vidIndexMap = vidIndexMap,
            populationSpec = populationSpec,
            requisitions = filteredRequisitions,
            resolvedEventGroups = resolvedEventGroups,
            config = pipelineConfiguration,
            eventDescriptor = eventDescriptor,
            eventTemplateVersion = eventTemplateVersion,
          )
        }
      span.addEvent(
        EVENT_FREQUENCY_VECTOR_FINISHED,
        Attributes.builder()
          .put(ATTR_REQUISITION_COUNT_KEY, filteredRequisitions.size.toLong())
          .put(ATTR_MODEL_LINE_KEY, modelLine)
          .put(ATTR_GROUP_ID_KEY, groupedRequisitions.groupId)
          .put(ATTR_REPORT_ID_KEY, reportId)
          .build(),
      )

      val outcomes =
        filteredRequisitions
          .asFlow()
          .flatMapMerge(concurrency = parallelism) { req: Requisition ->
            flow {
              val outcome =
                try {
                  Tracing.traceSuspending(
                    spanName = SPAN_REQUISITION_PROCESSING,
                    attributes =
                      Attributes.builder()
                        .put(ReportTraceAttributes.REQUISITION_NAME, req.name)
                        .put(ReportTraceAttributes.GROUP_ID, groupedRequisitions.groupId)
                        .put(ReportTraceAttributes.LIFECYCLE_STAGE, "results_fulfillment")
                        .put(ReportTraceAttributes.OUTCOME, "started")
                        .also { builder ->
                          if (reportId.isNotEmpty()) {
                            builder.put(ReportTraceAttributes.REPORT_NAME, reportId)
                          }
                          if (basicReportName.isNotEmpty()) {
                            builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, basicReportName)
                          }
                        }
                        .build(),
                  ) {
                    val outcome =
                      fulfillSingleRequisition(
                        requisition = req,
                        frequencyVectorResult = frequencyVectorResults.getValue(req.name),
                        populationSpec = populationSpec,
                        requisitionsMetadata = requisitionMetadataByName,
                        kekUri = kekUri,
                        resolvedEventGroups = resolvedEventGroups,
                        eventDescriptor = eventDescriptor,
                      )
                    val span = Span.current()
                    span.setAttribute(
                      ReportTraceAttributes.OUTCOME,
                      if (outcome) "succeeded" else "refused",
                    )
                    if (!outcome) {
                      span.setAttribute(
                        ReportTraceAttributes.REFUSAL_ORIGIN,
                        ReportTraceAttributes.RESULTS_FULFILLER_REFUSAL_ORIGIN,
                      )
                    }
                    outcome
                  }
                } catch (e: CancellationException) {
                  throw e
                } catch (e: Exception) {
                  // The per-Requisition span already contains the complete failure evidence. Mark
                  // the exception so the group wrapper does not incorrectly fan this failure out
                  // to sibling Requisitions as though shared preparation had failed.
                  throw RequisitionProcessingException(e)
                }
              emit(outcome)
            }
          }
          .toList()

      if (outcomes.all { it }) {
        recordReportCompletion(
          span = span,
          requisitionCount = filteredRequisitions.size,
          modelLine = modelLine,
          processingTimer = reportProcessingTimer,
          earliestCreateTime = earliestCreateTime,
          groupId = groupedRequisitions.groupId,
          reportId = reportId,
        )
      } else {
        span
          .setStatus(
            io.opentelemetry.api.trace.StatusCode.ERROR,
            "One or more requisitions refused",
          )
          .setAttribute(ReportTraceAttributes.OUTCOME, "refused")
      }
    }
  }

  private suspend fun resolveEventTemplateVersion(modelLine: String): Int {
    val kingdomModelLine: ModelLine =
      kingdomThrottler.onReady {
        modelLinesStub.getModelLine(getModelLineRequest { name = modelLine })
      }
    return ModelLineEventTemplateVersions.resolve(kingdomModelLine)
  }

  private suspend fun Requisition.shouldBeProcessed(
    metadataByName: Map<String, RequisitionMetadata>
  ): Boolean {
    val metadata = metadataByName[name]
    requireNotNull(metadata) { "Requisition metadata not found for requisition: $name" }
    val requisition =
      requisitionsThrottler.onReady {
        requisitionsStub.getRequisition(getRequisitionRequest { name = metadata.cmmsRequisition })
      }
    return when (requisition.state) {
      Requisition.State.FULFILLED -> {
        if (metadata.state !== RequisitionMetadata.State.FULFILLED) {
          signalRequisitionFulfilled(metadata)
        }
        recordTerminalRequisition(metadata.cmmsRequisition, requisition.state, "already_completed")
        false
      }
      Requisition.State.UNFULFILLED -> {
        true
      }
      Requisition.State.WITHDRAWN -> {
        if (metadata.state !== RequisitionMetadata.State.WITHDRAWN) {
          signalRequisitionWithdrawn(metadata)
        }
        recordTerminalRequisition(metadata.cmmsRequisition, requisition.state, "already_completed")
        false
      }
      Requisition.State.REFUSED -> {
        if (metadata.state !== RequisitionMetadata.State.REFUSED) {
          val refusalMessage = "Requisition in invalid cmms state: ${requisition.state}"
          signalRequisitionRefused(metadata, refusalMessage)
        }
        recordTerminalRequisition(metadata.cmmsRequisition, requisition.state, "already_completed")
        false
      }
      else -> {
        throw IllegalStateException(
          "Requisition is in unsupported cmms state: ${requisition.state}"
        )
      }
    }
  }

  private suspend fun recordTerminalRequisition(
    requisitionName: String,
    requisitionState: Requisition.State,
    outcome: String,
  ) {
    Span.current()
      .setAttribute(ReportTraceAttributes.REQUISITION_NAME, requisitionName)
      .setAttribute(ReportTraceAttributes.REQUISITION_STATE, requisitionState.name)
      .setAttribute(ReportTraceAttributes.OUTCOME, outcome)
  }

  /**
   * Decrypts inputs, selects a protocol implementation, and fulfills a single requisition.
   *
   * @param requisition The `Requisition` to fulfill.
   * @param frequencyVectorResult Pre-computed per-VID frequency vector or filter validation
   *   failure.
   * @param populationSpec Population specification associated with the model line.
   * @param resolvedEventGroups entity keys of the event groups the requisitions read.
   * @throws Exception If the requisition spec cannot be decrypted or fulfillment fails.
   */
  private suspend fun fulfillSingleRequisition(
    requisition: Requisition,
    frequencyVectorResult: Result<StripedByteFrequencyVector>,
    populationSpec: PopulationSpec,
    requisitionsMetadata: Map<String, RequisitionMetadata>,
    kekUri: String?,
    resolvedEventGroups: ResolvedEventGroups,
    eventDescriptor: Descriptors.Descriptor,
  ): Boolean {

    val requisitionProcessingTimer = TimeSource.Monotonic.markNow()
    // Update the Requisition status on the ImpressionMetadataStorage
    val requisitionMetadata =
      requisitionsMetadata[requisition.name]
        ?: throw IllegalArgumentException(
          "Requisition metadata not found for requisition: ${requisition.name}"
        )

    val measurementSpec: MeasurementSpec = RequisitionSpecs.readMeasurementSpec(requisition)
    // TODO: Issue #2914
    val requisitionSpec: RequisitionSpec =
      try {
        withContext(Dispatchers.IO) {
          RequisitionSpecs.readRequisitionSpec(requisition, privateEncryptionKey)
        }
      } catch (e: GeneralSecurityException) {
        throw Exception("RequisitionSpec could not be read", e)
      }
    val reportId =
      requireNotNull(requisitionMetadata.report) {
        "Report ID is missing from requisition metadata: ${requisitionMetadata.name}"
      }

    return Tracing.traceSuspending(
      spanName = SPAN_REQUISITION_FULFILLMENT,
      attributes =
        Attributes.builder()
          .put(ReportTraceAttributes.REPORT_NAME, reportId)
          .put(ReportTraceAttributes.REQUISITION_NAME, requisition.name)
          .put(ReportTraceAttributes.GROUP_ID, groupedRequisitions.groupId)
          .put(ReportTraceAttributes.LIFECYCLE_STAGE, "results_fulfillment")
          .also { builder ->
            val basicReportName = measurementSpec.reportingMetadata.basicReport
            if (basicReportName.isNotEmpty()) {
              builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, basicReportName)
            }
          }
          .build(),
    ) {
      val span = Span.current()
      var processingMetadata: RequisitionMetadata? = null
      try {
        val frequencyVector =
          frequencyVectorResult.getOrElse {
            throw InvalidRequisitionException("Invalid event filter", it)
          }
        processingMetadata =
          metrics.networkTasksDuration.measureSuspending {
            signalRequisitionStartProcessing(requisitionMetadata)
          }
        span.addEvent(
          EVENT_REQUISITION_START_PROCESSING_SIGNALED,
          Attributes.builder()
            .put(ATTR_REQUISITION_METADATA_NAME_KEY, processingMetadata.name)
            .put(ATTR_REQUISITION_NAME_KEY, requisition.name)
            .put(ATTR_GROUP_ID_KEY, groupedRequisitions.groupId)
            .put(ATTR_REPORT_ID_KEY, reportId)
            .build(),
        )

        // Before fulfillment, so a count that deviates from the DataProvider's is never published.
        validateImpressions(
          requisition = requisition,
          measurementSpec = measurementSpec,
          requisitionSpec = requisitionSpec,
          resolvedEventGroups = resolvedEventGroups,
          eventDescriptor = eventDescriptor,
          frequencyVector = frequencyVector,
        )

        val fulfiller =
          fulfillerSelector.selectFulfiller(
            requisition,
            measurementSpec,
            requisitionSpec,
            frequencyVector,
            populationSpec,
            kekUri,
          )
        val fulfillerType =
          fulfiller::class.simpleName
            ?: fulfiller::class.java.simpleName
            ?: fulfiller::class.java.name

        metrics.sendDuration.measureSuspending {
          withContext(Dispatchers.IO) { fulfiller.fulfillRequisition() }
        }
        span.addEvent(
          EVENT_REQUISITION_FULFILLMENT_SENT,
          Attributes.builder()
            .put(ATTR_FULFILLER_TYPE_KEY, fulfillerType)
            .put(ATTR_REQUISITION_NAME_KEY, requisition.name)
            .put(ATTR_GROUP_ID_KEY, groupedRequisitions.groupId)
            .put(ATTR_REPORT_ID_KEY, reportId)
            .build(),
        )

        val fulfilledMetadata =
          metrics.networkTasksDuration.measureSuspending {
            signalRequisitionFulfilled(processingMetadata)
          }
        span.addEvent(
          EVENT_REQUISITION_METADATA_FULFILLED,
          Attributes.builder()
            .put(ATTR_REQUISITION_METADATA_NAME_KEY, fulfilledMetadata.name)
            .put(ATTR_REQUISITION_NAME_KEY, requisition.name)
            .put(ATTR_GROUP_ID_KEY, groupedRequisitions.groupId)
            .put(ATTR_REPORT_ID_KEY, reportId)
            .build(),
        )

        recordRequisitionCompletion(
          span = span,
          requisitionProcessingTimer = requisitionProcessingTimer,
          requisitionMetadata = requisitionMetadata,
        )
        true
      } catch (e: RequisitionRefusalException) {
        val filterRefusal = frequencyVectorResult.isFailure
        if (filterRefusal) {
          // A retry can reconcile metadata if Kingdom has already refused this requisition.
          refuseRequisitionInCmms(requisition, e, propagateFailure = true)
        }
        recordRequisitionFailure(
          span = span,
          throwable = e,
          requisitionMetadata = requisitionMetadata,
          requisitionName = requisition.name,
          outcome = "refused",
        )
        logger.log(Level.WARNING, ExceptionDiagnostics.forLogging(e)) {
          "Refused requisition ${requisition.name} for report=$reportId " +
            "groupId=${groupedRequisitions.groupId}; ${publicRefusalDescription(e)}"
        }
        val metadataForRefusal = processingMetadata ?: requisitionMetadata
        signalRequisitionRefused(metadataForRefusal, publicRefusalDescription(e))
        if (!filterRefusal) {
          refuseRequisitionInCmms(requisition, e)
        }
        false
      } catch (e: CancellationException) {
        throw e
      } catch (t: Throwable) {
        recordRequisitionFailure(
          span = span,
          throwable = t,
          requisitionMetadata = requisitionMetadata,
          requisitionName = requisition.name,
          outcome = "failed",
        )
        throw t
      }
    }
  }

  /**
   * Validates the impression count of [requisition] with [impressionValidator], if set, before it
   * is fulfilled.
   *
   * A validation that cannot complete, such as a timeout or an error calling the `DataProvider`, is
   * recorded by the validator, logged here, and does not prevent fulfillment.
   *
   * @throws RequisitionRefusalException if the count deviates from the `DataProvider`'s count by
   *   more than the failure band
   */
  private suspend fun validateImpressions(
    requisition: Requisition,
    measurementSpec: MeasurementSpec,
    requisitionSpec: RequisitionSpec,
    resolvedEventGroups: ResolvedEventGroups,
    eventDescriptor: Descriptors.Descriptor,
    frequencyVector: StripedByteFrequencyVector,
  ) {
    val validator = impressionValidator ?: return
    val result: EdpValidationPostProcessor.ReportValidationResult? =
      try {
        withContext(Dispatchers.IO) {
          validator.validate(
            requisitionName = requisition.name,
            dataProvider = dataProvider,
            measurementSpec = measurementSpec,
            requisitionSpec = requisitionSpec,
            resolvedEventGroups = resolvedEventGroups,
            eventDescriptor = eventDescriptor,
            totalUncappedImpressions = frequencyVector.getTotalUncappedImpressions(),
          )
        }
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        logger.log(Level.WARNING, e) {
          "Impression validation could not complete for requisition ${requisition.name}; " +
            "fulfilling it without validation"
        }
        return
      }
    if (result == EdpValidationPostProcessor.ReportValidationResult.FAILED) {
      throw RequisitionRefusalException.Default(
        Requisition.Refusal.Justification.UNFULFILLABLE,
        "Impression count deviates from the DataProvider's count by more than the failure band",
      )
    }
  }

  // List requisitions metadata for the group id being processed.
  private suspend fun listRequisitionMetadata(): List<RequisitionMetadata> {
    // Fetches a single page, retrying the transient gRPC statuses that are safe to replay here
    // (ListRequisitionMetadata is an idempotent read): UNAVAILABLE and DEADLINE_EXCEEDED, so a
    // server-side rate limit or an overloaded metadata service self-heals instead of failing the
    // whole report. Any other status fails the report.
    suspend fun listPage(pageToken: String): ResourceList<RequisitionMetadata, String> {
      var attempt = 0
      while (true) {
        attempt++
        val request = listRequisitionMetadataRequest {
          parent = dataProvider
          filter = ListRequisitionMetadataRequestKt.filter { groupId = groupedRequisitions.groupId }
          if (responsePageSize != null) {
            pageSize = responsePageSize
          }
          this.pageToken = pageToken
        }
        try {
          val response: ListRequisitionMetadataResponse =
            requisitionMetadataStub.listRequisitionMetadata(request)
          return ResourceList(response.requisitionMetadataList, response.nextPageToken)
        } catch (e: StatusException) {
          val retryable =
            e.status.code == Status.Code.UNAVAILABLE ||
              e.status.code == Status.Code.DEADLINE_EXCEEDED
          if (!retryable || attempt >= listMaxAttempts) {
            throw Exception(
              "Error listing requisition metadata for dataProvider=$dataProvider, " +
                "groupId=${groupedRequisitions.groupId}: ${e.status}",
              e,
            )
          }
          logger.warning {
            "Transient failure listing RequisitionMetadata for dataProvider=$dataProvider, " +
              "groupId=${groupedRequisitions.groupId} on attempt $attempt of $listMaxAttempts " +
              "(${e.status.code}); retrying"
          }
          delay(listRetryBackoff.durationForAttempt(attempt).toMillis())
        }
      }
    }

    val requisitionsMetadata: Flow<RequisitionMetadata> =
      requisitionMetadataStub
        .listResources { pageToken: String -> listPage(pageToken) }
        .flattenConcat()
    return requisitionsMetadata.toList()
  }

  private suspend fun signalRequisitionStartProcessing(
    requisitionMetadata: RequisitionMetadata
  ): RequisitionMetadata {
    val startProcessingRequisitionMetadataRequest = startProcessingRequisitionMetadataRequest {
      name = requisitionMetadata.name
      etag = requisitionMetadata.etag
    }
    return requisitionMetadataStub.startProcessingRequisitionMetadata(
      startProcessingRequisitionMetadataRequest
    )
  }

  private suspend fun signalRequisitionFulfilled(
    requisitionMetadata: RequisitionMetadata
  ): RequisitionMetadata {
    val fulfillRequisitionMetadataRequest = fulfillRequisitionMetadataRequest {
      name = requisitionMetadata.name
      etag = requisitionMetadata.etag
    }
    return requisitionMetadataStub.fulfillRequisitionMetadata(fulfillRequisitionMetadataRequest)
  }

  private suspend fun signalRequisitionRefused(
    requisitionMetadata: RequisitionMetadata,
    refusalMessage: String,
  ): RequisitionMetadata {
    val refuseRequisitionMetadataRequest = refuseRequisitionMetadataRequest {
      name = requisitionMetadata.name
      etag = requisitionMetadata.etag
      this.refusalMessage = refusalMessage
    }
    return requisitionMetadataStub.refuseRequisitionMetadata(refuseRequisitionMetadataRequest)
  }

  private suspend fun signalRequisitionWithdrawn(
    requisitionMetadata: RequisitionMetadata
  ): RequisitionMetadata {
    val markWithdrawnRequisitionMetadataRequest = markWithdrawnRequisitionMetadataRequest {
      name = requisitionMetadata.name
      etag = requisitionMetadata.etag
    }
    return requisitionMetadataStub.markWithdrawnRequisitionMetadata(
      markWithdrawnRequisitionMetadataRequest
    )
  }

  private suspend fun refuseRequisitionInCmms(
    requisition: Requisition,
    e: RequisitionRefusalException,
    propagateFailure: Boolean = false,
  ) {
    Tracing.traceSuspending(
      spanName = "edp_aggregator.results_fulfiller.refuse_requisition",
      attributes =
        Attributes.builder()
          .put(ReportTraceAttributes.REQUISITION_NAME, requisition.name)
          .put(ReportTraceAttributes.GROUP_ID, groupedRequisitions.groupId)
          .put(ReportTraceAttributes.LIFECYCLE_STAGE, "requisition_refusal")
          .put(
            ReportTraceAttributes.REFUSAL_ORIGIN,
            ReportTraceAttributes.RESULTS_FULFILLER_REFUSAL_ORIGIN,
          )
          .put(ReportTraceAttributes.OUTCOME, "started")
          .also { builder ->
            if (groupedRequisitions.report.isNotEmpty()) {
              builder.put(ReportTraceAttributes.REPORT_NAME, groupedRequisitions.report)
            }
            if (groupedRequisitions.basicReport.isNotEmpty()) {
              builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, groupedRequisitions.basicReport)
            }
          }
          .build(),
    ) {
      val span = Span.current()
      try {
        kingdomThrottler.onReady {
          requisitionsStub.refuseRequisition(
            refuseRequisitionRequest {
              name = requisition.name
              refusal =
                RequisitionKt.refusal {
                  justification = e.justification
                  message = publicRefusalDescription(e)
                }
            }
          )
        }
        span.setAttribute(ReportTraceAttributes.OUTCOME, "refused")
      } catch (cancellation: CancellationException) {
        throw cancellation
      } catch (refusalError: Exception) {
        span
          .setStatus(io.opentelemetry.api.trace.StatusCode.ERROR, "Refusal reporting failed")
          .setAttribute(ReportTraceAttributes.OUTCOME, "failed")
          .setAttribute(
            ReportTraceAttributes.ERROR_TYPE,
            ReportTraceAttributes.errorType(refusalError),
          )
          .recordException(ExceptionDiagnostics.forLogging(refusalError))
        val errorCode = ReportTraceAttributes.errorCode(refusalError)
        if (errorCode != null) {
          span.setAttribute(ReportTraceAttributes.ERROR_CODE, errorCode)
        }
        logger.log(
          Level.SEVERE,
          "Failed to refuse requisition ${requisition.name} in CMMS",
          ExceptionDiagnostics.forLogging(refusalError),
        )
        if (propagateFailure) {
          throw refusalError
        }
      }
    }
  }

  private suspend fun <T> DoubleHistogram.measureSuspending(block: suspend () -> T): T {
    val timer = TimeSource.Monotonic.markNow()
    return try {
      block()
    } finally {
      record(timer.elapsedNow().inWholeNanoseconds / NANOS_TO_SECONDS)
    }
  }

  private fun recordReportCompletion(
    span: Span,
    requisitionCount: Int,
    modelLine: String,
    processingTimer: TimeSource.Monotonic.ValueTimeMark,
    earliestCreateTime: Instant,
    groupId: String,
    reportId: String,
  ) {
    span
      .setAttribute(ReportTraceAttributes.LIFECYCLE_STAGE, "results_fulfillment")
      .setAttribute(ReportTraceAttributes.OUTCOME, "succeeded")
    span.addEvent(
      EVENT_REQUISITIONS_FULFILLMENT_FINISHED,
      Attributes.builder()
        .put(ATTR_REQUISITION_COUNT_KEY, requisitionCount.toLong())
        .put(ATTR_MODEL_LINE_KEY, modelLine)
        .put(ATTR_GROUP_ID_KEY, groupId)
        .put(ATTR_REPORT_ID_KEY, reportId)
        .build(),
    )

    val processingDurationSeconds =
      processingTimer.elapsedNow().inWholeNanoseconds / NANOS_TO_SECONDS
    metrics.reportProcessingDuration.record(processingDurationSeconds)
    val reportCompletionTime = Instant.now()
    val reportLatencySeconds =
      Duration.between(earliestCreateTime, reportCompletionTime).toNanos().toDouble() /
        NANOS_TO_SECONDS
    metrics.reportFulfillmentLatency.record(reportLatencySeconds)
    metrics.reportFulfillmentLatencyByProvider.record(
      reportLatencySeconds,
      providerMetricAttributes,
    )
    span.addEvent(
      EVENT_REPORT_PROCESSING_FINISHED,
      Attributes.builder()
        .put(ATTR_STATUS_KEY, STATUS_SUCCESS)
        .put(ATTR_REPORT_LATENCY_SECONDS_KEY, reportLatencySeconds)
        .put(ATTR_GROUP_ID_KEY, groupId)
        .put(ATTR_REPORT_ID_KEY, reportId)
        .build(),
    )
  }

  private fun recordRequisitionCompletion(
    span: Span,
    requisitionProcessingTimer: TimeSource.Monotonic.ValueTimeMark,
    requisitionMetadata: RequisitionMetadata,
  ) {
    span.setAttribute(ReportTraceAttributes.OUTCOME, "succeeded")
    val requisitionProcessingDurationSeconds =
      requisitionProcessingTimer.elapsedNow().inWholeNanoseconds / NANOS_TO_SECONDS
    metrics.requisitionProcessingDuration.record(requisitionProcessingDurationSeconds)
    val requisitionLatencySeconds =
      Duration.between(requisitionMetadata.cmmsCreateTime.toInstant(), Instant.now())
        .toNanos()
        .toDouble() / NANOS_TO_SECONDS
    metrics.requisitionFulfillmentLatency.record(requisitionLatencySeconds)
    metrics.requisitionFulfillmentLatencyByProvider.record(
      requisitionLatencySeconds,
      providerMetricAttributes,
    )
    metrics.requisitionsProcessed.add(1, ResultsFulfillerMetrics.statusSuccess)
    metrics.requisitionsProcessedByProvider.add(1, requisitionSuccessAttributesByProvider)
    span.addEvent(
      EVENT_REQUISITION_PROCESSING_FINISHED,
      Attributes.builder()
        .put(ATTR_STATUS_KEY, STATUS_SUCCESS)
        .put(ATTR_GROUP_ID_KEY, requisitionMetadata.groupId)
        .put(ATTR_REPORT_ID_KEY, requisitionMetadata.report!!)
        .put(ATTR_REQUISITION_NAME_KEY, requisitionMetadata.cmmsRequisition)
        .build(),
    )
  }

  private fun recordRequisitionFailure(
    span: Span,
    throwable: Throwable,
    requisitionMetadata: RequisitionMetadata?,
    requisitionName: String,
    outcome: String,
  ) {
    span
      .setStatus(io.opentelemetry.api.trace.StatusCode.ERROR, "Requisition processing failed")
      .setAttribute(ReportTraceAttributes.LIFECYCLE_STAGE, "results_fulfillment")
      .setAttribute(ReportTraceAttributes.OUTCOME, outcome)
      .setAttribute(ReportTraceAttributes.ERROR_TYPE, ReportTraceAttributes.errorType(throwable))
      .also {
        if (outcome == "refused") {
          it.setAttribute(
            ReportTraceAttributes.REFUSAL_ORIGIN,
            ReportTraceAttributes.RESULTS_FULFILLER_REFUSAL_ORIGIN,
          )
          if (throwable is RequisitionRefusalException) {
            it
              .setAttribute(ATTR_REFUSAL_JUSTIFICATION_KEY, throwable.justification.name)
              .setAttribute(ATTR_REFUSAL_CATEGORY_KEY, REFUSAL_CATEGORY)
              .setAttribute(ATTR_REFUSAL_CODE_KEY, refusalCode(throwable.justification))
              .recordException(ExceptionDiagnostics.forLogging(throwable))
          }
        }
      }
    val errorCode = ReportTraceAttributes.errorCode(throwable)
    if (errorCode != null) {
      span.setAttribute(ReportTraceAttributes.ERROR_CODE, errorCode)
    }
    span.addEvent(
      EVENT_REQUISITION_PROCESSING_FAILED,
      Attributes.builder()
        .put(ATTR_STATUS_KEY, STATUS_FAILURE)
        .put(
          ATTR_ERROR_TYPE_KEY,
          throwable::class.simpleName
            ?: throwable::class.java.simpleName
            ?: throwable::class.java.name,
        )
        .put(ATTR_GROUP_ID_KEY, requisitionMetadata?.groupId ?: groupedRequisitions.groupId)
        .put(ATTR_REPORT_ID_KEY, requisitionMetadata?.report ?: UNKNOWN_REPORT_ID)
        .apply {
          val metadataRequisition = requisitionMetadata?.cmmsRequisition
          if (!metadataRequisition.isNullOrEmpty()) {
            put(ATTR_REQUISITION_NAME_KEY, metadataRequisition)
          } else if (requisitionName.isNotEmpty()) {
            put(ATTR_REQUISITION_NAME_KEY, requisitionName)
          }
        }
        .build(),
    )
    metrics.requisitionsProcessed.add(1, ResultsFulfillerMetrics.statusFailure)
    metrics.requisitionsProcessedByProvider.add(1, requisitionFailureAttributesByProvider)
  }

  private fun publicRefusalDescription(error: RequisitionRefusalException): String =
    "Requisition refused; justification=${error.justification.name}; " +
      "category=$REFUSAL_CATEGORY; code=${refusalCode(error.justification)}"

  private fun refusalCode(justification: Requisition.Refusal.Justification): String =
    when (justification) {
      Requisition.Refusal.Justification.CONSENT_SIGNAL_INVALID -> "INVALID_CONSENT_SIGNAL"
      Requisition.Refusal.Justification.SPEC_INVALID -> "INVALID_REQUISITION_SPECIFICATION"
      Requisition.Refusal.Justification.INSUFFICIENT_PRIVACY_BUDGET -> "PRIVACY_BUDGET_EXHAUSTED"
      Requisition.Refusal.Justification.UNFULFILLABLE -> "FULFILLMENT_FAILED"
      Requisition.Refusal.Justification.DECLINED -> "POLICY_DECLINED"
      Requisition.Refusal.Justification.JUSTIFICATION_UNSPECIFIED,
      Requisition.Refusal.Justification.UNRECOGNIZED -> "UNKNOWN_REFUSAL"
    }

  private class RequisitionProcessingException(val failure: Exception) :
    Exception("Requisition processing failed", failure)

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
    private const val REFUSAL_CATEGORY = "REQUISITION_REFUSAL"
    private val ATTR_REFUSAL_JUSTIFICATION_KEY = AttributeKey.stringKey("xmm.refusal.justification")
    private val ATTR_REFUSAL_CATEGORY_KEY = AttributeKey.stringKey("xmm.refusal.category")
    private val ATTR_REFUSAL_CODE_KEY = AttributeKey.stringKey("xmm.refusal.code")
    private const val SPAN_REQUISITION_PROCESSING = "requisition_processing"

    /**
     * Default maximum total attempts (first attempt + retries) per ListRequisitionMetadata page.
     */
    private const val DEFAULT_LIST_MAX_ATTEMPTS = 4

    // Bound concurrent payloads and encryption buffers.
    private const val MAX_FULFILLMENT_PARALLELISM: Int = 15

    /** Utilize all cpu cores but keep one free for GC and system work, capped by memory limit. */
    private val DEFAULT_FULFILLMENT_PARALLELISM: Int =
      ((Runtime.getRuntime().availableProcessors()).coerceAtLeast(2) - 1).coerceAtMost(
        MAX_FULFILLMENT_PARALLELISM
      )

    /** Conversion factor from nanoseconds to seconds. */
    private const val NANOS_TO_SECONDS = 1_000_000_000.0

    /** Conversion factor from nanoseconds to milliseconds. */
    private const val NANOS_TO_MILLIS = 1_000_000

    /** Mask for converting signed byte to unsigned int. */
    private const val BYTE_TO_UNSIGNED_MASK = 0xFF

    private const val SPAN_PROCESS_GROUP = "results_fulfiller.process_group"
    private const val SPAN_REPORT_FULFILLMENT = "report_fulfillment"
    private const val SPAN_REQUISITION_FULFILLMENT = "requisition_fulfillment"

    private val ATTR_GROUP_ID_KEY = AttributeKey.stringKey("edpa.results_fulfiller.group_id")
    private val ATTR_REPORT_ID_KEY = AttributeKey.stringKey("edpa.results_fulfiller.report_id")
    private val ATTR_REQUISITION_NAME_KEY =
      AttributeKey.stringKey("edpa.results_fulfiller.cmms_requisition")
    private val ATTR_MODEL_LINE_KEY = AttributeKey.stringKey("edpa.results_fulfiller.model_line")
    private val ATTR_REQUISITION_COUNT_KEY =
      AttributeKey.longKey("edpa.results_fulfiller.requisition_count")
    private val ATTR_PROCESSING_DURATION_SECONDS_KEY =
      AttributeKey.doubleKey("edpa.results_fulfiller.processing_duration_seconds")
    private val ATTR_REPORT_LATENCY_SECONDS_KEY =
      AttributeKey.doubleKey("edpa.results_fulfiller.report_latency_seconds")
    private val ATTR_STATUS_KEY = AttributeKey.stringKey("edpa.results_fulfiller.status")
    private val ATTR_REQUISITION_METADATA_NAME_KEY =
      AttributeKey.stringKey("edpa.results_fulfiller.requisition_metadata_name")
    private val ATTR_FULFILLER_TYPE_KEY =
      AttributeKey.stringKey("edpa.results_fulfiller.fulfiller_type")
    private val ATTR_ERROR_TYPE_KEY = AttributeKey.stringKey("edpa.results_fulfiller.error_type")

    private const val EVENT_FREQUENCY_VECTOR_FINISHED = "frequency_vector_computation_finished"
    private const val EVENT_REQUISITIONS_FULFILLMENT_FINISHED = "requisitions_fulfillment_finished"
    private const val EVENT_REPORT_PROCESSING_FINISHED = "report_processing_finished"
    private const val EVENT_REQUISITION_START_PROCESSING_SIGNALED =
      "requisition_start_processing_signaled"
    private const val EVENT_REQUISITION_FULFILLMENT_SENT = "requisition_fulfillment_sent"
    private const val EVENT_REQUISITION_METADATA_FULFILLED = "requisition_metadata_fulfilled"
    private const val EVENT_REQUISITION_PROCESSING_FINISHED = "requisition_processing_finished"
    private const val EVENT_REQUISITION_PROCESSING_FAILED = "requisition_processing_failed"

    private const val STATUS_SUCCESS = "success"
    private const val STATUS_FAILURE = "failure"
    private const val UNKNOWN_REPORT_ID = "unknown"
  }
}
