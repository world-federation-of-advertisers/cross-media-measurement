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

package org.wfanet.measurement.edpaggregator.eventgroups

import com.google.protobuf.Struct
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Tracer
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.time.TimeMark
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.FlowCollector
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.api.v2alpha.ClientAccountsGrpcKt.ClientAccountsCoroutineStub
import org.wfanet.measurement.api.v2alpha.CreateEventGroupRequest
import org.wfanet.measurement.api.v2alpha.EventGroup as CmmsEventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKt as CmmsEventGroupKt
import org.wfanet.measurement.api.v2alpha.EventGroupMetadata as CmmsEventGroupMetadataMessage
import org.wfanet.measurement.api.v2alpha.EventGroupMetadataKt as CmmsEventGroupMetadataKt
import org.wfanet.measurement.api.v2alpha.EventGroupMetadataKt.AdMetadataKt as CmmsAdMetadataKt
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ListClientAccountsRequestKt
import org.wfanet.measurement.api.v2alpha.ListClientAccountsResponse
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt.filter as listEventGroupsFilter
import org.wfanet.measurement.api.v2alpha.ListUnlinkedClientAccountsResponse
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerClientAccountKey
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerKey
import org.wfanet.measurement.api.v2alpha.MediaType as CmmsMediaType
import org.wfanet.measurement.api.v2alpha.UnlinkedClientAccount
import org.wfanet.measurement.api.v2alpha.UnlinkedClientAccountsGrpcKt.UnlinkedClientAccountsCoroutineStub
import org.wfanet.measurement.api.v2alpha.UpdateEventGroupRequest
import org.wfanet.measurement.api.v2alpha.batchCreateEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.batchCreateUnlinkedClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.batchDeleteUnlinkedClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.batchUpdateEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.createEventGroupRequest
import org.wfanet.measurement.api.v2alpha.createUnlinkedClientAccountRequest
import org.wfanet.measurement.api.v2alpha.deleteEventGroupRequest
import org.wfanet.measurement.api.v2alpha.eventGroup as cmmsEventGroup
import org.wfanet.measurement.api.v2alpha.eventGroupMetadata as cmmsEventGroupMetadata
import org.wfanet.measurement.api.v2alpha.listClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.listEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.listUnlinkedClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.unlinkedClientAccount
import org.wfanet.measurement.api.v2alpha.updateEventGroupRequest
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.api.grpc.ResourceList
import org.wfanet.measurement.common.api.grpc.flattenConcat
import org.wfanet.measurement.common.api.grpc.listResources
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.edpaggregator.EventGroupReferenceIdEntityKeyMapping
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup.MediaType
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.MappedEventGroup
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.copy
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.mappedEventGroup
import org.wfanet.measurement.edpaggregator.telemetry.withSpan

class UnresolvedMeasurementConsumerException(message: String) : Exception(message)

/**
 * Key used to uniquely identify an event group.
 *
 * This combines:
 * - [eventGroupReferenceId]: identifier of the EventGroup resource
 * - [measurementConsumer]: the owner/consumer of the measurement
 *
 * This is intended to be used as a map key when grouping or associating event groups by both
 * attributes, ensuring uniqueness across consumers.
 */
data class EventGroupKey(val eventGroupReferenceId: String, val measurementConsumer: String)

/**
 * Composite key for matching event groups by their entity key.
 *
 * @property entityType the entity type (e.g. "campaign", "creative-id")
 * @property entityId the entity ID within the data provider's system
 * @property measurementConsumer resource name of the MeasurementConsumer
 */
data class EntityKeyId(
  val entityType: String,
  val entityId: String,
  val measurementConsumer: String,
)

/**
 * Pairing key used to match a `BatchCreateEventGroups` response row back to its request AND to
 * derive the request_id, keeping the two provably in lockstep. Prefers `entity_key` when populated
 * (the #4175 canonical identifier); otherwise falls back to `event_group_reference_id`.
 * [EventGroupValidator.validate] guarantees at least one is set on the source `EventGroup`, so [of]
 * always returns a well-formed key.
 *
 * Using a sealed class rather than a compound `(refId, entityType, entityId, mc)` tuple keeps the
 * join robust if the kingdom ever stops echoing the "other" identifier: each side reads only the
 * identifier the row is actually keyed under.
 */
private sealed class CreatePairingKey {
  data class ByEntityKey(
    val entityType: String,
    val entityId: String,
    val measurementConsumer: String,
  ) : CreatePairingKey()

  data class ByReferenceId(val referenceId: String, val measurementConsumer: String) :
    CreatePairingKey()

  /**
   * Deterministic AIP-155 `request_id` for this key. Kept in lockstep with the key so that two
   * requests with the same pairing key always produce the same `request_id` — the kingdom then
   * idempotent-replays a duplicate instead of failing the batch, and the pairing-uniqueness
   * invariant at [flushCreates] holds by construction.
   *
   * The two forms use different delimiters (`-` for the ref form to preserve byte-compat with
   * earlier deployments; `:` and an `ek:` prefix for the entity-key form) so no character contents
   * of refId / entityType / entityId / mc can make them equal.
   */
  fun toRequestId(): String =
    when (this) {
      is ByEntityKey -> "ek:$entityType:$entityId:$measurementConsumer"
      is ByReferenceId -> "$referenceId-$measurementConsumer"
    }

  companion object {
    fun of(eventGroup: CmmsEventGroup): CreatePairingKey =
      if (eventGroup.hasEntityKey() && eventGroup.entityKey.entityId.isNotBlank()) {
        require(eventGroup.entityKey.entityType.isNotBlank()) {
          "EventGroup.entity_key.entity_type must be non-blank when entity_id is set"
        }
        ByEntityKey(
          eventGroup.entityKey.entityType,
          eventGroup.entityKey.entityId,
          eventGroup.measurementConsumer,
        )
      } else {
        require(eventGroup.eventGroupReferenceId.isNotBlank()) {
          "EventGroup must have a non-blank event_group_reference_id when entity_key is unset"
        }
        ByReferenceId(eventGroup.eventGroupReferenceId, eventGroup.measurementConsumer)
      }

    /**
     * Returns every identifier keyspace this [eventGroup] occupies:
     * - always the primary [CreatePairingKey] (see [of], the one that drives the request_id and
     *   response pairing),
     * - PLUS the "other" keyspace if the row also carries a non-blank identifier of that form (e.g.
     *   an entity-keyed row that also sets refId contributes both).
     *
     * Used by [queueEventGroupItem] to detect malformed EDP input where two rows collide on either
     * identifier — a row with `entity_key=(cr,cr-1)` and one with `refId="ref-1"` can't collide on
     * the primary key alone if they use different forms, but if a THIRD row combined those two
     * identifiers it would collide with each of them.
     */
    fun allKeys(eventGroup: CmmsEventGroup): List<CreatePairingKey> {
      val keys = mutableListOf<CreatePairingKey>()
      if (eventGroup.hasEntityKey() && eventGroup.entityKey.entityId.isNotBlank()) {
        keys.add(
          ByEntityKey(
            eventGroup.entityKey.entityType,
            eventGroup.entityKey.entityId,
            eventGroup.measurementConsumer,
          )
        )
      }
      if (eventGroup.eventGroupReferenceId.isNotBlank()) {
        keys.add(ByReferenceId(eventGroup.eventGroupReferenceId, eventGroup.measurementConsumer))
      }
      return keys
    }
  }
}

/** A buffered batch write request tagged with identifying info for response zipping and metrics. */
private data class PendingWrite<T>(
  val eventGroupReferenceId: String,
  val entityType: String,
  val entityId: String,
  val startTime: TimeMark,
  val request: T,
)

private class BatchSyncException(cause: Exception) : RuntimeException(cause)

/** The write a queued EventGroup needs: a batched create, a batched update, or nothing. */
private sealed interface WriteAction {
  data class Create(val request: CreateEventGroupRequest) : WriteAction

  data class Update(val request: UpdateEventGroupRequest) : WriteAction

  object None : WriteAction
}

/*
 * Syncs event groups with the CMMS Public API.
 * 1. **Creates** any EventGroups that exist in the input flow but not in CMMS.
 * 2. **Updates** existing EventGroups in CMMS if their data has changed.
 * 3. **Deletes** EventGroups whose state is [EventGroup.State.DELETED] from CMMS.
 * 4. **Returns** a flow of [MappedEventGroup], one element for each successfully
 *    created or updated EventGroup (deleted EventGroups are not included).
 *
 * EventGroups that exist in CMMS but are absent from the input flow are left as-is.
 */
class EventGroupSync(
  private val edpName: String,
  private val eventGroupsStub: EventGroupsCoroutineStub,
  private val clientAccountsStub: ClientAccountsCoroutineStub,
  private val unlinkedClientAccountsStub: UnlinkedClientAccountsCoroutineStub,
  private val eventGroups: Flow<EventGroup>,
  private val throttler: Throttler,
  private val listEventGroupPageSize: Int,
  private val entityKeyTypes: List<String>,
  private val eventGroupReferenceIdEntityKeyMapping: EventGroupReferenceIdEntityKeyMapping?,
  private val tracer: Tracer = GlobalOpenTelemetry.getTracer("wfa.edpa"),
) {
  private val metrics = EventGroupSyncMetrics(Instrumentation.meter)
  private val listedEntityKeyTypes: List<String> =
    if (eventGroupReferenceIdEntityKeyMapping == null) {
      entityKeyTypes
    } else {
      (entityKeyTypes +
          listOf(LEGACY_EVENT_GROUP_ENTITY_TYPE, eventGroupReferenceIdEntityKeyMapping.entityType))
        .distinct()
    }

  /**
   * Cache for ClientAccount lookups to avoid repeated API calls within a sync batch.
   *
   * Key: client_account_reference_id Value: list of resolved MeasurementConsumerKeys. A single
   * client account can map to multiple Measurement Consumers. Empty list if resolution failed.
   */
  private val clientAccountCache = mutableMapOf<String, List<MeasurementConsumerKey>>()

  /**
   * Accumulated unlinked client accounts observed during a single [sync] run, keyed by
   * `client_account_reference_id`.
   *
   * An entry is recorded only when a `client_account_reference_id` lookup completes and resolves to
   * zero MeasurementConsumers (the confirmed-empty result). Every EventGroup carrying the same
   * reference ID is retained as an observed candidate; the winning `observed_event_group` and the
   * `entity_metadata` that belongs to it are chosen at flush time via [buildUnlinkedClientAccount].
   * Reconciled once at the end of the run via [reconcileUnlinkedClientAccounts].
   */
  private val unlinkedClientAccounts = mutableMapOf<String, UnlinkedClientAccountAccumulator>()

  /** One observed EventGroup and the `entity_metadata` that belongs to it. */
  private data class ObservedEventGroup(
    val entityKey: EventGroup.EntityKey?,
    val eventGroupReferenceId: String?,
    val entityMetadata: Struct?,
  )

  /**
   * Mutable accumulator for the observed-EventGroup candidates of an unlinked account.
   *
   * Candidates are gathered as-is; the winning `observed_event_group` (and the `entity_metadata`
   * that belongs to it) is chosen at flush time so the result is independent of the order
   * EventGroups were observed in.
   */
  private class UnlinkedClientAccountAccumulator {
    val observed = mutableListOf<ObservedEventGroup>()
  }

  private enum class InvalidEventGroupFailureReason(val attributeValue: String) {
    ENTITY_ID_PREFIX_MISMATCH("entity_id_prefix_mismatch"),
    REFERENCE_ID_MISSING("reference_id_missing"),
    MAPPED_REFERENCE_ID_BLANK("mapped_reference_id_blank"),
    REFERENCE_ID_MISMATCH("reference_id_mismatch"),
    VALIDATION_FAILURE("validation_failure"),
  }

  private class MappedIdentifierValidationException(
    val failureReason: InvalidEventGroupFailureReason,
    message: String,
  ) : IllegalArgumentException(message)

  /** Creates metric attributes with data provider name. */
  private fun metricAttributes() =
    Attributes.of(AttributeKey.stringKey("data_provider_name"), edpName)

  private fun invalidEventGroupMetricAttributes(
    failureReason: InvalidEventGroupFailureReason
  ): Attributes =
    Attributes.builder()
      .putAll(metricAttributes())
      .put(INVALID_EVENT_GROUP_FAILURE_REASON_ATTRIBUTE, failureReason.attributeValue)
      .build()

  /** Synchronizes input and returns the initial Kingdom mapping with successful changes applied. */
  fun syncWithCompleteEventGroupMap(): Flow<MappedEventGroup> = flow {
    var fetchedEventGroups: List<CmmsEventGroup> = emptyList()
    val synchronizedByResource = mutableMapOf<String, MappedEventGroup>()
    val deletedResources = mutableSetOf<String>()
    syncEventGroups(
        onEventGroupsFetched = { fetchedEventGroups = it },
        onEventGroupDeleted = { deletedResources += it.name },
        emitUnchangedMappings = false,
      )
      .collect { synchronizedByResource[it.eventGroupResource] = it }

    for (eventGroup in fetchedEventGroups) {
      val synchronized = synchronizedByResource.remove(eventGroup.name)
      if (eventGroup.state == CmmsEventGroup.State.DELETED || eventGroup.name in deletedResources) {
        continue
      }
      // TODO(world-federation-of-advertisers/cross-media-measurement#4934): Define activity
      // eligibility for retained groups as part of revisiting account-link provenance.
      emit(synchronized ?: eventGroup.toMappedEventGroup())
    }
    for (synchronized in synchronizedByResource.values) {
      if (synchronized.eventGroupResource !in deletedResources) {
        emit(synchronized)
      }
    }
  }

  /**
   * Synchronizes EventGroups with the CMMS Public API by creating, updating, or deleting as needed.
   *
   * For EventGroups with `client_account_reference_id`, resolves all associated
   * MeasurementConsumers and creates separate EventGroup resources for each.
   *
   * EventGroups with [EventGroup.State.DELETED] are deleted from CMMS if they exist. EventGroups
   * absent from the input flow are left unchanged.
   *
   * Failures attributable to individual EventGroups are skipped and logged. A batch-wide failure
   * aborts synchronization by throwing an exception.
   *
   * @return Flow of [MappedEventGroup] for each successfully synced EventGroup. Deleted EventGroups
   *   are not included.
   */
  suspend fun sync(): Flow<MappedEventGroup> =
    syncEventGroups(
      onEventGroupsFetched = {},
      onEventGroupDeleted = {},
      emitUnchangedMappings = true,
    )

  private class OperationCounts(var attempts: Long = 0, var failures: Long = 0) {
    inline fun <T> recordWrite(replacesFailedAttempt: Boolean = false, write: () -> T): T {
      val result =
        try {
          write()
        } catch (e: Exception) {
          if (!replacesFailedAttempt && e !is CancellationException) {
            attempts++
            failures++
          }
          throw e
        }
      if (replacesFailedAttempt) {
        failures--
      } else {
        attempts++
      }
      return result
    }
  }

  private class RunWriteCounts {
    val creates = OperationCounts()
    val updates = OperationCounts()
    val deletes = OperationCounts()
  }

  private fun syncEventGroups(
    onEventGroupsFetched: (List<CmmsEventGroup>) -> Unit,
    onEventGroupDeleted: (CmmsEventGroup) -> Unit,
    emitUnchangedMappings: Boolean,
  ): Flow<MappedEventGroup> = flow {
    val counts = RunWriteCounts()
    try {
      syncEventGroupsWithCounts(
        onEventGroupsFetched,
        onEventGroupDeleted,
        emitUnchangedMappings,
        counts,
      )
    } finally {
      // A failed delete aborts the run. Still report the writes that reached a final outcome.
      recordOperationFailureRatio("create", counts.creates)
      recordOperationFailureRatio("update", counts.updates)
      recordOperationFailureRatio("delete", counts.deletes)
    }
  }

  private fun recordOperationFailureRatio(operation: String, counts: OperationCounts) {
    if (counts.attempts == 0L) return
    metrics.runOperationFailureRatio.record(
      counts.failures.toDouble() / counts.attempts,
      Attributes.builder()
        .putAll(metricAttributes())
        .put(AttributeKey.stringKey("operation"), operation)
        .build(),
    )
  }

  private suspend fun FlowCollector<MappedEventGroup>.syncEventGroupsWithCounts(
    onEventGroupsFetched: (List<CmmsEventGroup>) -> Unit,
    onEventGroupDeleted: (CmmsEventGroup) -> Unit,
    emitUnchangedMappings: Boolean,
    counts: RunWriteCounts,
  ) {
    withSpan(
      tracer,
      "EventGroupSync",
      Attributes.of(
        AttributeKey.stringKey("data_provider_name"),
        edpName,
        AttributeKey.stringKey("source"),
        "kingdom",
      ),
      errorMessage = "EventGroupSync failed",
    ) { _ ->
      val fetchedEventGroups = fetchEventGroups().toList()
      onEventGroupsFetched(fetchedEventGroups)

      val cmmsEventGroups: Map<EventGroupKey, CmmsEventGroup> =
        fetchedEventGroups
          .filter { it.eventGroupReferenceId.isNotBlank() }
          .associateBy { eventGroup ->
            EventGroupKey(eventGroup.eventGroupReferenceId, eventGroup.measurementConsumer)
          }

      val cmmsEventGroupsByEntityKey: Map<EntityKeyId, CmmsEventGroup> =
        fetchedEventGroups
          .filter { it.hasEntityKey() && it.entityKey.entityId.isNotBlank() }
          .associateBy { eventGroup ->
            EntityKeyId(
              eventGroup.entityKey.entityType,
              eventGroup.entityKey.entityId,
              eventGroup.measurementConsumer,
            )
          }

      // Buffers for batched create/update writes, each capped at [MAX_BATCH_SIZE]. Every entry
      // carries its eventGroupReferenceId so the batch response can be zipped back into the output.
      val pendingCreates = mutableListOf<PendingWrite<CreateEventGroupRequest>>()
      val pendingUpdates = mutableListOf<PendingWrite<UpdateEventGroupRequest>>()

      // Collect the EDP EventGroups as a stream rather than materializing the full decoded list.
      var observedEventGroupCount = 0
      eventGroups.collect { sourceEventGroup ->
        val eventGroup: EventGroup =
          try {
            sourceEventGroup.validateMappedIdentifiers()
          } catch (e: MappedIdentifierValidationException) {
            logger.log(Level.SEVERE, e) {
              "Skipping Event Group ${sourceEventGroup.eventGroupReferenceId}" +
                (if (sourceEventGroup.hasEntityKey())
                  " (entityType=${sourceEventGroup.entityKey.entityType}," +
                    " entityId=${sourceEventGroup.entityKey.entityId})"
                else "") +
                ": Mapped identifiers are invalid"
            }
            metrics.invalidEventGroupFailure.add(
              1,
              invalidEventGroupMetricAttributes(e.failureReason),
            )
            return@collect
          }
        if (eventGroup.state == EventGroup.State.DELETED) {
          // A delete acts on an entity-keyed EventGroup, and only needs to act as a barrier when a
          // queued create/update targets that same EventGroup: flushing first keeps the buffered
          // write from being reordered after the delete (which would NOT_FOUND or leave CMMS
          // inconsistent with the input order). Unrelated deletes skip the flush so they don't
          // collapse batch sizes. Buffers are bounded by MAX_BATCH_SIZE, so the scan is cheap.
          if (eventGroup.hasEntityKey() && eventGroup.entityKey.entityId.isNotBlank()) {
            val entityType = eventGroup.entityKey.entityType
            val entityId = eventGroup.entityKey.entityId
            val measurementConsumer = eventGroup.measurementConsumer
            val targetsBufferedWrite =
              pendingCreates.any {
                it.entityType == entityType &&
                  it.entityId == entityId &&
                  it.request.eventGroup.measurementConsumer == measurementConsumer
              } ||
                pendingUpdates.any {
                  it.entityType == entityType &&
                    it.entityId == entityId &&
                    it.request.eventGroup.measurementConsumer == measurementConsumer
                }
            if (targetsBufferedWrite) {
              flushCreates(pendingCreates, counts.creates)
              flushUpdates(pendingUpdates, counts.updates)
            }
          }
          try {
            EventGroupValidator.validate(eventGroup)
          } catch (e: Exception) {
            logger.log(Level.SEVERE, e) {
              "Skipping deleted Event Group ${eventGroup.eventGroupReferenceId}" +
                (if (eventGroup.hasEntityKey())
                  " (entityType=${eventGroup.entityKey.entityType}," +
                    " entityId=${eventGroup.entityKey.entityId})"
                else "") +
                ": Validation failed"
            }
            metrics.invalidEventGroupFailure.add(
              1,
              invalidEventGroupMetricAttributes(InvalidEventGroupFailureReason.VALIDATION_FAILURE),
            )
            return@collect
          }

          if (eventGroup.hasEntityKey() && eventGroup.entityKey.entityId.isNotBlank()) {
            val cmmsEventGroup =
              if (eventGroup.hasMappedReferenceId()) {
                findExistingEventGroup(eventGroup, cmmsEventGroups, cmmsEventGroupsByEntityKey)
              } else {
                val entityKeyId =
                  EntityKeyId(
                    eventGroup.entityKey.entityType,
                    eventGroup.entityKey.entityId,
                    eventGroup.measurementConsumer,
                  )
                cmmsEventGroupsByEntityKey[entityKeyId]
              }
            if (cmmsEventGroup != null) {
              deleteCmmsEventGroup(cmmsEventGroup, counts.deletes)
              onEventGroupDeleted(cmmsEventGroup)
              metrics.syncDeleted.add(1, metricAttributes())
            }
          }
          return@collect
        }

        try {
          EventGroupValidator.validate(eventGroup)
        } catch (e: Exception) {
          logger.log(Level.SEVERE, e) {
            "Skipping Event Group ${eventGroup.eventGroupReferenceId}" +
              (if (eventGroup.hasEntityKey())
                " (entityType=${eventGroup.entityKey.entityType}," +
                  " entityId=${eventGroup.entityKey.entityId})"
              else "") +
              ": Validation failed"
          }
          metrics.invalidEventGroupFailure.add(
            1,
            invalidEventGroupMetricAttributes(InvalidEventGroupFailureReason.VALIDATION_FAILURE),
          )
          return@collect
        }

        // Count only EventGroups that reach measurement-consumer resolution; deletes and
        // validation failures return above, so counting them would let a delete-only run pass
        // the reconcile guard and wipe the stored set.
        observedEventGroupCount++
        val measurementConsumerKeys: Set<MeasurementConsumerKey> =
          try {
            resolveMeasurementConsumers(eventGroup)
          } catch (e: UnresolvedMeasurementConsumerException) {
            logger.log(Level.SEVERE, e) {
              "Skipping Event Group ${eventGroup.eventGroupReferenceId}" +
                (if (eventGroup.hasEntityKey())
                  " (entityType=${eventGroup.entityKey.entityType}," +
                    " entityId=${eventGroup.entityKey.entityId})"
                else "") +
                ": No measurement consumer resolved"
            }
            metrics.syncFailure.add(1, metricAttributes())
            return@collect
          }

        for (measurementConsumerKey in measurementConsumerKeys) {
          try {
            val eventGroupWithConsumer =
              eventGroup.copy { measurementConsumer = measurementConsumerKey.toName() }
            queueEventGroupItem(
              eventGroupWithConsumer,
              cmmsEventGroups,
              cmmsEventGroupsByEntityKey,
              pendingCreates,
              pendingUpdates,
              emitUnchangedMappings,
              counts,
            )
          } catch (e: Exception) {
            if (e is BatchSyncException) throw e
            if (e is CancellationException) throw e
            logger.log(Level.SEVERE, e) {
              "Skipping Event Group ${eventGroup.eventGroupReferenceId}" +
                (if (eventGroup.hasEntityKey())
                  " (entityType=${eventGroup.entityKey.entityType}," +
                    " entityId=${eventGroup.entityKey.entityId})"
                else "") +
                ": Failed to process for measurement consumer"
            }
            metrics.syncFailure.add(1, metricAttributes())
          }
        }
      }

      // Flush any remaining buffered writes after the input stream is exhausted.
      flushCreates(pendingCreates, counts.creates)
      flushUpdates(pendingUpdates, counts.updates)

      // Reconcile the full set of unlinked client accounts for this DataProvider. Passed the
      // observed EventGroup count so a run that streamed zero EventGroups skips the reconcile
      // instead of wiping the stored set; a run that did observe EventGroups still reconciles
      // (even with zero entries) so accounts that became linked since the previous run are dropped.
      reconcileUnlinkedClientAccounts(observedEventGroupCount)
    }
  }

  /**
   * Queues a single resolved EventGroup for a batched create or update.
   *
   * The create-vs-update decision is made against the precache via [findExistingEventGroup].
   * Unchanged mappings are emitted only when requested. Writes are appended to the matching buffer,
   * which is flushed as one batched RPC once it reaches [MAX_BATCH_SIZE].
   */
  private suspend fun FlowCollector<MappedEventGroup>.queueEventGroupItem(
    eventGroup: EventGroup,
    existingByKey: Map<EventGroupKey, CmmsEventGroup>,
    existingByEntityKey: Map<EntityKeyId, CmmsEventGroup>,
    pendingCreates: MutableList<PendingWrite<CreateEventGroupRequest>>,
    pendingUpdates: MutableList<PendingWrite<UpdateEventGroupRequest>>,
    emitUnchangedMappings: Boolean,
    counts: RunWriteCounts,
  ) {
    val referenceId = eventGroup.eventGroupReferenceId
    val entityType = eventGroup.entityKey.entityType
    val entityId = eventGroup.entityKey.entityId
    // Per-item start, captured before queueing so latency includes time spent buffered before
    // flush.
    val itemStartTime = TimeSource.Monotonic.markNow()

    // Decide create / update / no-op for this event group inside the per-item span. This makes no
    // RPCs, so the span reflects only this item; buffering and flushing happen after the span, so a
    // flushed batch is never attributed to the current item's span/trace.
    val action: WriteAction =
      withSpan(
        tracer,
        "EventGroupSync.Item",
        Attributes.of(
          AttributeKey.stringKey("event_group_reference_id"),
          referenceId,
          AttributeKey.stringKey("data_provider_name"),
          edpName,
        ),
        errorMessage = "Event Group sync failed",
      ) { _ ->
        metrics.syncAttempts.add(1, metricAttributes())
        val existingEventGroup: CmmsEventGroup? =
          findExistingEventGroup(eventGroup, existingByKey, existingByEntityKey)

        if (existingEventGroup == null) {
          WriteAction.Create(buildCreateRequest(eventGroup))
        } else {
          val updatedEventGroup: CmmsEventGroup = updateEventGroup(existingEventGroup, eventGroup)
          if (updatedEventGroup == existingEventGroup) {
            // Already up to date; no write RPC needed.
            metrics.syncSuccess.add(1, metricAttributes())
            metrics.syncLatency.record(
              itemStartTime.elapsedNow().inWholeMilliseconds / 1000.0,
              metricAttributes(),
            )
            if (emitUnchangedMappings) {
              emit(
                mappedEventGroup {
                  eventGroupReferenceId = existingEventGroup.eventGroupReferenceId
                  eventGroupResource = existingEventGroup.name
                  if (existingEventGroup.hasEntityKey()) {
                    entityKey = existingEventGroup.entityKey.toEdpaEntityKey()
                  }
                }
              )
            }
            WriteAction.None
          } else {
            WriteAction.Update(updateEventGroupRequest { this.eventGroup = updatedEventGroup })
          }
        }
      }

    when (action) {
      is WriteAction.Create -> {
        // Two rows in one sync that share an entity_key OR share a reference_id (independently)
        // are malformed EDP input — the kingdom enforces uniqueness on BOTH identifiers per
        // (DataProvider, MeasurementConsumer). Skip the second row per the same
        // "log SEVERE + invalidEventGroupFailure metric + continue" pattern that validation
        // failures already use, so one malformed row doesn't take down the whole sync.
        //
        // Two rows sharing the primary pairing key produce the same request_id under
        // [CreatePairingKey.toRequestId], so they'd be caught here even without the explicit
        // request_id check — but a shared "other" identifier (e.g. two entity-keyed rows both
        // setting the same refId to different entity keys) escapes the pairing-key-only check;
        // hence the `allKeys` sweep.
        val newKeys = CreatePairingKey.allKeys(action.request.eventGroup).toSet()
        val collision =
          pendingCreates.find { pending ->
            CreatePairingKey.allKeys(pending.request.eventGroup).any { it in newKeys }
          }
        if (collision != null) {
          logger.severe {
            "Skipping duplicate EventGroup: input contains two rows sharing an identifier" +
              " (entity_key or event_group_reference_id) that must be unique per" +
              " (DataProvider, MeasurementConsumer). Already-queued row: referenceId=" +
              "${collision.request.eventGroup.eventGroupReferenceId}," +
              " entityKey=${collision.request.eventGroup.entityKey}"
          }
          metrics.invalidEventGroupFailure.add(
            1,
            invalidEventGroupMetricAttributes(InvalidEventGroupFailureReason.VALIDATION_FAILURE),
          )
          return
        }
        pendingCreates.add(
          PendingWrite(referenceId, entityType, entityId, itemStartTime, action.request)
        )
        if (pendingCreates.size >= MAX_BATCH_SIZE) {
          flushCreates(pendingCreates, counts.creates)
        }
      }
      is WriteAction.Update -> {
        // Likewise avoid two updates to the same EventGroup resource within one batch.
        if (pendingUpdates.any { it.request.eventGroup.name == action.request.eventGroup.name }) {
          flushUpdates(pendingUpdates, counts.updates)
        }
        val updatedKey = action.request.eventGroup.entityKey
        pendingUpdates.add(
          PendingWrite(
            referenceId,
            updatedKey.entityType,
            updatedKey.entityId,
            itemStartTime,
            action.request,
          )
        )
        if (pendingUpdates.size >= MAX_BATCH_SIZE) {
          flushUpdates(pendingUpdates, counts.updates)
        }
      }
      WriteAction.None -> {}
    }
  }

  /**
   * Flushes buffered creates as one [batchCreateEventGroups] RPC and emits the resulting mappings.
   */
  private suspend fun FlowCollector<MappedEventGroup>.flushCreates(
    pendingCreates: MutableList<PendingWrite<CreateEventGroupRequest>>,
    counts: OperationCounts,
  ) {
    if (pendingCreates.isEmpty()) {
      return
    }
    // A guarded throttler can reject the write before any Kingdom RPC is attempted.
    var submitted = false
    val response =
      try {
        throttler.onReady {
          withSpan(
            tracer,
            "EventGroupSync.BatchCreate",
            Attributes.of(
              AttributeKey.longKey("batch_size"),
              pendingCreates.size.toLong(),
              AttributeKey.stringKey("data_provider_name"),
              edpName,
            ),
            errorMessage = "BatchCreateEventGroups failed",
          ) { _ ->
            val request = batchCreateEventGroupsRequest {
              parent = edpName
              requests += pendingCreates.map { it.request }
            }
            submitted = true
            eventGroupsStub.batchCreateEventGroups(request)
          }
        }
      } catch (e: Exception) {
        if (e is CancellationException) throw e
        if (submitted) {
          // The failed atomic write attempted every item. A successful fallback can recover an
          // item; one blocked before its RPC must retain the failed batch outcome.
          counts.attempts += pendingCreates.size
          counts.failures += pendingCreates.size
        }
        if (isPerRequestFailure(e)) {
          // A single bad sub-request poisoned the atomic batch. Fall back to per-item creates so
          // one bad EventGroup doesn't block the rest, matching the pre-batching resilience.
          flushCreatesIndividually(pendingCreates, e, counts, replacesFailedAttempt = submitted)
        } else {
          // This failure cannot be attributed to one sub-request. Fail the run without publishing
          // a partial mapping; the caller decides whether the status is retryable.
          recordBatchFailure(e, pendingCreates)
          pendingCreates.clear()
          throw BatchSyncException(e)
        }
        pendingCreates.clear()
        return
      }
    counts.attempts += pendingCreates.size
    // Pair responses to requests by whichever identifier the source `EventGroup` was keyed by
    // (entity_key preferred, event_group_reference_id fallback), rather than list position, since
    // the batch response order is not guaranteed. Keying only on `event_group_reference_id` is
    // unsafe once #4175 lands and `EventGroup.event_group_reference_id` is optional: N
    // entity-key-only items in one batch would collapse to a single `("", mc)` entry and every
    // response row would resolve to the last request. See #4195 review discussion.
    val pendingByKey = pendingCreates.associateBy { CreatePairingKey.of(it.request.eventGroup) }
    check(pendingByKey.size == pendingCreates.size) {
      "BatchCreateEventGroups pairing keys are not unique within a batch of ${pendingCreates.size};" +
        " prevented by queueEventGroupItem rejecting duplicate-pairing-key inputs, so this should" +
        " be unreachable. If it fires, the queue-side dedup is broken; do not silence."
    }
    response.eventGroupsList.forEach { syncedEventGroup ->
      val item = pendingByKey[CreatePairingKey.of(syncedEventGroup)]
      if (item == null) {
        // A well-behaved kingdom only returns EventGroups we requested; skip an unmatched response
        // entry rather than aborting the whole sync run.
        logger.warning {
          "BatchCreateEventGroups returned an unrequested EventGroup ${syncedEventGroup.name}" +
            " (referenceId=${syncedEventGroup.eventGroupReferenceId}); skipping"
        }
        return@forEach
      }
      metrics.syncSuccess.add(1, metricAttributes())
      metrics.syncLatency.record(
        item.startTime.elapsedNow().inWholeMilliseconds / 1000.0,
        metricAttributes(),
      )
      emit(buildMappedEventGroup(item, syncedEventGroup.name))
    }
    pendingCreates.clear()
  }

  /**
   * Issues each buffered create as an individual RPC after a batch failure, isolating the bad
   * item(s) so valid EventGroups still sync.
   */
  private suspend fun FlowCollector<MappedEventGroup>.flushCreatesIndividually(
    pending: List<PendingWrite<CreateEventGroupRequest>>,
    batchError: Exception,
    counts: OperationCounts,
    replacesFailedAttempt: Boolean,
  ) {
    logger.log(Level.WARNING, batchError) {
      "Batch create of ${pending.size} Event Groups failed; retrying individually"
    }
    for (item in pending) {
      try {
        val syncedEventGroup =
          throttler.onReady {
            counts.recordWrite(replacesFailedAttempt) {
              eventGroupsStub.createEventGroup(item.request)
            }
          }
        metrics.syncSuccess.add(1, metricAttributes())
        metrics.syncLatency.record(
          item.startTime.elapsedNow().inWholeMilliseconds / 1000.0,
          metricAttributes(),
        )
        emit(buildMappedEventGroup(item, syncedEventGroup.name))
      } catch (e: Exception) {
        if (e is CancellationException) throw e
        recordItemFailure(e, item)
      }
    }
  }

  /**
   * Flushes buffered updates as one [batchUpdateEventGroups] RPC and emits the resulting mappings.
   */
  private suspend fun FlowCollector<MappedEventGroup>.flushUpdates(
    pendingUpdates: MutableList<PendingWrite<UpdateEventGroupRequest>>,
    counts: OperationCounts,
  ) {
    if (pendingUpdates.isEmpty()) {
      return
    }
    // A guarded throttler can reject the write before any Kingdom RPC is attempted.
    var submitted = false
    val response =
      try {
        throttler.onReady {
          withSpan(
            tracer,
            "EventGroupSync.BatchUpdate",
            Attributes.of(
              AttributeKey.longKey("batch_size"),
              pendingUpdates.size.toLong(),
              AttributeKey.stringKey("data_provider_name"),
              edpName,
            ),
            errorMessage = "BatchUpdateEventGroups failed",
          ) { _ ->
            val request = batchUpdateEventGroupsRequest {
              parent = edpName
              requests += pendingUpdates.map { it.request }
            }
            submitted = true
            eventGroupsStub.batchUpdateEventGroups(request)
          }
        }
      } catch (e: Exception) {
        if (e is CancellationException) throw e
        if (submitted) {
          // The failed atomic write attempted every item. A successful fallback can recover an
          // item; one blocked before its RPC must retain the failed batch outcome.
          counts.attempts += pendingUpdates.size
          counts.failures += pendingUpdates.size
        }
        if (isPerRequestFailure(e)) {
          // A single bad sub-request poisoned the atomic batch. Fall back to per-item updates so
          // one bad EventGroup doesn't block the rest, matching the pre-batching resilience.
          flushUpdatesIndividually(pendingUpdates, e, counts, replacesFailedAttempt = submitted)
        } else {
          // This failure cannot be attributed to one sub-request. Fail the run without publishing
          // a partial mapping; the caller decides whether the status is retryable.
          recordBatchFailure(e, pendingUpdates)
          pendingUpdates.clear()
          throw BatchSyncException(e)
        }
        pendingUpdates.clear()
        return
      }
    counts.attempts += pendingUpdates.size
    // Pair responses to requests by EventGroup resource name (unique within the batch via the dedup
    // guard) rather than list position, since the batch response order is not guaranteed.
    val pendingByName = pendingUpdates.associateBy { it.request.eventGroup.name }
    response.eventGroupsList.forEach { syncedEventGroup ->
      val item = pendingByName[syncedEventGroup.name]
      if (item == null) {
        // A well-behaved kingdom only returns EventGroups we requested; skip an unmatched response
        // entry rather than aborting the whole sync run.
        logger.warning {
          "BatchUpdateEventGroups returned an unrequested EventGroup ${syncedEventGroup.name};" +
            " skipping"
        }
        return@forEach
      }
      metrics.syncSuccess.add(1, metricAttributes())
      metrics.syncLatency.record(
        item.startTime.elapsedNow().inWholeMilliseconds / 1000.0,
        metricAttributes(),
      )
      emit(buildMappedEventGroup(item, syncedEventGroup.name))
    }
    pendingUpdates.clear()
  }

  /**
   * Issues each buffered update as an individual RPC after a batch failure, isolating the bad
   * item(s) so valid EventGroups still sync.
   */
  private suspend fun FlowCollector<MappedEventGroup>.flushUpdatesIndividually(
    pending: List<PendingWrite<UpdateEventGroupRequest>>,
    batchError: Exception,
    counts: OperationCounts,
    replacesFailedAttempt: Boolean,
  ) {
    logger.log(Level.WARNING, batchError) {
      "Batch update of ${pending.size} Event Groups failed; retrying individually"
    }
    for (item in pending) {
      try {
        val syncedEventGroup =
          throttler.onReady {
            counts.recordWrite(replacesFailedAttempt) {
              eventGroupsStub.updateEventGroup(item.request)
            }
          }
        metrics.syncSuccess.add(1, metricAttributes())
        metrics.syncLatency.record(
          item.startTime.elapsedNow().inWholeMilliseconds / 1000.0,
          metricAttributes(),
        )
        emit(buildMappedEventGroup(item, syncedEventGroup.name))
      } catch (e: Exception) {
        if (e is CancellationException) throw e
        recordItemFailure(e, item)
      }
    }
  }

  /**
   * Records a single failed sync as one [EventGroupSyncMetrics.syncFailure] with item attributes.
   */
  private fun recordItemFailure(e: Exception, item: PendingWrite<*>) {
    val errorType = errorTypeOf(e)
    metrics.syncFailure.add(
      1,
      Attributes.builder()
        .putAll(metricAttributes())
        .put(AttributeKey.stringKey("error_type"), errorType)
        .put(AttributeKey.stringKey("event_group_reference_id"), item.eventGroupReferenceId)
        .put(AttributeKey.stringKey("entity_type"), item.entityType)
        .put(AttributeKey.stringKey("entity_id"), item.entityId)
        .build(),
    )
    logger.log(Level.SEVERE, e) {
      "Unable to sync Event Group ${item.eventGroupReferenceId}" +
        (if (item.entityType.isNotBlank() && item.entityId.isNotBlank())
          " (entityType=${item.entityType}, entityId=${item.entityId})"
        else "") +
        ": error_type=$errorType"
    }
  }

  /**
   * Records a whole-batch failure as a single [EventGroupSyncMetrics.syncFailure] increment
   * counting the affected items, tagged only with the batch-level error so a transient infra blip
   * does not fan out into per-item time series. Used when the batch RPC fails for a non-per-request
   * reason.
   */
  private fun recordBatchFailure(e: Exception, pending: List<PendingWrite<*>>) {
    val errorType = errorTypeOf(e)
    metrics.syncFailure.add(
      pending.size.toLong(),
      Attributes.builder()
        .putAll(metricAttributes())
        .put(AttributeKey.stringKey("error_type"), errorType)
        .build(),
    )
    logger.log(Level.SEVERE, e) {
      "Batch of ${pending.size} Event Groups failed with a batch-wide error" +
        " (error_type=$errorType); failing sync without publishing a partial map"
    }
  }

  /**
   * gRPC status code of [e] (directly or via its cause), or `null` if it is not a
   * [StatusException].
   */
  private fun statusCodeOf(e: Exception): Status.Code? =
    (e as? StatusException ?: e.cause as? StatusException)?.status?.code

  private fun errorTypeOf(e: Exception): String = statusCodeOf(e)?.name ?: e.javaClass.simpleName

  /**
   * Whether a failed batch RPC is attributable to a single bad sub-request (so a per-item retry can
   * isolate it) rather than a transient/infra failure that affects the whole batch.
   */
  private fun isPerRequestFailure(e: Exception): Boolean =
    statusCodeOf(e) in PER_REQUEST_FAILURE_CODES

  /** Builds a [CreateEventGroupRequest] for [eventGroup] without issuing it. */
  private fun buildCreateRequest(eventGroup: EventGroup): CreateEventGroupRequest {
    val newCmmsEventGroup = cmmsEventGroup {
      measurementConsumer = eventGroup.measurementConsumer
      eventGroupReferenceId = eventGroup.eventGroupReferenceId
      this.eventGroupMetadata = eventGroup.toCmmsEventGroupMetadata()
      mediaTypes += eventGroup.mediaTypesList.map { it.toCmmsMediaType() }
      dataAvailabilityInterval = eventGroup.dataAvailabilityInterval
      if (eventGroup.hasEntityKey()) {
        this.entityKey = eventGroup.entityKey.toCmmsEntityKey()
      }
    }
    return createEventGroupRequest {
      parent = edpName
      // Derive the request_id from the row's primary pairing key (entity_key preferred, refId
      // fallback), so any two requests with the same pairing key produce the same request_id —
      // kingdom idempotent-replays instead of failing the batch, and the pairing-uniqueness
      // invariant at [flushCreates] holds by construction. The ref form is byte-identical to what
      // earlier deployments produced (`"${refId}-${mc}"`), preserving cross-deployment retry
      // idempotency for rows that were previously refId-only; the entity-key form is new
      // ("ek:type:id:mc") and applies only to rows that carry an entity_key, which existing
      // deployments did not create.
      requestId = CreatePairingKey.of(newCmmsEventGroup).toRequestId()
      this.eventGroup = newCmmsEventGroup
    }
  }

  /**
   * Resolves the MeasurementConsumerKeys for an EventGroup.
   *
   * Resolution logic:
   * 1. Collects direct measurementConsumer if set (EDP's mapping)
   * 2. Also looks up clientAccountReferenceId if set (operator's mapping)
   * 3. Returns the union of both, supporting dual mapping capability
   *
   * Uses an in-memory cache to avoid repeated API calls for the same client_account_reference_id
   * within a sync batch.
   *
   * @param eventGroup The event group to resolve the measurement consumers for
   * @return Set of MeasurementConsumerKeys from both direct and lookup sources, or empty set when
   *   unable to resolve
   * @throws StatusException if ClientAccount lookup API call fails
   * @throws IllegalArgumentException if measurementConsumer field has invalid resource name
   * @throws IllegalStateException if a ClientAccount has invalid resource name
   */
  private suspend fun resolveMeasurementConsumers(
    eventGroup: EventGroup
  ): Set<MeasurementConsumerKey> {
    val measurementConsumerKeys = mutableSetOf<MeasurementConsumerKey>()

    // Collect direct measurement consumer (EDP's mapping)
    if (eventGroup.measurementConsumer.isNotEmpty()) {
      val key = MeasurementConsumerKey.fromName(eventGroup.measurementConsumer)
      if (key != null && key.measurementConsumerId.isNotBlank()) {
        measurementConsumerKeys.add(key)
      } else {
        logger.log(Level.WARNING) {
          "Ignoring malformed measurement_consumer: ${eventGroup.measurementConsumer}" +
            " for Event Group ${eventGroup.eventGroupReferenceId}" +
            (if (eventGroup.hasEntityKey())
              " (entityType=${eventGroup.entityKey.entityType}," +
                " entityId=${eventGroup.entityKey.entityId})"
            else "")
        }
      }
    }

    // Also collect from client_account_reference_id lookup (operator's mapping)
    if (eventGroup.clientAccountReferenceId.isNotEmpty()) {
      val refId = eventGroup.clientAccountReferenceId

      val lookedUpKeys =
        clientAccountCache.getOrPut(refId) {
          // Not in cache - lookup via API
          val response: ListClientAccountsResponse =
            throttler.onReady {
              clientAccountsStub.listClientAccounts(
                listClientAccountsRequest {
                  parent = edpName
                  filter = ListClientAccountsRequestKt.filter { clientAccountReferenceId = refId }
                }
              )
            }

          val resolvedKeys: List<MeasurementConsumerKey> =
            // Extract MeasurementConsumerKeys from all ClientAccounts
            // Format: measurementConsumers/{mc}/clientAccounts/{ca}
            response.clientAccountsList.map { clientAccount ->
              val key =
                checkNotNull(MeasurementConsumerClientAccountKey.fromName(clientAccount.name)) {
                  "Invalid ClientAccount resource name: ${clientAccount.name}"
                }
              MeasurementConsumerKey(key.measurementConsumerId)
            }

          if (resolvedKeys.isEmpty()) {
            metrics.unmappedClientAccounts.add(1, metricAttributes())
            logger.info("No MeasurementConsumers found for reference ID: $refId")
          } else {
            logger.info(
              "ClientAccount reference ID $refId maps to ${resolvedKeys.size} " +
                "Measurement Consumers: ${resolvedKeys.map { it.toName() }}"
            )
          }

          resolvedKeys
        }

      // Record as unlinked only on a confirmed-empty lookup for an otherwise-unlinked EventGroup:
      // the `listClientAccounts` RPC runs inside `getOrPut` above, so a StatusException from a
      // transient Kingdom outage propagates out of this function and never reaches here — an RPC
      // error can therefore never record an account as unlinked. An account that resolves to >=1
      // MC (non-empty `lookedUpKeys`) is linked and is not captured (the cross-MC reconcile
      // guarantee). An EventGroup with a well-formed direct `measurement_consumer` is likewise
      // not captured (`measurementConsumerKeys` already holds it, added above before the
      // lookup); note a malformed direct `measurement_consumer` was ignored above, so such an
      // EventGroup can still be recorded as unlinked.
      if (lookedUpKeys.isEmpty() && measurementConsumerKeys.isEmpty()) {
        recordUnlinkedClientAccount(eventGroup, refId)
      }

      measurementConsumerKeys.addAll(lookedUpKeys)
    }

    if (measurementConsumerKeys.isEmpty()) {
      metrics.unmappedEventGroups.add(1, metricAttributes())
      throw UnresolvedMeasurementConsumerException(
        "EventGroup ${eventGroup.eventGroupReferenceId} has neither measurementConsumer " +
          "nor clientAccountReferenceId, or both failed to resolve"
      )
    }

    return measurementConsumerKeys
  }

  /**
   * Accumulates an unlinked-client-account observation for [refId].
   *
   * Collects the EventGroup as an observed candidate: its `entity_key` when present, its
   * `event_group_reference_id`, and its own `entity_metadata` (forwarded verbatim, per the
   * `UnlinkedClientAccount.entity_metadata` contract). The winning candidate is deliberately not
   * chosen here so the result stays independent of observation order; see
   * [buildUnlinkedClientAccount]. Called only from the confirmed-empty lookup branch in
   * [resolveMeasurementConsumers].
   */
  private fun recordUnlinkedClientAccount(eventGroup: EventGroup, refId: String) {
    val accumulator = unlinkedClientAccounts.getOrPut(refId) { UnlinkedClientAccountAccumulator() }
    val metadata = eventGroup.eventGroupMetadata
    accumulator.observed.add(
      ObservedEventGroup(
        entityKey =
          if (eventGroup.hasEntityKey() && eventGroup.entityKey.entityId.isNotBlank()) {
            eventGroup.entityKey
          } else {
            null
          },
        eventGroupReferenceId = eventGroup.eventGroupReferenceId.ifBlank { null },
        entityMetadata = if (metadata.hasEntityMetadata()) metadata.entityMetadata else null,
      )
    )
  }

  /**
   * Reconciles the stored set of [UnlinkedClientAccount]s for this DataProvider against the set
   * observed during this run.
   *
   * Lists the currently-stored accounts, diffs them against the observed set, then issues
   * `BatchCreateUnlinkedClientAccounts` for newly-observed reference IDs and
   * `BatchDeleteUnlinkedClientAccounts` for stored reference IDs no longer observed. Reference IDs
   * present in both sets are left untouched, preserving their server-assigned `create_time`.
   *
   * The delete side assumes each run observes this DataProvider's complete EventGroup set: any
   * stored reference ID not observed this run is treated as no longer unlinked and deleted. A run
   * that observed zero EventGroups skips the reconcile entirely (guarded below), so a partial or
   * transient-empty read never wipes the stored set.
   *
   * This is a secondary reconcile: every EventGroup has already synced above, so each RPC is
   * best-effort — a failure is logged, increments [EventGroupSyncMetrics.unlinkedReconcileFailure],
   * and is left for the next reconcile run rather than failing the sync.
   */
  private suspend fun reconcileUnlinkedClientAccounts(observedEventGroupCount: Int) {
    if (observedEventGroupCount == 0) {
      // A run that streamed zero EventGroups is treated as a no-op, not a signal that every account
      // is now linked; deleting the stored set here would wipe the stored unlinked accounts from a
      // prior run on a transient empty read.
      logger.warning {
        "Skipping unlinked-client-account reconcile for $edpName: no EventGroups observed this run"
      }
      return
    }

    // List the currently-stored accounts, keyed by reference ID so each stored resource `name` is
    // available for deletes. A failure here aborts only the reconcile, not the sync.
    val existingByRefId: Map<String, UnlinkedClientAccount> =
      try {
        listUnlinkedClientAccounts().associateBy { it.clientAccountReferenceId }
      } catch (e: Exception) {
        if (e is CancellationException) throw e
        logger.log(Level.SEVERE, e) {
          "ListUnlinkedClientAccounts failed for $edpName; skipping reconcile for this run"
        }
        metrics.unlinkedReconcileFailure.add(1, metricAttributes())
        return
      }

    // Build the observed set from the accumulator, sorted by client_account_reference_id for a
    // deterministic payload.
    val observedByRefId: Map<String, UnlinkedClientAccount> =
      unlinkedClientAccounts.entries
        .sortedBy { it.key }
        .associate { (refId, accumulator) ->
          refId to buildUnlinkedClientAccount(refId, accumulator)
        }

    // Diff. Reference IDs present in both sets are left untouched (preserving `create_time`); only
    // the symmetric difference is written.
    val toCreate: List<UnlinkedClientAccount> =
      observedByRefId.filterKeys { it !in existingByRefId }.values.toList()
    val toDelete: List<String> =
      existingByRefId.filterKeys { it !in observedByRefId }.toSortedMap().values.map { it.name }

    batchCreateUnlinkedClientAccounts(toCreate)
    batchDeleteUnlinkedClientAccounts(toDelete)
  }

  /**
   * Builds the [UnlinkedClientAccount] observed for [refId] from its [accumulator].
   *
   * `observed_event_group` prefers `entity_key` when any observed EventGroup carries one, falling
   * back to `event_group_reference_id`. Among candidates of the chosen kind the lexicographically
   * smallest is used, so repeated syncs over the same input produce the same value.
   *
   * `entity_metadata` carries the winning EventGroup's own `entity_metadata` verbatim (same schema
   * as `EventGroupMetadata.entity_metadata`), and is omitted when the winner carried none.
   */
  private fun buildUnlinkedClientAccount(
    refId: String,
    accumulator: UnlinkedClientAccountAccumulator,
  ): UnlinkedClientAccount = unlinkedClientAccount {
    clientAccountReferenceId = refId
    val winner: ObservedEventGroup? =
      accumulator.observed
        .filter { it.entityKey != null }
        .minWithOrNull(compareBy({ it.entityKey!!.entityType }, { it.entityKey!!.entityId }))
        ?: accumulator.observed
          .filter { it.eventGroupReferenceId != null }
          .minByOrNull { it.eventGroupReferenceId!! }
    if (winner != null) {
      if (winner.entityKey != null) {
        entityKey = winner.entityKey.toCmmsEntityKey()
      } else {
        eventGroupReferenceId = winner.eventGroupReferenceId!!
      }
      winner.entityMetadata?.let { entityMetadata = it }
    }
  }

  /** Lists all stored [UnlinkedClientAccount]s for this DataProvider, paging through results. */
  @OptIn(ExperimentalCoroutinesApi::class) // For `flattenConcat`.
  private suspend fun listUnlinkedClientAccounts(): List<UnlinkedClientAccount> {
    return unlinkedClientAccountsStub
      .listResources { pageToken: String ->
        val response: ListUnlinkedClientAccountsResponse =
          throttler.onReady {
            withSpan(
              tracer,
              "EventGroupSync.ListUnlinkedClientAccounts",
              Attributes.of(AttributeKey.stringKey("data_provider_name"), edpName),
              errorMessage = "ListUnlinkedClientAccounts failed",
            ) { _ ->
              unlinkedClientAccountsStub.listUnlinkedClientAccounts(
                listUnlinkedClientAccountsRequest {
                  parent = edpName
                  this.pageToken = pageToken
                }
              )
            }
          }
        ResourceList(response.unlinkedClientAccountsList, response.nextPageToken)
      }
      .flattenConcat()
      .toList()
  }

  /**
   * Creates [accounts] via `BatchCreateUnlinkedClientAccounts`, chunked to
   * [MAX_UNLINKED_BATCH_SIZE].
   *
   * Each chunk is best-effort per [reconcileUnlinkedClientAccounts]: a failure is logged,
   * increments [EventGroupSyncMetrics.unlinkedReconcileFailure], and the run continues with the
   * next chunk.
   */
  private suspend fun batchCreateUnlinkedClientAccounts(accounts: List<UnlinkedClientAccount>) {
    for (chunk in accounts.chunked(MAX_UNLINKED_BATCH_SIZE)) {
      try {
        throttler.onReady {
          withSpan(
            tracer,
            "EventGroupSync.BatchCreateUnlinkedClientAccounts",
            Attributes.of(
              AttributeKey.longKey("batch_size"),
              chunk.size.toLong(),
              AttributeKey.stringKey("data_provider_name"),
              edpName,
            ),
            errorMessage = "BatchCreateUnlinkedClientAccounts failed",
          ) { _ ->
            unlinkedClientAccountsStub.batchCreateUnlinkedClientAccounts(
              batchCreateUnlinkedClientAccountsRequest {
                parent = edpName
                requests +=
                  chunk.map { account ->
                    createUnlinkedClientAccountRequest {
                      parent = edpName
                      unlinkedClientAccount = account
                    }
                  }
              }
            )
          }
        }
      } catch (e: Exception) {
        if (e is CancellationException) throw e
        logger.log(Level.SEVERE, e) {
          "BatchCreateUnlinkedClientAccounts of ${chunk.size} accounts failed for $edpName;" +
            " leaving for the next reconcile run"
        }
        metrics.unlinkedReconcileFailure.add(1, metricAttributes())
      }
    }
  }

  /**
   * Deletes the accounts named by [names] via `BatchDeleteUnlinkedClientAccounts`, chunked to
   * [MAX_UNLINKED_BATCH_SIZE].
   *
   * Each chunk is best-effort per [reconcileUnlinkedClientAccounts]: a failure is logged,
   * increments [EventGroupSyncMetrics.unlinkedReconcileFailure], and the run continues with the
   * next chunk.
   */
  private suspend fun batchDeleteUnlinkedClientAccounts(names: List<String>) {
    for (chunk in names.chunked(MAX_UNLINKED_BATCH_SIZE)) {
      try {
        throttler.onReady {
          withSpan(
            tracer,
            "EventGroupSync.BatchDeleteUnlinkedClientAccounts",
            Attributes.of(
              AttributeKey.longKey("batch_size"),
              chunk.size.toLong(),
              AttributeKey.stringKey("data_provider_name"),
              edpName,
            ),
            errorMessage = "BatchDeleteUnlinkedClientAccounts failed",
          ) { _ ->
            unlinkedClientAccountsStub.batchDeleteUnlinkedClientAccounts(
              batchDeleteUnlinkedClientAccountsRequest {
                parent = edpName
                this.names += chunk
              }
            )
          }
        }
      } catch (e: Exception) {
        if (e is CancellationException) throw e
        logger.log(Level.SEVERE, e) {
          "BatchDeleteUnlinkedClientAccounts of ${chunk.size} accounts failed for $edpName;" +
            " leaving for the next reconcile run"
        }
        metrics.unlinkedReconcileFailure.add(1, metricAttributes())
      }
    }
  }

  /*
   * Deletes an EventGroup from CMMS.
   */
  private suspend fun deleteCmmsEventGroup(eventGroup: CmmsEventGroup, counts: OperationCounts) {
    val request = deleteEventGroupRequest { name = eventGroup.name }
    throttler.onReady {
      counts.recordWrite {
        eventGroupsStub.deleteEventGroup(request)
        Unit
      }
    }
  }

  /*
   * Returns a copy of a [CmmsEventGroup] with information from an [EventGroup].
   * Used to determine if a CmmsEventGroup needs updating.
   */
  private fun updateEventGroup(
    existingEventGroup: CmmsEventGroup,
    eventGroup: EventGroup,
  ): CmmsEventGroup {
    return existingEventGroup.copy {
      measurementConsumer = eventGroup.measurementConsumer
      eventGroupReferenceId = eventGroup.eventGroupReferenceId
      this.eventGroupMetadata = eventGroup.toCmmsEventGroupMetadata()
      mediaTypes.clear()
      mediaTypes += eventGroup.mediaTypesList.map { it.toCmmsMediaType() }
      dataAvailabilityInterval = eventGroup.dataAvailabilityInterval
      if (eventGroup.hasEntityKey()) {
        this.entityKey = eventGroup.entityKey.toCmmsEntityKey()
      }
    }
  }

  /**
   * Finds an existing CMMS event group matching the given event group, preferring entity key match
   * over reference ID match.
   */
  private fun findExistingEventGroup(
    eventGroup: EventGroup,
    syncedEventGroups: Map<EventGroupKey, CmmsEventGroup>,
    syncedEventGroupsByEntityKey: Map<EntityKeyId, CmmsEventGroup>,
  ): CmmsEventGroup? {
    val existingByEntityKey: CmmsEventGroup? =
      if (eventGroup.hasEntityKey() && eventGroup.entityKey.entityId.isNotBlank()) {
        syncedEventGroupsByEntityKey[
          EntityKeyId(
            eventGroup.entityKey.entityType,
            eventGroup.entityKey.entityId,
            eventGroup.measurementConsumer,
          )]
      } else {
        null
      }
    val existingByReferenceId: CmmsEventGroup? =
      if (eventGroup.eventGroupReferenceId.isNotBlank()) {
        syncedEventGroups[
          EventGroupKey(eventGroup.eventGroupReferenceId, eventGroup.measurementConsumer)]
      } else {
        null
      }

    if (eventGroup.hasMappedReferenceId()) {
      require(
        existingByEntityKey == null ||
          existingByEntityKey.eventGroupReferenceId.isBlank() ||
          existingByEntityKey.eventGroupReferenceId == eventGroup.eventGroupReferenceId
      ) {
        "Existing EventGroup ${existingByEntityKey?.name} has reference ID " +
          "${existingByEntityKey?.eventGroupReferenceId}, expected " +
          eventGroup.eventGroupReferenceId
      }
      require(
        existingByReferenceId == null ||
          !existingByReferenceId.hasEntityKey() ||
          existingByReferenceId.entityKey.entityId.isBlank() ||
          existingByReferenceId.entityKey.toEdpaEntityKey() == eventGroup.entityKey
      ) {
        "Existing EventGroup ${existingByReferenceId?.name} has entity key " +
          "${existingByReferenceId?.entityKey}, expected ${eventGroup.entityKey}"
      }
      require(
        existingByEntityKey == null ||
          existingByReferenceId == null ||
          existingByEntityKey.name == existingByReferenceId.name
      ) {
        "Entity key and reference ID resolve to different EventGroups: " +
          "${existingByEntityKey?.name} and ${existingByReferenceId?.name}"
      }
    }

    return existingByEntityKey ?: existingByReferenceId
  }

  /** Requires and validates both identifiers for a mappable entity key. */
  private fun EventGroup.validateMappedIdentifiers(): EventGroup {
    val mapping = eventGroupReferenceIdEntityKeyMapping ?: return this
    if (!hasEntityKey() || entityKey.entityId.isBlank()) {
      return this
    }
    if (entityKey.entityType != mapping.entityType) {
      return this
    }
    if (eventGroupReferenceId.isBlank()) {
      throw MappedIdentifierValidationException(
        InvalidEventGroupFailureReason.REFERENCE_ID_MISSING,
        "EventGroup reference ID is required for mapped entity type ${mapping.entityType}",
      )
    }
    if (!entityKey.entityId.startsWith(mapping.entityIdPrefix)) {
      throw MappedIdentifierValidationException(
        InvalidEventGroupFailureReason.ENTITY_ID_PREFIX_MISMATCH,
        "Entity ID ${entityKey.entityId} does not start with configured prefix " +
          "'${mapping.entityIdPrefix}'",
      )
    }
    val mappedReferenceId =
      mapping.toEventGroupReferenceId(entityKey.entityType, entityKey.entityId)
        ?: throw MappedIdentifierValidationException(
          InvalidEventGroupFailureReason.MAPPED_REFERENCE_ID_BLANK,
          "Entity ID ${entityKey.entityId} maps to a blank event-group reference ID",
        )
    if (eventGroupReferenceId != mappedReferenceId) {
      throw MappedIdentifierValidationException(
        InvalidEventGroupFailureReason.REFERENCE_ID_MISMATCH,
        "EventGroup reference ID $eventGroupReferenceId does not exactly match mapped reference " +
          "ID $mappedReferenceId",
      )
    }
    return this
  }

  /** Whether both identifiers on this EventGroup are governed by the configured mapping. */
  private fun EventGroup.hasMappedReferenceId(): Boolean {
    val mapping = eventGroupReferenceIdEntityKeyMapping ?: return false
    if (!hasEntityKey() || eventGroupReferenceId.isBlank()) {
      return false
    }
    return mapping.toEventGroupReferenceId(entityKey.entityType, entityKey.entityId) ==
      eventGroupReferenceId
  }

  @OptIn(ExperimentalCoroutinesApi::class) // For `flattenConcat`.
  private fun fetchEventGroups(): Flow<CmmsEventGroup> {
    return eventGroupsStub
      .listResources { pageToken: String ->
        val response =
          try {
            throttler.onReady {
              eventGroupsStub.listEventGroups(
                listEventGroupsRequest {
                  parent = edpName
                  this.pageToken = pageToken
                  pageSize = listEventGroupPageSize
                  if (listedEntityKeyTypes.isNotEmpty()) {
                    filter = listEventGroupsFilter { entityTypeIn += listedEntityKeyTypes }
                  }
                }
              )
            }
          } catch (e: StatusException) {
            throw Exception("Error listing EventGroups", e)
          }
        ResourceList(response.eventGroupsList, response.nextPageToken)
      }
      .flattenConcat()
  }

  private fun MediaType.toCmmsMediaType(): CmmsMediaType {
    return when (this) {
      MediaType.MEDIA_TYPE_UNSPECIFIED -> error("Media type must be set")
      MediaType.VIDEO -> CmmsMediaType.VIDEO
      MediaType.DISPLAY -> CmmsMediaType.DISPLAY
      MediaType.OTHER -> CmmsMediaType.OTHER
      MediaType.NATIVE -> CmmsMediaType.NATIVE
      MediaType.UNRECOGNIZED -> error("Not a real media type")
    }
  }

  private fun EventGroup.toCmmsEventGroupMetadata(): CmmsEventGroupMetadataMessage {
    val source = this.eventGroupMetadata
    return cmmsEventGroupMetadata {
      this.adMetadata =
        CmmsEventGroupMetadataKt.adMetadata {
          this.campaignMetadata =
            CmmsAdMetadataKt.campaignMetadata {
              brandName = source.adMetadata.campaignMetadata.brand
              campaignName = source.adMetadata.campaignMetadata.campaign
            }
        }
      if (source.hasEntityMetadata()) {
        this.entityMetadata = source.entityMetadata
      }
    }
  }

  private fun EventGroup.EntityKey.toCmmsEntityKey(): CmmsEventGroup.EntityKey {
    val source = this
    return CmmsEventGroupKt.entityKey {
      entityType = source.entityType
      entityId = source.entityId
    }
  }

  private fun CmmsEventGroup.EntityKey.toEdpaEntityKey(): EventGroup.EntityKey {
    val source = this
    return EventGroupKt.entityKey {
      entityType = source.entityType
      entityId = source.entityId
    }
  }

  /**
   * Builds the [MappedEventGroup] emitted for a successfully-synced item. Populates whichever
   * identifiers are carried by the write request; the `MappedEventGroup` contract requires at least
   * one of `event_group_reference_id` / `entity_key` to be set, which
   * [EventGroupValidator.validate] guarantees upstream.
   */
  private fun buildMappedEventGroup(item: PendingWrite<*>, resourceName: String): MappedEventGroup =
    mappedEventGroup {
      eventGroupReferenceId = item.eventGroupReferenceId
      eventGroupResource = resourceName
      if (item.entityType.isNotBlank() && item.entityId.isNotBlank()) {
        entityKey =
          EventGroupKt.entityKey {
            entityType = item.entityType
            entityId = item.entityId
          }
      }
    }

  private fun CmmsEventGroup.toMappedEventGroup(): MappedEventGroup = mappedEventGroup {
    eventGroupReferenceId = this@toMappedEventGroup.eventGroupReferenceId
    eventGroupResource = this@toMappedEventGroup.name
    if (this@toMappedEventGroup.hasEntityKey()) {
      entityKey = this@toMappedEventGroup.entityKey.toEdpaEntityKey()
    }
  }

  companion object {
    /** Maximum number of sub-requests per BatchCreate/BatchUpdate EventGroups RPC. */
    private const val MAX_BATCH_SIZE = 50

    /**
     * Maximum number of sub-requests per BatchCreate/BatchDelete UnlinkedClientAccounts RPC (server
     * limit).
     */
    private const val MAX_UNLINKED_BATCH_SIZE = 1000

    /** Entity type assigned by the Kingdom to legacy reference-ID-only EventGroups. */
    private const val LEGACY_EVENT_GROUP_ENTITY_TYPE = "campaign"

    private val INVALID_EVENT_GROUP_FAILURE_REASON_ATTRIBUTE =
      AttributeKey.stringKey("failure_reason")

    /**
     * gRPC status codes for a failed batch RPC that are attributable to an individual sub-request
     * (so retrying per item isolates the bad one). Anything else aborts the run without a per-item
     * retry fan-out.
     */
    private val PER_REQUEST_FAILURE_CODES =
      setOf(
        Status.Code.INVALID_ARGUMENT,
        Status.Code.FAILED_PRECONDITION,
        Status.Code.NOT_FOUND,
        Status.Code.ALREADY_EXISTS,
      )

    private val logger: Logger = Logger.getLogger(this::class.java.name)
  }
}
