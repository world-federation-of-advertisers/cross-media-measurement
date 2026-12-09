// Copyright 2020 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation

import java.time.Instant
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.singleOrNull
import kotlinx.coroutines.flow.toCollection
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.common.grpc.grpcRequire
import org.wfanet.measurement.duchy.db.computation.ComputationProtocolStages
import org.wfanet.measurement.duchy.db.computation.ComputationProtocolStages.stageToProtocol
import org.wfanet.measurement.duchy.db.computation.ComputationProtocolStagesEnumHelper
import org.wfanet.measurement.duchy.db.computation.ComputationTypes
import org.wfanet.measurement.duchy.db.computation.ComputationsDatabaseReader
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.common.toInstant
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.internal.duchy.ComputationStage
import org.wfanet.measurement.internal.duchy.ComputationToken
import org.wfanet.measurement.internal.duchy.ComputationTypeEnum.ComputationType
import org.wfanet.measurement.internal.duchy.ExternalRequisitionKey
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams.Stage as WorkStage
import org.wfanet.measurement.internal.duchy.protocol.TrusTee.Stage

/** Implementation of [ComputationsDatabaseReader] using GCP Spanner Database. */
class GcpSpannerComputationsDatabaseReader(
  private val databaseClient: AsyncDatabaseClient,
  private val computationProtocolStagesHelper:
    ComputationProtocolStagesEnumHelper<ComputationType, ComputationStage>,
) : ComputationsDatabaseReader {

  override suspend fun readComputationToken(globalId: String): ComputationToken? {
    return ComputationTokenProtoQuery(
        parseStageEnum = computationProtocolStagesHelper::longValuesToComputationStageEnum,
        globalId = globalId,
      )
      .execute(databaseClient)
      .singleOrNull()
  }

  override suspend fun readComputationToken(
    externalRequisitionKey: ExternalRequisitionKey
  ): ComputationToken? {
    return ComputationTokenProtoQuery(
        parseStageEnum = computationProtocolStagesHelper::longValuesToComputationStageEnum,
        externalRequisitionKey = externalRequisitionKey,
      )
      .execute(databaseClient)
      .singleOrNull()
  }

  override suspend fun readGlobalComputationIds(
    stages: Set<ComputationStage>,
    updatedBefore: Instant?,
  ): Set<String> {
    val computationTypes = stages.map { stageToProtocol(it) }.distinct()
    grpcRequire(computationTypes.count() == 1) {
      "All stages should have the same ComputationType."
    }

    return GlobalIdsQuery(
        ComputationProtocolStages::computationStageEnumToLongValues,
        stages,
        computationTypes[0],
        updatedBefore?.toGcloudTimestamp(),
      )
      .execute(databaseClient)
      .toCollection(mutableSetOf())
  }

  /** A routing key and its position in the existing ready-work index. */
  data class ReadyTrusTeeStage(
    val globalComputationId: String,
    val stage: WorkStage,
    val lockExpiration: Instant,
    val updateTime: Instant,
    val computationId: Long,
  )

  /** Reads one keyset page of v1 stages which were ready by [cutoff]. */
  suspend fun readReadyTrusTeeStages(
    cutoff: Instant,
    after: ReadyTrusTeeStage?,
    limit: Int,
  ): List<ReadyTrusTeeStage> {
    require(limit in 1..1000) { "Ready stage page size must be between 1 and 1000" }
    val afterClause =
      if (after == null) ""
      else
        """
      AND (
        LockExpirationTime > @after_lock OR
        (LockExpirationTime = @after_lock AND UpdateTime > @after_update) OR
        (LockExpirationTime = @after_lock AND UpdateTime = @after_update AND
          ComputationId > @after_id)
      )
      """
          .trimIndent()
    val query =
      statement(
        """
      SELECT GlobalComputationId, ComputationStage, LockExpirationTime, UpdateTime, ComputationId
      FROM Computations@{
        FORCE_INDEX=ComputationsByLockExpirationTime,
        spanner_emulator.disable_query_null_filtered_index_check=true
      }
      WHERE Protocol = @protocol
        AND LockExpirationTime IS NOT NULL
        AND UpdateTime IS NOT NULL
        AND LockExpirationTime <= @cutoff
        AND ComputationStage IN UNNEST(@stages)
        $afterClause
      ORDER BY LockExpirationTime, UpdateTime, ComputationId
      LIMIT @limit
      """
          .trimIndent()
      ) {
        bind("protocol").to(ComputationTypes.protocolEnumToLong(ComputationType.TRUS_TEE))
        bind("stages")
          .toInt64Array(listOf(Stage.INITIALIZED.number.toLong(), Stage.COMPUTING.number.toLong()))
        bind("cutoff").to(cutoff.toGcloudTimestamp())
        bind("limit").to(limit.toLong())
        if (after != null) {
          bind("after_lock").to(after.lockExpiration.toGcloudTimestamp())
          bind("after_update").to(after.updateTime.toGcloudTimestamp())
          bind("after_id").to(after.computationId)
        }
      }
    return databaseClient
      .singleUse()
      .executeQuery(query)
      .map { row ->
        ReadyTrusTeeStage(
          globalComputationId = row.getString("GlobalComputationId"),
          stage = checkNotNull(row.getLong("ComputationStage").toWorkStage()),
          lockExpiration = row.getTimestamp("LockExpirationTime").toInstant(),
          updateTime = row.getTimestamp("UpdateTime").toInstant(),
          computationId = row.getLong("ComputationId"),
        )
      }
      .toList()
  }

  /** Reads the current routing stage to distinguish a stale scan from false WorkItem success. */
  suspend fun readRunnableTrusTeeStage(globalId: String): WorkStage? {
    val query =
      statement(
        """
      SELECT ComputationStage FROM Computations@{FORCE_INDEX=ComputationsByGlobalId}
      WHERE GlobalComputationId = @global_id AND Protocol = @protocol
      """
          .trimIndent()
      ) {
        bind("global_id").to(globalId)
        bind("protocol").to(ComputationTypes.protocolEnumToLong(ComputationType.TRUS_TEE))
      }
    return databaseClient
      .singleUse()
      .executeQuery(query)
      .singleOrNull()
      ?.getLong("ComputationStage")
      ?.toWorkStage()
  }

  private fun Long.toWorkStage(): WorkStage? =
    when (this) {
      Stage.INITIALIZED.number.toLong() -> WorkStage.INITIALIZED
      Stage.COMPUTING.number.toLong() -> WorkStage.COMPUTING
      else -> null
    }

  override suspend fun readComputationBlobKeys(localId: Long): List<String> {
    return ComputationBlobKeysQuery(localId).execute(databaseClient).toCollection(mutableListOf())
  }

  override suspend fun readRequisitionBlobKeys(localId: Long): List<String> {
    return RequisitionBlobKeysQuery(localId).execute(databaseClient).toCollection(mutableListOf())
  }
}
