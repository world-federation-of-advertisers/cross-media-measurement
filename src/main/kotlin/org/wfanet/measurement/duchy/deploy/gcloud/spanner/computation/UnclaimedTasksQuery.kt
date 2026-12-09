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

import com.google.cloud.Timestamp
import com.google.cloud.spanner.Statement
import com.google.cloud.spanner.Struct
import org.wfanet.measurement.duchy.db.computation.ComputationStageLongValues
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.common.SqlBasedQuery
import org.wfanet.measurement.gcloud.spanner.statement

/** Queries for computations which may be claimed at a timestamp. */
class UnclaimedTasksQuery<StageT>(
  protocol: Long,
  prioritizedStages: List<StageT>,
  val longValuesToComputationStageEnum: (ComputationStageLongValues) -> StageT,
  computationStageEnumToLongValues: (StageT) -> ComputationStageLongValues,
  timestamp: Timestamp,
  target: Target<StageT>? = null,
) : SqlBasedQuery<UnclaimedTaskQueryResult<StageT>> {
  data class Target<StageT>(val globalId: String, val stage: StageT)

  companion object {
    // The column CreationTime is nullable due to later change to the schema. The timestamp of null
    // is regarded as the oldest one (the smallest value).
    private const val TARGET_PREDICATE =
      "AND GlobalComputationId = @global_id AND ComputationStage = @stage"
    private const val QUERY_TEMPLATE =
      """
      SELECT
        ComputationId,
        GlobalComputationId,
        Protocol,
        ComputationStage,
        LockOwner,
        UpdateTime,
        NextAttempt,
        CASE WHEN ComputationStage IN UNNEST(@prioritized_stages) THEN 0 ELSE 1 END AS Priority
      FROM
        Computations@{
          spanner_emulator.disable_query_null_filtered_index_check=true%s
        }
        JOIN ComputationStages USING(ComputationId, ComputationStage)
      WHERE
          Protocol = @protocol
          AND LockExpirationTime IS NOT NULL
          AND UpdateTime IS NOT NULL
          AND LockExpirationTime <= @current_time
          %s
      ORDER BY
        Priority,
        Computations.CreationTime,
        LockExpirationTime,
        UpdateTime
      LIMIT 1
      """
  }

  override val sql: Statement =
    statement(
      QUERY_TEMPLATE.format(
        if (target == null) "" else ", FORCE_INDEX=ComputationsByGlobalId",
        if (target == null) "" else TARGET_PREDICATE,
      )
    ) {
      bind("current_time").to(timestamp)
      bind("protocol").to(protocol)
      if (target != null) {
        bind("global_id").to(target.globalId)
        bind("stage").to(computationStageEnumToLongValues(target.stage).stage)
      }

      val prioritizedStageLongValues =
        prioritizedStages.map(computationStageEnumToLongValues).map { it.stage }
      bind("prioritized_stages").toInt64Array(prioritizedStageLongValues)
    }

  override fun asResult(struct: Struct): UnclaimedTaskQueryResult<StageT> =
    UnclaimedTaskQueryResult(
      computationId = struct.getLong("ComputationId"),
      globalId = struct.getString("GlobalComputationId"),
      computationStage =
        longValuesToComputationStageEnum(
          ComputationStageLongValues(struct.getLong("Protocol"), struct.getLong("ComputationStage"))
        ),
      updateTime = struct.getTimestamp("UpdateTime"),
      nextAttempt = struct.getLong("NextAttempt"),
      hadOwner = !struct.isNull("LockOwner"),
    )
}

/** @see [UnclaimedTasksQuery.asResult] . */
data class UnclaimedTaskQueryResult<StageT>(
  val computationId: Long,
  val globalId: String,
  val computationStage: StageT,
  val updateTime: Timestamp,
  val nextAttempt: Long,
  val hadOwner: Boolean,
)
