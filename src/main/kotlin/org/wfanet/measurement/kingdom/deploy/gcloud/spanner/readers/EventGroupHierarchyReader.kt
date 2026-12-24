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

package org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers

import com.google.cloud.spanner.Statement
import com.google.cloud.spanner.Struct
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.getInternalId
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchy
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails
import org.wfanet.measurement.internal.kingdom.eventGroupHierarchy
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyLevels

/** Spanner reader for [EventGroupHierarchy] by DataProvider. */
class EventGroupHierarchyReader : BaseSpannerReader<EventGroupHierarchyReader.Result>() {
  data class Result(
    val eventGroupHierarchy: EventGroupHierarchy,
    val internalDataProviderId: InternalId,
    val internalEventGroupHierarchyId: InternalId,
  )

  override val builder: Statement.Builder =
    Statement.newBuilder(
      """
      SELECT
        DataProviderId,
        EventGroupHierarchyId,
        ExternalDataProviderId,
        ExternalEventGroupHierarchyId,
        EventGroupHierarchyDetails,
        EventGroupHierarchies.CreateTime,
        EventGroupHierarchies.UpdateTime
      FROM EventGroupHierarchies
      JOIN DataProviders USING (DataProviderId)
      WHERE DataProviderId IN UNNEST(@dataProviderIds)
      """
        .trimIndent()
    )

  suspend fun readByDataProviderIds(
    readContext: AsyncDatabaseClient.ReadContext,
    dataProviderIds: Set<InternalId>,
  ): List<Result> {
    if (dataProviderIds.isEmpty()) return emptyList()
    builder.bind("dataProviderIds").toInt64Array(dataProviderIds.map(InternalId::value))
    return execute(readContext).toList()
  }

  suspend fun readLevels(
    readContext: AsyncDatabaseClient.ReadContext,
    dataProviderIds: Set<InternalId>,
  ): Map<InternalId, EventGroupHierarchyLevels> {
    val hierarchies =
      readByDataProviderIds(readContext, dataProviderIds)
        .groupBy({ it.internalDataProviderId }, { it.eventGroupHierarchy.details })
    return dataProviderIds.associateWith {
      EventGroupHierarchyLevels.from(hierarchies[it].orEmpty())
    }
  }

  override suspend fun translate(struct: Struct): Result =
    Result(
      eventGroupHierarchy {
        externalDataProviderId = struct.getLong("ExternalDataProviderId")
        externalEventGroupHierarchyId = struct.getString("ExternalEventGroupHierarchyId")
        details =
          struct.getProtoMessage(
            "EventGroupHierarchyDetails",
            EventGroupHierarchyDetails.getDefaultInstance(),
          )
        createTime = struct.getTimestamp("CreateTime").toProto()
        if (!struct.isNull("UpdateTime")) {
          updateTime = struct.getTimestamp("UpdateTime").toProto()
        }
      },
      struct.getInternalId("DataProviderId"),
      struct.getInternalId("EventGroupHierarchyId"),
    )
}
