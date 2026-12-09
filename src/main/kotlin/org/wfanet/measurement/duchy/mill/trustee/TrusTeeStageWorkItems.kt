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

package org.wfanet.measurement.duchy.mill.trustee

import com.google.protobuf.Any
import com.google.protobuf.InvalidProtocolBufferException
import java.security.MessageDigest
import java.util.HexFormat
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams.Stage
import org.wfanet.measurement.internal.duchy.trusTeeStageWorkItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt

/** Stable identity and payload for a runnable TrusTEE stage. */
object TrusTeeStageWorkItems {
  /** Builds the routing envelope without per-delivery fields. */
  fun params(globalId: String, stage: Stage): Any {
    require(globalId.isNotBlank() && isRunnable(stage)) { "Invalid TrusTEE stage work" }
    return Any.pack(
      WorkItemKt.workItemParams {
        appParams =
          Any.pack(
            trusTeeStageWorkItemParams {
              globalComputationId = globalId
              this.stage = stage
            }
          )
      }
    )
  }

  /** Decodes and validates the routing envelope. */
  fun unpack(envelope: Any): TrusTeeStageWorkItemParams {
    val params =
      envelope
        .unpack(WorkItem.WorkItemParams::class.java)
        .appParams
        .unpack(TrusTeeStageWorkItemParams::class.java)
    if (params.globalComputationId.isBlank() || !isRunnable(params.stage)) {
      throw InvalidProtocolBufferException("Invalid TrusTEE stage work")
    }
    return params
  }

  /** Returns the same WorkItem ID across attempts and producer restarts. */
  fun id(duchyId: String, globalId: String, stage: Stage): String {
    val routingKey = "$duchyId\u0000$globalId\u0000${stage.name}"
    val digest = MessageDigest.getInstance("SHA-256").digest(routingKey.toByteArray(Charsets.UTF_8))
    return "trustee-" + HexFormat.of().formatHex(digest, 0, 24)
  }

  private fun isRunnable(stage: Stage): Boolean =
    stage == Stage.INITIALIZED || stage == Stage.COMPUTING
}
