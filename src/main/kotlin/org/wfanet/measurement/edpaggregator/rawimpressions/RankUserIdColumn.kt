/*
 * Copyright 2026 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.rawimpressions

import com.google.protobuf.Descriptors.FieldDescriptor.JavaType
import org.wfanet.measurement.edpaggregator.v1alpha.LabelerInputFieldMapping
import org.wfanet.virtualpeople.common.LabelerInput

/** The scalar Parquet column used to build and look up memoized ranks. */
object RankUserIdColumn {
  private val userIdPaths =
    LabelerInput.getDescriptor()
      .findFieldByName("profile_info")
      .messageType
      .fields
      .filter {
        it.javaType == JavaType.MESSAGE && it.messageType.findFieldByName("user_id") != null
      }
      .mapTo(mutableSetOf()) { "profile_info.${it.name}.user_id" }

  fun find(mappings: List<LabelerInputFieldMapping>): String? {
    val mapping = mappings.singleOrNull { it.fieldPath in userIdPaths } ?: return null
    return mapping.scalar.column.takeIf {
      mapping.sourceCase == LabelerInputFieldMapping.SourceCase.SCALAR && it.isNotBlank()
    }
  }

  fun require(mappings: List<LabelerInputFieldMapping>): String =
    requireNotNull(find(mappings)) {
      "labeler_input_field_mapping must map exactly one profile_info user_id field " +
        "to a nonempty scalar column for the memoized rank key"
    }
}
