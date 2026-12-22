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

package org.wfanet.measurement.edpaggregator.validation

import com.google.protobuf.ByteString
import com.google.protobuf.Descriptors
import com.google.protobuf.Duration
import com.google.protobuf.DynamicMessage
import com.google.protobuf.InvalidProtocolBufferException
import com.google.protobuf.Message
import com.google.protobuf.Timestamp
import com.google.protobuf.util.Durations
import com.google.protobuf.util.JsonFormat
import com.google.protobuf.util.Timestamps
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import org.wfanet.measurement.api.v2alpha.EventAnnotationsProto
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.vidlabeler.PopulationAttributeLookup

/** A permanent data error. The reason and field are safe to record without impression contents. */
class LabeledImpressionDataException(val reason: String, val field: String? = null) :
  IllegalArgumentException(if (field == null) reason else "$reason: $field")

/** Checks the records in one impression file against its sidecar and, if supplied, its model. */
object LabeledImpressionFileValidator {
  private val AQUILA_VIDEO_COMPLETION_FIELDS =
    listOf(
      "completed_0_percent_plus",
      "completed_25_percent_plus",
      "completed_50_percent_plus",
      "completed_75_percent_plus",
      "completed_100_percent",
    )

  private val URL_SAFE = Regex("^[a-zA-Z0-9._~-]+$")
  private const val MAX_RECORD_BYTES = 64 * 1024 * 1024

  data class EntityKey(val type: String, val id: String)

  data class FileSummary(val impressionCount: Long, val entityCounts: Map<EntityKey, Long>)

  class Model(
    private val descriptor: Descriptors.Descriptor,
    spec: PopulationSpec,
    private val templateVersion: Int,
  ) {
    private val population = PopulationAttributeLookup(descriptor, spec, templateVersion)

    init {
      // PopulationSpecValidator recognizes immediate fields. A nested population field
      // must not be silently skipped if a descriptor uses it.
      for (template in descriptor.fields) {
        require(!hasNestedPopulationAttribute(template.messageType, mutableSetOf(), false)) {
          "The model contains a nested population attribute not supported by PopulationSpec"
        }
      }
    }

    private fun hasNestedPopulationAttribute(
      type: Descriptors.Descriptor,
      ancestors: MutableSet<Descriptors.Descriptor>,
      nested: Boolean,
    ): Boolean {
      if (!ancestors.add(type)) return false
      val result =
        type.fields.any { field ->
          val options = field.options.getExtension(EventAnnotationsProto.templateField)
          val active =
            options.versionAdded <= templateVersion &&
              (options.versionRemoved == 0 || templateVersion < options.versionRemoved)
          active &&
            ((nested && options.populationAttribute) ||
              (field.javaType == Descriptors.FieldDescriptor.JavaType.MESSAGE &&
                hasNestedPopulationAttribute(field.messageType, ancestors, true)))
        }
      ancestors.remove(type)
      return result
    }

    fun validate(impression: LabeledImpression) {
      requireData(
        impression.event.typeUrl.substringAfterLast('/', missingDelimiterValue = "") ==
          descriptor.fullName,
        "wrong_event_type",
      )
      val event =
        parse("invalid_event") { DynamicMessage.parseFrom(descriptor, impression.event.value) }
      val values =
        population.valuesFor(impression.vid)
          ?: throw LabeledImpressionDataException("vid_outside_population")
      for (attribute in values) {
        val template = event.getField(attribute.templateField) as DynamicMessage
        val field = attribute.populationField
        requireData(
          event.hasField(attribute.templateField) &&
            (!field.hasPresence() || template.hasField(field)) &&
            template.getField(field) == attribute.value,
          "population_attribute_mismatch",
          "${attribute.templateField.name}.${field.name}",
        )
      }
      validateEventValues(event, "")
    }

    private fun isActive(field: Descriptors.FieldDescriptor): Boolean {
      val options = field.options.getExtension(EventAnnotationsProto.templateField)
      return options.versionAdded <= templateVersion &&
        (options.versionRemoved == 0 || templateVersion < options.versionRemoved)
    }

    private fun validateEventValues(message: Message, prefix: String) {
      validateAquilaValues(message, prefix)
      for ((field, value) in message.allFields) {
        if (!isActive(field)) continue
        if (
          field.javaType != Descriptors.FieldDescriptor.JavaType.ENUM &&
            field.javaType != Descriptors.FieldDescriptor.JavaType.MESSAGE
        )
          continue
        val path = prefix + field.name
        val values = if (field.isRepeated) value as List<*> else listOf(value)
        for (element in values) {
          when (element) {
            is Descriptors.EnumValueDescriptor ->
              requireData(element.index >= 0, "invalid_event_enum", path)
            is Message ->
              when (element.descriptorForType.fullName) {
                Duration.getDescriptor().fullName ->
                  requireData(
                    Durations.isValid(Duration.parseFrom(element.toByteString())),
                    "invalid_event_duration",
                    path,
                  )
                Timestamp.getDescriptor().fullName ->
                  requireData(
                    Timestamps.isValid(Timestamp.parseFrom(element.toByteString())),
                    "invalid_event_timestamp",
                    path,
                  )
                else -> validateEventValues(element, "$path.")
              }
          }
        }
      }
    }

    // These Aquila rules are specified by the template but are not represented by annotations.
    // Check them only inside a present message and only for fields active in the selected version.
    private fun validateAquilaValues(message: Message, prefix: String) {
      val type = message.descriptorForType
      when (type.fullName) {
        "halo_cmm.aquila.us.eventtemplate.v1.Meta" -> {
          val placement = type.findFieldByName("placement") ?: return
          if (isActive(placement)) {
            val value = message.getField(placement) as Descriptors.EnumValueDescriptor
            requireData(value.number != 0, "missing_event_placement", prefix + placement.name)
          }
        }
        "halo_cmm.aquila.us.eventtemplate.v1.Video" -> {
          var previousCompleted = true
          for (name in AQUILA_VIDEO_COMPLETION_FIELDS) {
            val field = type.findFieldByName(name) ?: continue
            if (!isActive(field)) continue
            val completed = message.getField(field) as Boolean
            requireData(!completed || previousCompleted, "invalid_event_completion", prefix + name)
            previousCompleted = completed
          }
        }
      }
    }
  }

  /** Parses a discovered sidecar using the supported filename extensions. */
  fun parseMetadata(bytes: ByteString, blobKey: String): BlobDetails {
    val filename = blobKey.substringAfterLast('/')
    val json =
      when {
        filename.endsWith(".json", ignoreCase = true) -> true
        filename.endsWith(".binpb", ignoreCase = true) -> false
        else -> throw LabeledImpressionDataException("unsupported_sidecar_extension")
      }
    return parseMetadata(bytes, json)
  }

  fun parseMetadata(bytes: ByteString, json: Boolean): BlobDetails =
    parse("invalid_sidecar") {
      if (!json) {
        BlobDetails.parseFrom(bytes)
      } else {
        val builder = BlobDetails.newBuilder()
        JsonFormat.parser().ignoringUnknownFields().merge(bytes.toStringUtf8(), builder)
        builder.build()
      }
    }

  fun validateMetadata(details: BlobDetails, strict: Boolean = false): Set<EntityKey> {
    requireData(details.blobUri.isNotEmpty(), "missing_data_uri")
    requireData(details.hasEncryptedDek(), "missing_encrypted_dek")
    requireData(ModelLineKey.fromName(details.modelLine) != null, "invalid_model_line")
    requireData(
      details.interval.hasStartTime() && details.interval.hasEndTime(),
      "missing_interval",
    )
    val start = details.interval.startTime
    val end = details.interval.endTime
    requireData(
      Timestamps.isValid(start) && Timestamps.isValid(end) && Timestamps.compare(start, end) < 0,
      "invalid_interval",
    )
    requireData(
      details.eventGroupReferenceId.isNotEmpty() || details.entityKeysCount > 0,
      "missing_sidecar_identity",
    )
    if (strict) {
      requireData(
        details.eventGroupReferenceId.isEmpty() || details.eventGroupReferenceId.isNotBlank(),
        "invalid_legacy_sidecar_identity",
      )
      requireData(
        details.entityKeysList.map { it.entityType }.toSet().size == details.entityKeysCount,
        "duplicate_sidecar_entity_type",
      )
    }
    return buildSet {
      for (group in details.entityKeysList) {
        requireData(
          URL_SAFE.matches(group.entityType) && group.entityIdsCount > 0,
          "invalid_sidecar_entity_keys",
        )
        for (id in group.entityIdsList) {
          requireData(URL_SAFE.matches(id), "invalid_sidecar_entity_keys")
          val inserted = add(EntityKey(group.entityType, id))
          requireData(!strict || inserted, "duplicate_sidecar_entity_id")
        }
      }
    }
  }

  /** Decodes decrypted RecordIO chunks and rejects an unfinished header or record at EOF. */
  fun readRecords(chunks: Flow<ByteString>): Flow<ByteString> = flow {
    var length = 0
    var digits = 0
    var remaining = 0
    var record: ByteString.Output? = null
    chunks.collect { chunk ->
      var offset = 0
      while (offset < chunk.size()) {
        if (remaining == 0) {
          val byte = chunk.byteAt(offset++).toInt()
          if (byte == '\n'.code) {
            requireData(digits > 0, "invalid_record_length")
            if (length == 0) {
              emit(ByteString.EMPTY)
            } else {
              remaining = length
              record = ByteString.newOutput(minOf(length, 4096))
            }
            length = 0
            digits = 0
          } else {
            requireData(byte in '0'.code..'9'.code && digits < 10, "invalid_record_length")
            val digit = byte - '0'.code
            requireData(length <= (MAX_RECORD_BYTES - digit) / 10, "record_too_large")
            length = length * 10 + digit
            digits++
          }
        } else {
          val count = minOf(remaining, chunk.size() - offset)
          val output = checkNotNull(record)
          chunk.substring(offset, offset + count).writeTo(output)
          remaining -= count
          offset += count
          if (remaining == 0) {
            emit(output.toByteString())
            record = null
          }
        }
      }
    }
    requireData(remaining == 0 && digits == 0, "truncated_record")
  }

  /**
   * Scans decoded records through EOF. Without [model], preserves the CLI's structural checks,
   * including optional legacy payload validation through [onImpression].
   */
  suspend fun validateRecords(
    records: Flow<ByteString>,
    details: BlobDetails,
    expectedEntityKeys: Set<EntityKey>,
    model: Model? = null,
    onImpression: (LabeledImpression) -> Unit = {},
  ): FileSummary {
    var count = 0L
    val entityCounts = mutableMapOf<EntityKey, Long>()
    records.collect { record ->
      val impression = parse("invalid_impression") { LabeledImpression.parseFrom(record) }
      requireData(impression.vid > 0, "invalid_vid")
      requireData(impression.hasEvent() && impression.event.typeUrl.isNotEmpty(), "missing_event")
      val time = impression.eventTime
      requireData(
        impression.hasEventTime() &&
          Timestamps.isValid(time) &&
          Timestamps.compare(time, details.interval.startTime) >= 0 &&
          Timestamps.compare(time, details.interval.endTime) < 0,
        "event_time_outside_interval",
      )
      requireData(
        expectedEntityKeys.isEmpty() || impression.entityKeysCount > 0,
        "missing_entity_keys",
      )
      if (model != null) {
        val legacyId = impression.eventGroupReferenceId
        val sidecarLegacyId = details.eventGroupReferenceId
        // An indexed entity key is sufficient. A supplemental legacy selector must not
        // contradict the sidecar's selector, which can qualify the entire shard.
        if (
          expectedEntityKeys.isEmpty() || (legacyId.isNotEmpty() && sidecarLegacyId.isNotEmpty())
        ) {
          requireData(
            legacyId.isNotEmpty() && legacyId == sidecarLegacyId,
            "impression_identity_mismatch",
          )
        }
      }
      val keys =
        impression.entityKeysList.mapTo(mutableSetOf()) { key ->
          requireData(
            URL_SAFE.matches(key.entityType) && URL_SAFE.matches(key.entityId),
            "invalid_entity_key",
          )
          EntityKey(key.entityType, key.entityId)
        }
      for (key in keys) {
        if (model != null) {
          requireData(
            expectedEntityKeys.isEmpty() || key in expectedEntityKeys,
            "sidecar_entity_index_mismatch",
          )
        }
        // Production retains only keys in the declared index; the CLI also counts unindexed keys.
        if (model == null || expectedEntityKeys.isNotEmpty())
          entityCounts.merge(key, 1L, Long::plus)
      }
      model?.validate(impression)
      onImpression(impression)
      count++
    }
    requireData(count != 0L, "empty_impression_file")
    requireData(
      expectedEntityKeys.isEmpty() || entityCounts.keys == expectedEntityKeys,
      "sidecar_entity_index_mismatch",
    )
    return FileSummary(count, entityCounts)
  }

  private inline fun <T> parse(reason: String, block: () -> T): T =
    try {
      block()
    } catch (_: InvalidProtocolBufferException) {
      throw LabeledImpressionDataException(reason)
    }

  private fun requireData(condition: Boolean, reason: String, field: String? = null) {
    if (!condition) throw LabeledImpressionDataException(reason, field)
  }
}
