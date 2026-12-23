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

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.ByteString
import com.google.protobuf.DescriptorProtos.DescriptorProto
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto
import com.google.protobuf.DescriptorProtos.EnumValueDescriptorProto
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto
import com.google.protobuf.Descriptors
import com.google.protobuf.Duration
import com.google.protobuf.DynamicMessage
import com.google.protobuf.Timestamp
import com.google.type.Interval
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.EventAnnotationsProto
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.event_templates.testing.VersionedCommon
import org.wfanet.measurement.api.v2alpha.event_templates.testing.VersionedEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.market.v1.Common
import org.wfanet.measurement.api.v2alpha.event_templates.testing.market.v1.Edp1
import org.wfanet.measurement.api.v2alpha.event_templates.testing.market.v1.MarketEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.Common as TestCommon
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.Video
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.EntityKeyGroup
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression

@RunWith(JUnit4::class)
class LabeledImpressionFileValidatorTest {
  @Test
  fun `strict reader rejects a truncated last record even after a complete record`() = runBlocking {
    val file = flowOf(bytes("3\na"), bytes("bc12\nshort"))
    val error =
      assertFailsWith<LabeledImpressionDataException> {
        LabeledImpressionFileValidator.readRecords(file).toList()
      }
    assertThat(error.reason).isEqualTo("truncated_record")
  }

  @Test
  fun `strict reader rejects a trailing header without a delimiter`() = runBlocking {
    val file = flowOf(bytes("2\n"), bytes("ok1"))
    val error =
      assertFailsWith<LabeledImpressionDataException> {
        LabeledImpressionFileValidator.readRecords(file).toList()
      }
    assertThat(error.reason).isEqualTo("truncated_record")
  }

  @Test
  fun `records cross arbitrary chunk boundaries`() = runBlocking {
    val file = flowOf(bytes("1"), bytes("0\nab"), bytes("cdefghij1\nz"))
    assertThat(LabeledImpressionFileValidator.readRecords(file).toList())
      .containsExactly(bytes("abcdefghij"), bytes("z"))
      .inOrder()
  }

  @Test
  fun `active demographic mismatch rejects even when retired demographic is ignored`() =
    runBlocking {
      val spec =
        PopulationSpec.newBuilder()
          .addSubpopulations(
            PopulationSpec.SubPopulation.newBuilder()
              .addVidRanges(
                PopulationSpec.VidRange.newBuilder().setStartVid(1).setEndVidInclusive(9)
              )
              .addAttributes(ProtoAny.pack(template()))
          )
          .build()
      val model = LabeledImpressionFileValidator.Model(VersionedEvent.getDescriptor(), spec, 3)
      val details =
        BlobDetails.newBuilder()
          .setInterval(
            Interval.newBuilder()
              .setStartTime(Timestamp.getDefaultInstance())
              .setEndTime(Timestamp.newBuilder().setSeconds(2))
          )
          .setEventGroupReferenceId("legacy-id")
          .build()
      val record =
        LabeledImpression.newBuilder()
          .setEventTime(Timestamp.newBuilder().setSeconds(1))
          .setEventGroupReferenceId("legacy-id")
          .setVid(3)
      val valid =
        record
          .setEvent(
            event(template().toBuilder().setRetired(VersionedCommon.Segment.SEGMENT_B).build())
          )
          .build()
      assertThat(
          LabeledImpressionFileValidator.validateRecords(
              flowOf(valid.toByteString()),
              details,
              emptySet(),
              model,
            )
            .impressionCount
        )
        .isEqualTo(1)
      val wrong =
        record
          .setEvent(
            event(template().toBuilder().setLater(VersionedCommon.Segment.SEGMENT_A).build())
          )
          .build()
      val error =
        assertFailsWith<LabeledImpressionDataException> {
          LabeledImpressionFileValidator.validateRecords(
            flowOf(wrong.toByteString()),
            details,
            emptySet(),
            model,
          )
        }
      assertThat(error.reason).isEqualTo("population_attribute_mismatch")
      assertThat(error.field).isEqualTo("versioned_common.later")
    }

  @Test
  fun `strict metadata rejects a duplicate index entry instead of silently deduplicating it`() {
    val group = EntityKeyGroup.newBuilder().setEntityType("creative").addEntityIds("c1").build()
    val sidecar =
      BlobDetails.newBuilder()
        .setBlobUri("gs://bucket/records")
        .setModelLine("modelProviders/provider/modelSuites/suite/modelLines/line")
        .setEncryptedDek(EncryptedDek.getDefaultInstance())
        .setInterval(
          Interval.newBuilder()
            .setStartTime(Timestamp.getDefaultInstance())
            .setEndTime(Timestamp.newBuilder().setSeconds(1))
        )
        .addEntityKeys(group)
    assertThat(LabeledImpressionFileValidator.validateMetadata(sidecar.build(), strict = true))
      .containsExactly(LabeledImpressionFileValidator.EntityKey("creative", "c1"))
    val duplicate =
      sidecar.clearEntityKeys().addEntityKeys(group.toBuilder().addEntityIds("c1")).build()
    val error =
      assertFailsWith<LabeledImpressionDataException> {
        LabeledImpressionFileValidator.validateMetadata(duplicate, strict = true)
      }
    assertThat(error.reason).isEqualTo("duplicate_sidecar_entity_id")
  }

  @Test
  fun `optional nested template can be absent but rejects unknown placement when present`() {
    val common =
      Common.newBuilder()
        .setSex(Common.Sex.MALE)
        .setAgeGroup(Common.AgeGroup.YEARS_16_TO_34)
        .build()
    val spec =
      PopulationSpec.newBuilder()
        .addSubpopulations(
          PopulationSpec.SubPopulation.newBuilder()
            .addVidRanges(PopulationSpec.VidRange.newBuilder().setStartVid(1).setEndVidInclusive(2))
            .addAttributes(ProtoAny.pack(common))
        )
        .build()
    val model = LabeledImpressionFileValidator.Model(MarketEvent.getDescriptor(), spec, 1)
    val event = MarketEvent.newBuilder().setCommon(common)
    val impression = LabeledImpression.newBuilder().setVid(1)
    model.validate(impression.setEvent(ProtoAny.pack(event.build())).build())
    event.setCommon(common.toBuilder().setEdp1(Edp1.newBuilder().setPlacement(Edp1.Placement.FEED)))
    model.validate(impression.setEvent(ProtoAny.pack(event.build())).build())
    event.setCommon(common.toBuilder().setEdp1(Edp1.newBuilder().setPlacementValue(999)))
    val error =
      assertFailsWith<LabeledImpressionDataException> {
        model.validate(impression.setEvent(ProtoAny.pack(event.build())).build())
      }
    assertThat(error.reason).isEqualTo("invalid_event_enum")
    assertThat(error.field).isEqualTo("common.edp1.placement")
  }

  @Test
  fun `legacy-only sidecar requires its reference on every record`(): Unit = runBlocking {
    val details =
      BlobDetails.newBuilder()
        .setEventGroupReferenceId("expected")
        .setInterval(
          Interval.newBuilder()
            .setStartTime(Timestamp.getDefaultInstance())
            .setEndTime(Timestamp.newBuilder().setSeconds(2))
        )
        .build()
    val impression =
      LabeledImpression.newBuilder()
        .setVid(1)
        .setEventTime(Timestamp.newBuilder().setSeconds(1))
        .setEvent(event(template()))
    for (reference in listOf("", "another")) {
      val error =
        assertFailsWith<LabeledImpressionDataException> {
          LabeledImpressionFileValidator.validateRecords(
            flowOf(impression.setEventGroupReferenceId(reference).build().toByteString()),
            details,
            emptySet(),
            LabeledImpressionFileValidator.Model(
              VersionedEvent.getDescriptor(),
              PopulationSpec.newBuilder()
                .addSubpopulations(
                  PopulationSpec.SubPopulation.newBuilder()
                    .addVidRanges(
                      PopulationSpec.VidRange.newBuilder().setStartVid(1).setEndVidInclusive(2)
                    )
                    .addAttributes(ProtoAny.pack(template()))
                )
                .build(),
              3,
            ),
          )
        }
      assertThat(error.reason).isEqualTo("impression_identity_mismatch")
    }
  }

  @Test
  fun `present optional duration must be in the protobuf value domain`() {
    val common =
      TestCommon.newBuilder()
        .setGender(TestCommon.Gender.FEMALE)
        .setAgeGroup(TestCommon.AgeGroup.YEARS_18_TO_34)
        .setUsState(TestCommon.UsState.CALIFORNIA)
        .build()
    val spec =
      PopulationSpec.newBuilder()
        .addSubpopulations(
          PopulationSpec.SubPopulation.newBuilder()
            .addVidRanges(PopulationSpec.VidRange.newBuilder().setStartVid(1).setEndVidInclusive(2))
            .addAttributes(ProtoAny.pack(common))
        )
        .build()
    val model = LabeledImpressionFileValidator.Model(TestEvent.getDescriptor(), spec, 1)
    val event = TestEvent.newBuilder().setCommon(common).setVideo(Video.getDefaultInstance())
    val impression = LabeledImpression.newBuilder().setVid(1)
    model.validate(impression.setEvent(ProtoAny.pack(event.build())).build())
    event.setVideo(
      Video.newBuilder().setCompletedDuration(Duration.newBuilder().setNanos(1000000000))
    )
    val error =
      assertFailsWith<LabeledImpressionDataException> {
        model.validate(impression.setEvent(ProtoAny.pack(event.build())).build())
      }
    assertThat(error.reason).isEqualTo("invalid_event_duration")
    assertThat(error.field).isEqualTo("video.completed_duration")
  }

  @Test
  fun `strict validation authenticates every selector and record boundary`(): Unit = runBlocking {
    val model =
      LabeledImpressionFileValidator.Model(
        VersionedEvent.getDescriptor(),
        PopulationSpec.newBuilder()
          .addSubpopulations(
            PopulationSpec.SubPopulation.newBuilder()
              .addVidRanges(
                PopulationSpec.VidRange.newBuilder().setStartVid(1).setEndVidInclusive(2)
              )
              .addAttributes(ProtoAny.pack(template()))
          )
          .build(),
        3,
      )
    val start = Timestamp.newBuilder().setSeconds(1).build()
    val end = Timestamp.newBuilder().setSeconds(2).build()
    val details =
      BlobDetails.newBuilder()
        .setEventGroupReferenceId("legacy")
        .setInterval(Interval.newBuilder().setStartTime(start).setEndTime(end))
        .build()
    val entity =
      LabeledImpression.EntityKey.newBuilder().setEntityType("campaign").setEntityId("a").build()
    val keys = setOf(LabeledImpressionFileValidator.EntityKey("campaign", "a"))
    val record =
      LabeledImpression.newBuilder()
        .setVid(1)
        .setEventTime(start)
        .setEvent(event(template()))
        .setEventGroupReferenceId("legacy")
        .addEntityKeys(entity)
        .build()
    suspend fun validate(
      impression: LabeledImpression,
      sidecar: BlobDetails = details,
      expectedKeys: Set<LabeledImpressionFileValidator.EntityKey> = keys,
    ) =
      LabeledImpressionFileValidator.validateRecords(
        flowOf(impression.toByteString()),
        sidecar,
        expectedKeys,
        model,
      )

    assertThat(validate(record).impressionCount).isEqualTo(1)
    val indexedRecord = record.toBuilder().clearEventGroupReferenceId().build()
    assertThat(validate(indexedRecord).impressionCount).isEqualTo(1)
    assertThat(
        validate(indexedRecord, details.toBuilder().clearEventGroupReferenceId().build())
          .impressionCount
      )
      .isEqualTo(1)
    val eventType = VersionedEvent.getDescriptor().fullName
    val customTypeUrl = record.event.toBuilder().setTypeUrl("example.org/$eventType")
    assertThat(validate(record.toBuilder().setEvent(customTypeUrl).build()).impressionCount)
      .isEqualTo(1)
    val failures =
      listOf(
        record.toBuilder().setEventGroupReferenceId("other").build() to
          "impression_identity_mismatch",
        record.toBuilder().setEvent(record.event.toBuilder().setTypeUrl(eventType)).build() to
          "wrong_event_type",
        record.toBuilder().setVid(0).build() to "invalid_vid",
        record.toBuilder().setVid(3).build() to "vid_outside_population",
        record.toBuilder().setEventTime(Timestamp.getDefaultInstance()).build() to
          "event_time_outside_interval",
        record.toBuilder().setEventTime(end).build() to "event_time_outside_interval",
        record.toBuilder().setEvent(ProtoAny.pack(TestEvent.getDefaultInstance())).build() to
          "wrong_event_type",
        record
          .toBuilder()
          .setEvent(record.event.toBuilder().setValue(ByteString.copyFrom(byteArrayOf(10, 7))))
          .build() to "invalid_event",
      )
    for ((impression, reason) in failures) {
      val error = assertFailsWith<LabeledImpressionDataException> { validate(impression) }
      assertThat(error.reason).isEqualTo(reason)
    }
    val unindexed = record.toBuilder().addEntityKeys(entity.toBuilder().setEntityId("b")).build()
    assertFailsWith<LabeledImpressionDataException> { validate(unindexed) }
    assertFailsWith<LabeledImpressionDataException> {
      validate(
        record,
        expectedKeys = keys + LabeledImpressionFileValidator.EntityKey("campaign", "b"),
      )
    }
  }

  @Test
  fun `model version retires legacy age and requires new population fields only when active`() {
    // Mirror the Aquila version transitions without depending on another repository at test time.
    val source = VersionedCommon.getDescriptor().file
    val template = VersionedCommon.getDescriptor().toProto()
    val field = template.getField(0)
    val annotation = field.options.getExtension(EventAnnotationsProto.templateField)
    val fields =
      listOf(
        Triple("age_group", 2, 5),
        Triple("age_group_v2", 5, 0),
        Triple("us_state", 6, 0),
        Triple("parental_status", 6, 0),
      )
    val updated = template.toBuilder().clearField()
    for ((index, version) in fields.withIndex()) {
      val (name, added, removed) = version
      val options =
        field.options
          .toBuilder()
          .setExtension(
            EventAnnotationsProto.templateField,
            annotation.toBuilder().setVersionAdded(added).setVersionRemoved(removed).build(),
          )
      updated.addField(field.toBuilder().setName(name).setNumber(index + 1).setOptions(options))
    }
    val descriptor =
      Descriptors.FileDescriptor.buildFrom(
          source
            .toProto()
            .toBuilder()
            .setMessageType(0, updated)
            .setMessageType(
              1,
              VersionedEvent.getDescriptor()
                .toProto()
                .toBuilder()
                .setOptions(
                  VersionedEvent.getDescriptor()
                    .options
                    .toBuilder()
                    .setExtension(
                      EventAnnotationsProto.event,
                      VersionedEvent.getDescriptor()
                        .options
                        .getExtension(EventAnnotationsProto.event)
                        .toBuilder()
                        .setCurrentVersion(6)
                        .build(),
                    )
                ),
            )
            .build(),
          source.dependencies.toTypedArray(),
        )
        .findMessageTypeByName("VersionedEvent")
    val commonField = descriptor.findFieldByName("versioned_common")
    fun common(vararg names: String, value: Int = 1): DynamicMessage {
      val type = commonField.messageType
      val builder = DynamicMessage.newBuilder(type)
      for (name in names) {
        val attribute = type.findFieldByName(name)
        builder.setField(attribute, attribute.enumType.findValueByNumber(value))
      }
      return builder.build()
    }
    fun verify(version: Int, expected: List<String>, actual: DynamicMessage) {
      val spec =
        PopulationSpec.newBuilder()
          .addSubpopulations(
            PopulationSpec.SubPopulation.newBuilder()
              .addVidRanges(
                PopulationSpec.VidRange.newBuilder().setStartVid(1).setEndVidInclusive(1)
              )
              .addAttributes(ProtoAny.pack(common(*expected.toTypedArray())))
          )
          .build()
      LabeledImpressionFileValidator.Model(descriptor, spec, version)
        .validate(
          LabeledImpression.newBuilder()
            .setVid(1)
            .setEvent(
              ProtoAny.pack(
                DynamicMessage.newBuilder(descriptor).setField(commonField, actual).build()
              )
            )
            .build()
        )
    }
    verify(4, listOf("age_group"), common("age_group"))
    val v5 = listOf("age_group_v2")
    verify(5, v5, common("age_group_v2"))
    val v6 = listOf("age_group_v2", "us_state", "parental_status")
    verify(6, v6, common(*v6.toTypedArray()))
    for (name in v6) {
      val attribute = commonField.messageType.findFieldByName(name)
      val missing = common(*v6.filterNot { it == name }.toTypedArray())
      val wrong =
        common(*v6.toTypedArray())
          .toBuilder()
          .setField(attribute, attribute.enumType.findValueByNumber(2))
          .build()
      for (demographics in listOf(missing, wrong)) {
        val failure =
          assertFailsWith<LabeledImpressionDataException> { verify(6, v6, demographics) }
        assertThat(failure.reason).isEqualTo("population_attribute_mismatch")
        assertThat(failure.field).isEqualTo("versioned_common.$name")
      }
    }
  }

  @Test
  fun `Aquila placement and video completion are checked inside optional active templates`() {
    val common = VersionedCommon.getDescriptor()
    val source = common.file
    val packageName = "halo_cmm.aquila.us.eventtemplate.v1"
    fun field(name: String, number: Int, type: FieldDescriptorProto.Type, typeName: String = "") =
      FieldDescriptorProto.newBuilder().setName(name).setNumber(number).setType(type).apply {
        if (typeName.isNotEmpty()) setTypeName(".$packageName.$typeName")
      }

    val placement =
      field("placement", 1, FieldDescriptorProto.Type.TYPE_ENUM, "Meta.Placement")
        .setOptions(
          com.google.protobuf.DescriptorProtos.FieldOptions.newBuilder()
            .setExtension(
              EventAnnotationsProto.templateField,
              common.fields
                .first()
                .options
                .getExtension(EventAnnotationsProto.templateField)
                .toBuilder()
                .setPopulationAttribute(false)
                .setVersionAdded(3)
                .build(),
            )
        )
    fun templateOptions(name: String) =
      common.options
        .toBuilder()
        .setExtension(
          EventAnnotationsProto.eventTemplate,
          common.options
            .getExtension(EventAnnotationsProto.eventTemplate)
            .toBuilder()
            .setName(name)
            .build(),
        )
    val meta =
      DescriptorProto.newBuilder()
        .setOptions(templateOptions("meta"))
        .setName("Meta")
        .addEnumType(
          EnumDescriptorProto.newBuilder()
            .setName("Placement")
            .addValue(
              EnumValueDescriptorProto.newBuilder().setName("PLACEMENT_UNSPECIFIED").setNumber(0)
            )
            .addValue(EnumValueDescriptorProto.newBuilder().setName("FEED").setNumber(1))
        )
        .addField(placement)
    val video = DescriptorProto.newBuilder().setName("Video").setOptions(templateOptions("video"))
    for ((index, percent) in
      listOf(
          "0_percent_plus",
          "25_percent_plus",
          "50_percent_plus",
          "75_percent_plus",
          "100_percent",
        )
        .withIndex()) {
      video.addField(field("completed_${percent}", index + 1, FieldDescriptorProto.Type.TYPE_BOOL))
    }
    val eventOptions = VersionedEvent.getDescriptor().options
    val eventType =
      Descriptors.FileDescriptor.buildFrom(
          source
            .toProto()
            .toBuilder()
            .setPackage(packageName)
            .clearMessageType()
            .addMessageType(
              common
                .toProto()
                .toBuilder()
                .clearField()
                .addAllField(
                  common.toProto().fieldList.map {
                    it
                      .toBuilder()
                      .setTypeName(it.typeName.replace("${source.`package`}.", "$packageName."))
                      .build()
                  }
                )
            )
            .addMessageType(meta)
            .addMessageType(video)
            .addMessageType(
              DescriptorProto.newBuilder()
                .setName("TestEvent")
                .setOptions(eventOptions)
                .addField(
                  field("common", 1, FieldDescriptorProto.Type.TYPE_MESSAGE, "VersionedCommon")
                )
                .addField(field("meta", 2, FieldDescriptorProto.Type.TYPE_MESSAGE, "Meta"))
                .addField(field("video", 3, FieldDescriptorProto.Type.TYPE_MESSAGE, "Video"))
            )
            .build(),
          source.dependencies.toTypedArray(),
        )
        .findMessageTypeByName("TestEvent")
    val commonField = eventType.findFieldByName("common")
    val versionedDemographic =
      template().toBuilder().setRetired(VersionedCommon.Segment.SEGMENT_A).build()
    val demographic =
      DynamicMessage.parseFrom(commonField.messageType, versionedDemographic.toByteString())
    val spec =
      PopulationSpec.newBuilder()
        .addSubpopulations(
          PopulationSpec.SubPopulation.newBuilder()
            .addAttributes(ProtoAny.pack(demographic))
            .addVidRanges(PopulationSpec.VidRange.newBuilder().setStartVid(1).setEndVidInclusive(1))
        )
        .build()
    val event = DynamicMessage.newBuilder(eventType).setField(commonField, demographic)
    fun validate(version: Int) =
      LabeledImpressionFileValidator.Model(eventType, spec, version)
        .validate(
          LabeledImpression.newBuilder().setVid(1).setEvent(ProtoAny.pack(event.build())).build()
        )

    validate(3)
    val metaField = eventType.findFieldByName("meta")
    val metaMessage = DynamicMessage.newBuilder(metaField.messageType)
    event.setField(metaField, metaMessage.build())
    validate(2)
    val missing = assertFailsWith<LabeledImpressionDataException> { validate(3) }
    assertThat(missing.field).isEqualTo("meta.placement")
    val placementField = metaField.messageType.findFieldByName("placement")
    event.setField(
      metaField,
      metaMessage.setField(placementField, placementField.enumType.findValueByNumber(1)).build(),
    )
    validate(3)

    val videoField = eventType.findFieldByName("video")
    val videoMessage = DynamicMessage.newBuilder(videoField.messageType)
    val videoFields = videoField.messageType.fields
    event.setField(videoField, videoMessage.setField(videoFields.last(), true).build())
    val invalid = assertFailsWith<LabeledImpressionDataException> { validate(3) }
    assertThat(invalid.field).isEqualTo("video.completed_100_percent")
    videoFields.forEach { videoMessage.setField(it, true) }
    event.setField(videoField, videoMessage.build())
    validate(3)
  }

  private fun event(template: VersionedCommon): ProtoAny =
    ProtoAny.pack(VersionedEvent.newBuilder().setVersionedCommon(template).build())

  private fun template(): VersionedCommon =
    VersionedCommon.newBuilder()
      .setOriginal(VersionedCommon.Segment.SEGMENT_A)
      .setLater(VersionedCommon.Segment.SEGMENT_B)
      .build()

  private fun bytes(value: String): ByteString = ByteString.copyFromUtf8(value)
}
