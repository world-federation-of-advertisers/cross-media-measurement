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

package org.wfanet.measurement.reporting.deploy.v2.common

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.DescriptorProtos.FileDescriptorSet
import com.google.protobuf.Descriptors
import java.io.File
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.api.v2alpha.EventAnnotationsProto
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.VersionedReportEvent
import org.wfanet.measurement.internal.reporting.v2.EventTemplateFieldKt.fieldValue
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResultKt.DimensionKt.grouping
import org.wfanet.measurement.reporting.service.internal.Normalization
import picocli.CommandLine

class CheckGroupingDescriptorCompatibilityTest {
  @get:Rule val temporaryFolder = TemporaryFolder()

  @Test
  fun acceptsHistoricalFingerprintForRetiredField() {
    val legacyGrouping = grouping {
      valueByPath["common.age_group"] = fieldValue { enumValue = "YEARS_18_TO_34" }
    }
    val current = writeDescriptor("current.pb", DESCRIPTOR.file)
    val proposed = writeDescriptor("proposed.pb", DESCRIPTOR.file)
    val keys = writeFingerprint(Normalization.computeFingerprint(4, legacyGrouping))

    assertThat(runCheck(current, proposed, keys)).isEqualTo(0)
  }

  @Test
  fun reportsActualKeysThatBecomeUnreadableWhenFieldMovesToNewerVersion() {
    val replacementGrouping = grouping {
      valueByPath["common.age_group_v2"] = fieldValue { enumValue = "AGE_GROUP_V2_18_TO_20" }
    }
    val current = writeDescriptor("current.pb", DESCRIPTOR.file)
    val proposed = writeDescriptor("proposed.pb", moveReplacementFieldToVersion6())

    assertThat(runCheck(current, proposed, null)).isEqualTo(1)
    assertThat(
        runCheck(
          current,
          proposed,
          writeFingerprint(Normalization.computeFingerprint(5, replacementGrouping)),
        )
      )
      .isEqualTo(1)
    assertThat(
        runCheck(
          current,
          proposed,
          writeFingerprint(Normalization.computeFingerprint(6, replacementGrouping)),
        )
      )
      .isEqualTo(0)
  }

  private fun runCheck(old: File, new: File, keys: File?): Int {
    val args =
      mutableListOf(
        "--event-message-type-url=type.googleapis.com/${DESCRIPTOR.fullName}",
        "--old-descriptor=${old.path}",
        "--new-descriptor=${new.path}",
      )
    if (keys != null) args += "--stored-fingerprints=${keys.path}"
    return CommandLine(CheckGroupingDescriptorCompatibility()).execute(*args.toTypedArray())
  }

  private fun writeFingerprint(key: Long): File =
    temporaryFolder.newFile().apply { writeText("$key\n") }

  private fun writeDescriptor(name: String, root: Descriptors.FileDescriptor): File {
    val files = linkedSetOf<Descriptors.FileDescriptor>()
    fun visit(file: Descriptors.FileDescriptor) {
      if (files.add(file)) file.dependencies.forEach(::visit)
    }
    visit(root)
    val set = FileDescriptorSet.newBuilder().addAllFile(files.map { it.toProto() }).build()
    return temporaryFolder.newFile(name).apply { writeBytes(set.toByteArray()) }
  }

  private fun moveReplacementFieldToVersion6(): Descriptors.FileDescriptor {
    val original = DESCRIPTOR.file
    val file = original.toProto().toBuilder()
    val common = file.messageTypeBuilderList.single { it.name == "VersionedReportCommon" }
    val field = common.fieldBuilderList.single { it.name == "age_group_v2" }
    val annotation = field.options.getExtension(EventAnnotationsProto.templateField)
    field.optionsBuilder.setExtension(
      EventAnnotationsProto.templateField,
      annotation.toBuilder().setVersionAdded(6).build(),
    )
    return Descriptors.FileDescriptor.buildFrom(file.build(), original.dependencies.toTypedArray())
  }

  companion object {
    private val DESCRIPTOR = VersionedReportEvent.getDescriptor()
  }
}
