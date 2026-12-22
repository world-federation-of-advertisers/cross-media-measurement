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

package org.wfanet.measurement.edpaggregator.dataavailability

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig.ExternalLabeledValidation
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig.ExternalLabeledValidation.ModelBinding
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfigs
import org.wfanet.measurement.internal.edpaggregator.LabeledUploadValidation
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

@RunWith(JUnit4::class)
class ExternalLabeledUploadValidationTest {
  private val source = InMemoryStorageClient()
  private val passStore = InMemoryStorageClient()
  private val binding =
    ModelBinding.newBuilder()
      .setPopulationSpecUri("gs://config/spec")
      .setPopulationSpecGeneration(3)
      .setEventDescriptorUri("gs://config/descriptor")
      .setEventDescriptorGeneration(4)
      .setEventType("test.Event")
      .setEventTemplateVersion(2)
      .build()

  private fun guard(modelBinding: ModelBinding = binding) =
    ExternalLabeledUploadValidation(
      "dataProviders/provider",
      passStore,
      "passes",
      mapOf(MODEL to modelBinding),
    )

  @Test
  fun `refreshing a sidecar-referenced object outside the date folder invalidates proof`() =
    runBlocking {
      val file = "separate/data.recordio"
      source.writeBlob(file, ByteString.copyFromUtf8("first generation"))
      source.writeBlob(
        "uploads/model-line/line/2027-03-15/metadata.binpb",
        ByteString.copyFromUtf8("sidecar"),
      )
      val marker = source.writeBlob(MARKER, ByteString.EMPTY)
      val snapshot = ExternalLabeledUploadSnapshot.capture(source, MARKER, 1L, marker.createTime)
      checkNotNull(snapshot.getReferencedBlob(file))
      val guard = guard()
      assertFailsWith<UnvalidatedExternalLabeledUploadException> {
        guard.requireValidated(MARKER_URI, snapshot)
      }
      guard.recordPass(MARKER_URI, snapshot)
      guard.requireValidated(MARKER_URI, snapshot)
      source.writeBlob(file, ByteString.copyFromUtf8("second generation"))
      assertThat(guard.isValidated(MARKER_URI, marker, source)).isFalse()
    }

  @Test
  fun `explicit empty pass is immutable and scoped to marker and model revisions`() = runBlocking {
    val first = source.writeBlob(MARKER, ByteString.EMPTY)
    val snapshot = ExternalLabeledUploadSnapshot.capture(source, MARKER, 1L, first.createTime)
    val guard = guard()
    guard.recordPass(MARKER_URI, snapshot)
    guard.recordPass(MARKER_URI, snapshot)
    assertThat(passStore.contents).hasSize(1)
    guard.requireValidated(MARKER_URI, snapshot)
    val original = guard.requireCurrentPass(MARKER_URI, first, source)
    val changedModel = guard(binding.toBuilder().setEventTemplateVersion(3).build())
    val mismatched =
      assertFailsWith<UnvalidatedExternalLabeledUploadException> {
        changedModel.requireCurrentPass(MARKER_URI, first, source)
      }
    assertThat(mismatched).hasMessageThat().contains("current model revision")
    assertThat(changedModel.getResult(MARKER_URI, snapshot)).isNull()

    changedModel.recordPass(MARKER_URI, snapshot)
    changedModel.recordPass(MARKER_URI, snapshot)
    val revised = changedModel.requireCurrentPass(MARKER_URI, first, source)
    assertThat(revised.markerGeneration).isEqualTo(original.markerGeneration)
    assertThat(revised.modelBinding).isNotEqualTo(original.modelBinding)
    assertThat(guard.requireCurrentPass(MARKER_URI, first, source)).isEqualTo(original)
    assertThat(passStore.contents).hasSize(2)

    val second = source.writeBlob(MARKER, ByteString.EMPTY)
    val newSnapshot = ExternalLabeledUploadSnapshot.capture(source, MARKER, 2L, second.createTime)
    assertThat(changedModel.isValidated(MARKER_URI, newSnapshot)).isFalse()
    changedModel.recordPass(MARKER_URI, newSnapshot)
    changedModel.requireValidated(MARKER_URI, newSnapshot)
    assertThat(guard.isValidated(MARKER_URI, second, source)).isFalse()
    assertThat(passStore.contents).hasSize(3)
  }

  @Test
  fun `durable rejection is reusable and is not valid for data availability`(): Unit = runBlocking {
    val marker = source.writeBlob(MARKER, ByteString.EMPTY)
    val snapshot = ExternalLabeledUploadSnapshot.capture(source, MARKER, 1, marker.createTime)
    val validator = guard()
    validator.recordRejection(MARKER_URI, snapshot, "population_attribute_mismatch", "common.age")
    val rejection = validator.getResult(MARKER_URI, snapshot)
    assertThat(rejection?.outcome).isEqualTo(LabeledUploadValidation.Outcome.REJECTED)
    assertThat(rejection?.rejectionReason).isEqualTo("population_attribute_mismatch")
    assertThat(rejection?.rejectionField).isEqualTo("common.age")
    assertThat(validator.isValidated(MARKER_URI, snapshot)).isFalse()
    assertFailsWith<UnvalidatedExternalLabeledUploadException> {
      validator.recordPass(MARKER_URI, snapshot)
    }
  }

  @Test
  fun `model manifest supplies the configured artifact pair and Kingdom version`() = runBlocking {
    val manifest =
      """{"modelBindings":{"$MODEL":{
      "populationSpecUri":"gs://config/spec",
      "eventDescriptorUri":"gs://config/descriptor",
      "eventType":"test.Event"
    }}}"""
    passStore.writeBlob("models.json", ByteString.copyFromUtf8(manifest))
    passStore.writeBlob("descriptor", ByteString.EMPTY)
    passStore.writeBlob("spec", ByteString.EMPTY)
    passStore.writeBlob("spec", ByteString.EMPTY)
    val config =
      DataAvailabilitySyncConfig.newBuilder()
        .setDataProvider("dataProviders/provider")
        .setExternalLabeledValidation(
          ExternalLabeledValidation.newBuilder()
            .setProofPrefixUri("gs://config/passes")
            .setModelBindingsBlobUri("gs://config/models.json")
        )
        .build()
    val policy =
      checkNotNull(
        ExternalLabeledUploadValidation.fromConfig(config, { passStore }) {
          assertThat(it).isEqualTo(MODEL)
          5
        }
      )
    val resolved = policy.modelBinding(MODEL)
    assertThat(resolved.populationSpecUri).isEqualTo("gs://config/spec")
    assertThat(resolved.eventDescriptorUri).isEqualTo("gs://config/descriptor")
    assertThat(resolved.eventType).isEqualTo("test.Event")
    assertThat(resolved.populationSpecGeneration).isEqualTo(2L)
    assertThat(resolved.eventDescriptorGeneration).isEqualTo(1L)
    assertThat(resolved.eventTemplateVersion).isEqualTo(5)
  }

  @Test
  fun `stale local operator config cannot opt out of the active policy or redirect routing`():
    Unit = runBlocking {
    val local =
      DataAvailabilitySyncConfig.newBuilder()
        .setDataProvider("dataProviders/provider")
        .setEdpImpressionPath("old")
        .setVidLabeledImpressionPath("external")
        .setCmmsConnection(
          DataAvailabilitySyncConfig.getDefaultInstance()
            .cmmsConnection
            .toBuilder()
            .setCertFilePath("/mount/operator-cert")
        )
        .build()
    val enrolled =
      local
        .toBuilder()
        .setEdpImpressionPath("external")
        .setVidLabeledImpressionPath("managed")
        .clearCmmsConnection()
        .setExternalLabeledValidation(
          ExternalLabeledValidation.newBuilder()
            .setProofPrefixUri("gs://config/passes")
            .setModelBindingsBlobUri("gs://config/models.json")
        )
        .build()
    val unenrolled =
      enrolled
        .toBuilder()
        .setDataProvider("dataProviders/another")
        .clearExternalLabeledValidation()
        .build()
    passStore.writeBlob(
      "data-availability-sync-config.textproto",
      ByteString.copyFromUtf8(
        DataAvailabilitySyncConfigs.newBuilder()
          .addConfigs(enrolled)
          .addConfigs(unenrolled)
          .build()
          .toString()
      ),
    )
    suspend fun resolve(config: DataAvailabilitySyncConfig) =
      ExternalLabeledUploadValidation.loadDeployedOperatorConfig(config, "gs://config") {
        passStore
      }
    val resolved = resolve(local)
    assertThat(resolved)
      .isEqualTo(enrolled.toBuilder().setCmmsConnection(local.cmmsConnection).build())
    assertThat(
        resolve(local.toBuilder().setDataProvider(unenrolled.dataProvider).build())
          .hasExternalLabeledValidation()
      )
      .isFalse()
    assertFailsWith<IllegalStateException> {
      resolve(local.toBuilder().setDataProvider("dataProviders/missing").build())
    }
  }

  private companion object {
    const val MODEL = "modelProviders/provider/modelSuites/suite/modelLines/line"
    const val MARKER = "uploads/model-line/line/2027-03-15/done"
    const val MARKER_URI = "gs://source/$MARKER"
  }
}
