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

package org.wfanet.measurement.edpaggregator.vidlabeler

import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import java.io.File
import java.time.Instant
import java.time.LocalDate
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.sync.Semaphore
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.VersionedReportEvent
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.crypto.tink.withEnvelopeEncryption
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.rawimpressions.ParquetUndigestedEvent
import org.wfanet.measurement.edpaggregator.rawimpressions.RawImpressionFileMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.labelerInputFieldMapping
import org.wfanet.measurement.edpaggregator.v1alpha.scalarColumn
import org.wfanet.measurement.edpaggregator.vidlabeler.utils.ActiveWindow
import org.wfanet.measurement.loadtest.dataprovider.LabeledEvent
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.ParquetValue
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.virtualpeople.common.LabelerInput
import org.wfanet.virtualpeople.common.LabelerOutput
import org.wfanet.virtualpeople.common.VirtualPersonActivity

private const val EVENT_DAY_START_MICROS = 1615766400L * 1_000_000
private const val DAY_MICROS = 86_400L * 1_000_000
private const val FIXTURE_IMPRESSION_START_MICROS = EVENT_DAY_START_MICROS + DAY_MICROS / 2
private val EVENT_DESCRIPTOR = VersionedReportEvent.getDescriptor()

/** Runs the production labeling sink with deterministic VID assignment and local output storage. */
suspend fun labelReportEvents(
  modelLine: ModelLine,
  dataProvider: String,
  populationSpec: PopulationSpec,
  outputDirectory: File,
  vids: List<Long>,
  ageField: String,
): List<LabeledEvent<VersionedReportEvent>> {
  AeadConfig.register()
  StreamingAeadConfig.register()
  val kekUri = FakeKmsClient.KEY_URI_PREFIX + "report-test-key"
  val kmsClient =
    FakeKmsClient().apply {
      val keyset = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      setAead(kekUri, keyset.getPrimitive(Aead::class.java))
    }
  check(outputDirectory.resolve("labeled").mkdirs())

  val config =
    VidLabelerParamsKt.modelLineConfig {
      eventTemplateVersion = modelLine.eventTemplateVersion
      labelerInputFieldMapping += labelerInputFieldMapping {
        fieldPath = "event_id.id"
        scalar = scalarColumn { column = "event_id" }
      }
      labelerInputFieldMapping += labelerInputFieldMapping {
        fieldPath = "timestamp_usec"
        scalar = scalarColumn { column = "timestamp_usec" }
      }
      eventTemplateFieldMapping["display.viewable_fraction"] = "viewable_fraction"
      requiredEntityKeyFieldMapping["placement"] = "placement"
    }
  val context =
    ModelLineContext(
      modelLine = modelLine.name,
      activeWindow = ActiveWindow(EVENT_DAY_START_MICROS, EVENT_DAY_START_MICROS + DAY_MICROS),
      assigner =
        object : VidAssigner {
          override fun assign(input: LabelerInput): LabelerOutput =
            LabelerOutput.newBuilder()
              .addPeople(
                VirtualPersonActivity.newBuilder()
                  .setVirtualPersonId(input.timestampUsec - FIXTURE_IMPRESSION_START_MICROS)
              )
              .build()
        },
      config = config,
    )
  val sink =
    PlainVidLabelingSink(
      inputBlobUri = "file:///raw/report-events.parquet",
      modelLineContexts = listOf(context),
      impressionConverter =
        ParquetImpressionConverter(
          EVENT_DESCRIPTOR,
          PopulationAttributeWriter(EVENT_DESCRIPTOR, populationSpec, config.eventTemplateVersion),
        ),
      fileMetadata = RawImpressionFileMetadata(LocalDate.of(2021, 3, 15)),
      encryptKmsClient = kmsClient,
      encryptKekUri = kekUri,
      outputStorageParams =
        VidLabelerParams.StorageParams.newBuilder()
          .setImpressionsBlobPrefix("file:///labeled")
          .build(),
      storageConfig = StorageConfig(rootDirectory = outputDirectory),
      dataProvider = dataProvider,
      metrics = VidLabelerMetrics(),
      encryptionKeySemaphore = Semaphore(1),
    )
  val viewable = ParquetValue.newBuilder().setFloatValue(1.0f).build()
  val placement = ParquetValue.newBuilder().setStringValue("test-placement").build()
  try {
    for (batch in vids.chunked(1_000)) {
      sink.processBatch(
        batch.map { vid ->
          ParquetUndigestedEvent(
            mapOf(
              "timestamp_usec" to
                ParquetValue.newBuilder()
                  .setInt64Value(FIXTURE_IMPRESSION_START_MICROS + vid)
                  .build(),
              "viewable_fraction" to viewable,
              "placement" to placement,
              "event_id" to ParquetValue.newBuilder().setStringValue(vid.toString()).build(),
            )
          )
        }
      )
    }
    sink.commit()
  } finally {
    sink.close()
  }

  val metadata =
    outputDirectory.walkTopDown().single { it.isFile && it.name.endsWith(".metadata.binpb") }
  val details = BlobDetails.parseFrom(metadata.readBytes())
  val parsed = SelectedStorageClient.parseBlobUri(details.blobUri)
  val decrypted =
    SelectedStorageClient(parsed, outputDirectory, null)
      .withEnvelopeEncryption(kmsClient, kekUri, details.encryptedDek.ciphertext)
  val events =
    checkNotNull(MesosRecordIoStorageClient(decrypted).getBlob(parsed.key)).read().toList().map {
      val labeled = LabeledImpression.parseFrom(it)
      val message = labeled.event.unpack(VersionedReportEvent::class.java)
      val legacy = message.common.ageGroup.number
      val replacement = message.common.ageGroupV2.number
      check((legacy != 0) == (ageField == "common.age_group"))
      check((replacement != 0) == (ageField == "common.age_group_v2"))
      LabeledEvent(
        timestamp =
          Instant.ofEpochSecond(labeled.eventTime.seconds, labeled.eventTime.nanos.toLong()),
        vid = labeled.vid,
        message = message,
      )
    }
  assertThat(events.map { it.vid }).containsExactlyElementsIn(vids)

  return events
}
