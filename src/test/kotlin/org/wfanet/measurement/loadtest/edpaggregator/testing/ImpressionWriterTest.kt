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

package org.wfanet.measurement.loadtest.edpaggregator.testing

import com.google.api.client.http.HttpHeaders
import com.google.api.client.http.HttpResponseException
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.protobuf.ByteString
import java.io.File
import java.security.GeneralSecurityException
import java.time.LocalDate
import java.time.ZoneId
import java.util.concurrent.CopyOnWriteArrayList
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlin.test.assertFailsWith
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.crypto.tink.withEnvelopeEncryption
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpressionKt.entityKey
import org.wfanet.measurement.edpaggregator.v1alpha.entityKeyGroup
import org.wfanet.measurement.loadtest.dataprovider.EntityKey
import org.wfanet.measurement.loadtest.dataprovider.EntityKeyedLabeledEventDateShard
import org.wfanet.measurement.loadtest.dataprovider.EntityKeysWithLabeledEvents
import org.wfanet.measurement.loadtest.dataprovider.LabeledEvent
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient

@RunWith(JUnit4::class)
class ImpressionWriterTest {

  @Rule @JvmField val tempFolder = TemporaryFolder()

  @Test
  fun `writeLabeledImpressionData writes labeled impressions by date`() {
    val modelLineName = "modelProviders/provider1/modelSuites/suite1/modelLines/some-model-line"
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "key1"
    val kmsClient = run {
      val client = FakeKmsClient()
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      client.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      client
    }
    tempFolder.root.resolve("some-impression-bucket").mkdirs()
    tempFolder.root.resolve("some-metadata-bucket").mkdirs()
    val impressionWriter =
      ImpressionsWriter(
        "some-event-group-path",
        "some-event-group-path",
        kekUri,
        kmsClient,
        "some-impression-bucket",
        "some-metadata-bucket",
        tempFolder.root,
        "file:///",
        includeEventGroupReferenceIdInImpressions = false,
        outputLogMode = OutputLogMode.DETAILED,
      )
    val events: Sequence<EntityKeyedLabeledEventDateShard<TestEvent>> =
      sequenceOf(
        EntityKeyedLabeledEventDateShard(
          LocalDate.parse("2020-01-01"),
          sequenceOf(
            EntityKeysWithLabeledEvents(
              entityKeys = emptyList(),
              labeledEvents =
                sequenceOf(
                  LabeledEvent(
                    vid = 1,
                    message = TestEvent.getDefaultInstance(),
                    timestamp =
                      LocalDate.parse("2020-01-01").atStartOfDay(ZoneId.of("UTC")).toInstant(),
                  ),
                  LabeledEvent(
                    vid = 1,
                    message = TestEvent.getDefaultInstance(),
                    timestamp =
                      LocalDate.parse("2020-01-01").atStartOfDay(ZoneId.of("UTC")).toInstant(),
                  ),
                  LabeledEvent(
                    vid = 1,
                    message = TestEvent.getDefaultInstance(),
                    timestamp =
                      LocalDate.parse("2020-01-01").atStartOfDay(ZoneId.of("UTC")).toInstant(),
                  ),
                ),
            )
          ),
        ),
        EntityKeyedLabeledEventDateShard(
          LocalDate.parse("2020-01-02"),
          sequenceOf(
            EntityKeysWithLabeledEvents(
              entityKeys = emptyList(),
              labeledEvents =
                sequenceOf(
                  LabeledEvent(
                    vid = 1,
                    message = TestEvent.getDefaultInstance(),
                    timestamp =
                      LocalDate.parse("2020-01-02").atStartOfDay(ZoneId.of("UTC")).toInstant(),
                  ),
                  LabeledEvent(
                    vid = 1,
                    message = TestEvent.getDefaultInstance(),
                    timestamp =
                      LocalDate.parse("2020-01-02").atStartOfDay(ZoneId.of("UTC")).toInstant(),
                  ),
                  LabeledEvent(
                    vid = 1,
                    message = TestEvent.getDefaultInstance(),
                    timestamp =
                      LocalDate.parse("2020-01-02").atStartOfDay(ZoneId.of("UTC")).toInstant(),
                  ),
                ),
            )
          ),
        ),
      )
    runBlocking {
      impressionWriter.writeLabeledImpressionData(events, modelLineName, "edp/edp-test")
    }
    val storageClient = FileSystemStorageClient(tempFolder.root)
    runBlocking {
      listOf("2020-01-01", "2020-01-02").forEach { date ->
        val blobDetails =
          BlobDetails.parseFrom(
            storageClient
              .getBlob(
                "some-metadata-bucket/edp/edp-test/ds/$date/some-event-group-path/metadata.binpb"
              )!!
              .read()
              .flatten()
          )
        assertThat(blobDetails.blobUri)
          .isEqualTo(
            "file:///some-impression-bucket/edp/edp-test/ds/$date/some-event-group-path/impressions"
          )
        assertThat(blobDetails.modelLine).isEqualTo(modelLineName)
        val encryptedDek = blobDetails.encryptedDek
        assertThat(encryptedDek.kekUri).isEqualTo(kekUri)
        val serializedEncryptionKey = encryptedDek.ciphertext

        val selectedStorageClient = SelectedStorageClient(blobDetails.blobUri, tempFolder.root)
        val decryptionClient =
          selectedStorageClient.withEnvelopeEncryption(kmsClient, kekUri, serializedEncryptionKey)
        val impressions =
          MesosRecordIoStorageClient(decryptionClient)
            .getBlob("edp/edp-test/ds/$date/some-event-group-path/impressions")!!
            .read()
            .toList()
        assertThat(impressions.size).isEqualTo(3)
        impressions.forEach { it: ByteString ->
          val event = LabeledImpression.parseFrom(it)
          assertThat(event.vid).isEqualTo(1)
          assertThat(event.event.unpack(TestEvent::class.java))
            .isEqualTo(TestEvent.getDefaultInstance())
          assertThat(event.eventTime)
            .isEqualTo(
              LocalDate.parse(date).atStartOfDay(ZoneId.of("UTC")).toInstant().toProtoTime()
            )
        }
      }
    }
  }

  @Test
  fun `writeLabeledImpressionData requires model line resource name`() {
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "key1"
    val kmsClient = run {
      val client = FakeKmsClient()
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      client.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      client
    }
    val impressionWriter =
      ImpressionsWriter(
        "some-event-group-path",
        "some-event-group-path",
        kekUri,
        kmsClient,
        "some-impression-bucket",
        "some-metadata-bucket",
        tempFolder.root,
        "file:///",
        includeEventGroupReferenceIdInImpressions = false,
        outputLogMode = OutputLogMode.DETAILED,
      )
    val events =
      sequenceOf(
        EntityKeyedLabeledEventDateShard(
          LocalDate.parse("2020-01-01"),
          sequenceOf(
            EntityKeysWithLabeledEvents(
              entityKeys = emptyList(),
              labeledEvents =
                sequenceOf(
                  LabeledEvent(
                    vid = 1,
                    message = TestEvent.getDefaultInstance(),
                    timestamp =
                      LocalDate.parse("2020-01-01").atStartOfDay(ZoneId.of("UTC")).toInstant(),
                  )
                ),
            )
          ),
        )
      )

    assertFailsWith<IllegalArgumentException> {
      runBlocking {
        impressionWriter.writeLabeledImpressionData(events, "some-model-line", "edp/edp-test")
      }
    }
  }

  @Test
  fun `writeLabeledImpressionData with flatOutputBasePath writes to flat layout`() {
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "key1"
    val kmsClient = run {
      val client = FakeKmsClient()
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      client.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      client
    }
    val bucket = "flat-bucket"
    tempFolder.root.resolve(bucket).mkdirs()
    val impressionWriter =
      ImpressionsWriter(
        "some-event-group-ref",
        "some-event-group-path",
        kekUri,
        kmsClient,
        bucket,
        bucket,
        tempFolder.root,
        "file:///",
        includeEventGroupReferenceIdInImpressions = false,
        outputLogMode = OutputLogMode.DETAILED,
      )
    val events: Sequence<EntityKeyedLabeledEventDateShard<TestEvent>> =
      sequenceOf(
        EntityKeyedLabeledEventDateShard(
          LocalDate.parse("2020-01-01"),
          sequenceOf(
            EntityKeysWithLabeledEvents(
              entityKeys = emptyList(),
              labeledEvents =
                sequenceOf(
                  LabeledEvent(
                    vid = 1,
                    message = TestEvent.getDefaultInstance(),
                    timestamp =
                      LocalDate.parse("2020-01-01").atStartOfDay(ZoneId.of("UTC")).toInstant(),
                  ),
                  LabeledEvent(
                    vid = 2,
                    message = TestEvent.getDefaultInstance(),
                    timestamp =
                      LocalDate.parse("2020-01-01").atStartOfDay(ZoneId.of("UTC")).toInstant(),
                  ),
                ),
            )
          ),
        ),
        EntityKeyedLabeledEventDateShard(
          LocalDate.parse("2020-01-02"),
          sequenceOf(
            EntityKeysWithLabeledEvents(
              entityKeys = emptyList(),
              labeledEvents =
                sequenceOf(
                  LabeledEvent(
                    vid = 3,
                    message = TestEvent.getDefaultInstance(),
                    timestamp =
                      LocalDate.parse("2020-01-02").atStartOfDay(ZoneId.of("UTC")).toInstant(),
                  )
                ),
            )
          ),
        ),
      )

    val modelLineName = "modelProviders/provider1/modelSuites/suite1/modelLines/some-model-line"
    val flatBase = "my/flat/base"
    runBlocking {
      impressionWriter.writeLabeledImpressionData(
        events,
        modelLineName,
        flatOutputBasePath = flatBase,
      )
    }

    val storageClient = FileSystemStorageClient(tempFolder.root)
    runBlocking {
      listOf("2020-01-01" to 2, "2020-01-02" to 1).forEach { (date, expectedCount) ->
        val metadataKey = "$bucket/$flatBase/$date/metadata.binpb"
        val blobDetails =
          BlobDetails.parseFrom(storageClient.getBlob(metadataKey)!!.read().flatten())

        assertThat(blobDetails.blobUri).isEqualTo("file:///$bucket/$flatBase/$date/impressions")

        val encryptedDek = blobDetails.encryptedDek
        assertThat(encryptedDek.kekUri).isEqualTo(kekUri)

        val selectedStorageClient = SelectedStorageClient(blobDetails.blobUri, tempFolder.root)
        val decryptionClient =
          selectedStorageClient.withEnvelopeEncryption(kmsClient, kekUri, encryptedDek.ciphertext)
        val impressions =
          MesosRecordIoStorageClient(decryptionClient)
            .getBlob("$flatBase/$date/impressions")!!
            .read()
            .toList()
        assertThat(impressions).hasSize(expectedCount)
        impressions.forEach { bytes: ByteString ->
          val event = LabeledImpression.parseFrom(bytes)
          assertThat(event.event.unpack(TestEvent::class.java))
            .isEqualTo(TestEvent.getDefaultInstance())
          assertThat(event.eventTime)
            .isEqualTo(
              LocalDate.parse(date).atStartOfDay(ZoneId.of("UTC")).toInstant().toProtoTime()
            )
        }
      }
    }
  }

  @Test
  fun `writeLabeledImpressionData stamps per-group EntityKeys within a single blob`() {
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "key1"
    val kmsClient = run {
      val client = FakeKmsClient()
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      client.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      client
    }
    tempFolder.root.resolve("multi-impression-bucket").mkdirs()
    tempFolder.root.resolve("multi-metadata-bucket").mkdirs()
    val impressionWriter =
      ImpressionsWriter(
        "some-event-group-ref",
        "some-event-group-path",
        kekUri,
        kmsClient,
        "multi-impression-bucket",
        "multi-metadata-bucket",
        tempFolder.root,
        "file:///",
        includeEventGroupReferenceIdInImpressions = false,
        outputLogMode = OutputLogMode.DETAILED,
      )

    val date = LocalDate.parse("2020-01-01")
    val timestamp = date.atStartOfDay(ZoneId.of("UTC")).toInstant()
    val groupAEntityKeys = listOf(EntityKey("type-a", "id-a"), EntityKey("type-a", "id-a2"))
    val groupBEntityKeys = listOf(EntityKey("type-b", "id-b"))
    val events: Sequence<EntityKeyedLabeledEventDateShard<TestEvent>> =
      sequenceOf(
        EntityKeyedLabeledEventDateShard(
          date,
          sequenceOf(
            EntityKeysWithLabeledEvents(
              entityKeys = groupAEntityKeys,
              labeledEvents =
                sequenceOf(
                  LabeledEvent(timestamp, vid = 10, message = TestEvent.getDefaultInstance()),
                  LabeledEvent(timestamp, vid = 11, message = TestEvent.getDefaultInstance()),
                ),
            ),
            EntityKeysWithLabeledEvents(
              entityKeys = groupBEntityKeys,
              labeledEvents =
                sequenceOf(
                  LabeledEvent(timestamp, vid = 20, message = TestEvent.getDefaultInstance())
                ),
            ),
          ),
        )
      )

    val modelLineName = "modelProviders/provider1/modelSuites/suite1/modelLines/some-model-line"
    runBlocking {
      impressionWriter.writeLabeledImpressionData(events, modelLineName, "edp/edp-test")
    }

    val storageClient = FileSystemStorageClient(tempFolder.root)
    runBlocking {
      val blobDetails =
        BlobDetails.parseFrom(
          storageClient
            .getBlob(
              "multi-metadata-bucket/edp/edp-test/ds/2020-01-01/some-event-group-path/metadata.binpb"
            )!!
            .read()
            .flatten()
        )
      assertThat(blobDetails.eventGroupReferenceId).isEqualTo("some-event-group-ref")
      val selectedStorageClient = SelectedStorageClient(blobDetails.blobUri, tempFolder.root)
      val decryptionClient =
        selectedStorageClient.withEnvelopeEncryption(
          kmsClient,
          kekUri,
          blobDetails.encryptedDek.ciphertext,
        )
      val impressions =
        MesosRecordIoStorageClient(decryptionClient)
          .getBlob("edp/edp-test/ds/2020-01-01/some-event-group-path/impressions")!!
          .read()
          .toList()
          .map { LabeledImpression.parseFrom(it) }
      assertThat(impressions).hasSize(3)

      for (impression in impressions) {
        assertThat(impression.eventGroupReferenceId).isEmpty()
      }

      val impressionsByEntityKeys: Map<List<Pair<String, String>>, List<LabeledImpression>> =
        impressions.groupBy { impression ->
          impression.entityKeysList.map { it.entityType to it.entityId }
        }
      val groupAKey: List<Pair<String, String>> =
        groupAEntityKeys.map { it.entityType to it.entityId }
      val groupBKey: List<Pair<String, String>> =
        groupBEntityKeys.map { it.entityType to it.entityId }
      assertThat(impressionsByEntityKeys.keys).containsExactly(groupAKey, groupBKey)

      val groupAImpressions: List<LabeledImpression> = impressionsByEntityKeys.getValue(groupAKey)
      assertThat(groupAImpressions.map { it.vid }).containsExactly(10L, 11L).inOrder()
      groupAImpressions.forEach { impression ->
        assertThat(impression.event.unpack(TestEvent::class.java))
          .isEqualTo(TestEvent.getDefaultInstance())
        assertThat(impression.eventTime).isEqualTo(timestamp.toProtoTime())
      }

      val groupBImpressions: List<LabeledImpression> = impressionsByEntityKeys.getValue(groupBKey)
      assertThat(groupBImpressions.map { it.vid }).containsExactly(20L)
      groupBImpressions.forEach { impression ->
        assertThat(impression.event.unpack(TestEvent::class.java))
          .isEqualTo(TestEvent.getDefaultInstance())
        assertThat(impression.eventTime).isEqualTo(timestamp.toProtoTime())
      }
    }
  }

  @Test
  fun `writeLabeledImpressionData writes only event group reference IDs when entity keys are absent`() =
    runBlocking {
      val result =
        writeAndReadImpressions(
          eventGroupReferenceId = "campaign-1",
          entityKeys = emptyList(),
          includeEventGroupReferenceIdInImpressions = true,
        )

      assertThat(result.blobDetails.eventGroupReferenceId).isEqualTo("campaign-1")
      assertThat(result.blobDetails.entityKeysList).isEmpty()
      assertThat(result.impressions).hasSize(2)
      for (impression in result.impressions) {
        assertThat(impression.eventGroupReferenceId).isEqualTo("campaign-1")
        assertThat(impression.entityKeysList).isEmpty()
      }
    }

  @Test
  fun `writeLabeledImpressionData writes only entity keys when the reference ID is empty`() =
    runBlocking {
      val result =
        writeAndReadImpressions(
          eventGroupReferenceId = "",
          entityKeys = listOf(EntityKey("campaign", "campaign-1")),
          includeEventGroupReferenceIdInImpressions = false,
        )
      val expectedEntityKeyGroup = entityKeyGroup {
        entityType = "campaign"
        entityIds += "campaign-1"
      }
      val expectedEntityKey = entityKey {
        entityType = "campaign"
        entityId = "campaign-1"
      }

      assertThat(result.blobDetails.eventGroupReferenceId).isEmpty()
      assertThat(result.blobDetails.entityKeysList).containsExactly(expectedEntityKeyGroup)
      assertThat(result.impressions).hasSize(2)
      for (impression in result.impressions) {
        assertThat(impression.eventGroupReferenceId).isEmpty()
        assertThat(impression.entityKeysList).containsExactly(expectedEntityKey)
      }
    }

  @Test
  fun `writeLabeledImpressionData writes both reference IDs and entity keys when configured`() =
    runBlocking {
      val result =
        writeAndReadImpressions(
          eventGroupReferenceId = "campaign-1",
          entityKeys = listOf(EntityKey("campaign", "campaign-1")),
          includeEventGroupReferenceIdInImpressions = true,
        )
      val expectedEntityKeyGroup = entityKeyGroup {
        entityType = "campaign"
        entityIds += "campaign-1"
      }
      val expectedEntityKey = entityKey {
        entityType = "campaign"
        entityId = "campaign-1"
      }

      assertThat(result.blobDetails.eventGroupReferenceId).isEqualTo("campaign-1")
      assertThat(result.blobDetails.entityKeysList).containsExactly(expectedEntityKeyGroup)
      assertThat(result.impressions).hasSize(2)
      for (impression in result.impressions) {
        assertThat(impression.eventGroupReferenceId).isEqualTo("campaign-1")
        assertThat(impression.entityKeysList).containsExactly(expectedEntityKey)
      }
    }

  @Test
  fun `writeLabeledImpressionData retries each transient KMS unwrapping failure`() = runTest {
    for (code in listOf(429, 502, 503, 504)) {
      val aead = FailingAead(kmsHttpFailure(code), failuresRemaining = 1)
      val written =
        writeAndReadImpressions(
          "",
          emptyList(),
          false,
          aead,
          tempFolder.newFolder("unwrapping-$code"),
        )

      assertThat(written.impressions).hasSize(2)
      assertThat(aead.encryptCalls).isEqualTo(1)
      assertThat(aead.decryptCalls).isEqualTo(3)
    }
  }

  @Test
  fun `writeLabeledImpressionData retries each transient KMS key wrapping failure`() = runTest {
    for (code in listOf(429, 502, 503, 504)) {
      val aead = FailingAead(kmsHttpFailure(code), failuresRemaining = 1, failEncrypt = true)
      val written =
        writeAndReadImpressions(
          "",
          emptyList(),
          false,
          aead,
          tempFolder.newFolder("wrapping-$code"),
        )

      assertThat(written.impressions).hasSize(2)
      assertThat(aead.encryptCalls).isEqualTo(2)
    }
  }

  @Test
  fun `writeLabeledImpressionData does not retry rejected or generic KMS HTTP failures`() =
    runTest {
      for (code in listOf(400, 401, 403, 404, 500)) {
        val failure = kmsHttpFailure(code)
        val aead = FailingAead(failure, failuresRemaining = Int.MAX_VALUE)

        val thrown =
          assertFailsWith<GeneralSecurityException> {
            writeAndReadImpressions("", emptyList(), false, aead)
          }

        assertThat(thrown).isSameInstanceAs(failure)
        assertThat(aead.decryptCalls).isEqualTo(1)
        assertNoImpressionsWritten()
      }
    }

  @Test
  fun `writeLabeledImpressionData does not retry invalid encrypted keys`() = runTest {
    val failure = GeneralSecurityException("Invalid encrypted keyset")
    val aead = FailingAead(failure, failuresRemaining = Int.MAX_VALUE)

    val thrown =
      assertFailsWith<GeneralSecurityException> {
        writeAndReadImpressions("", emptyList(), false, aead)
      }

    assertThat(thrown).isSameInstanceAs(failure)
    assertThat(aead.decryptCalls).isEqualTo(1)
    assertNoImpressionsWritten()
  }

  @Test
  fun `writeLabeledImpressionData bounds KMS retries before storage writes`() = runTest {
    val failure = kmsHttpFailure(503)
    val aead = FailingAead(failure, failuresRemaining = Int.MAX_VALUE)

    val thrown =
      assertFailsWith<GeneralSecurityException> {
        writeAndReadImpressions("", emptyList(), false, aead)
      }

    assertThat(thrown).isSameInstanceAs(failure)
    assertThat(aead.decryptCalls).isEqualTo(6)
    assertNoImpressionsWritten()
  }

  @OptIn(ExperimentalCoroutinesApi::class)
  @Test
  fun `writeLabeledImpressionData stops KMS retries on cancellation`() = runTest {
    val aead = FailingAead(kmsHttpFailure(503), failuresRemaining = Int.MAX_VALUE)
    val writer = launch { writeAndReadImpressions("", emptyList(), false, aead) }
    runCurrent()
    assertThat(aead.decryptCalls).isEqualTo(1)

    writer.cancelAndJoin()

    assertThat(aead.decryptCalls).isEqualTo(1)
    assertNoImpressionsWritten()
  }

  @Test
  fun `writeLabeledImpressionData logs dates and URIs in DETAILED mode`() = runBlocking {
    val messages: List<String> = captureLogMessages {
      writeAndReadImpressions(
        eventGroupReferenceId = "some-event-group-reference-id",
        entityKeys = emptyList(),
        includeEventGroupReferenceIdInImpressions = false,
        outputLogMode = OutputLogMode.DETAILED,
      )
    }

    assertThat(messages.joinToString("\n")).contains("2020-01-01")
    assertThat(messages.joinToString("\n")).contains("identifier-impressions-bucket")
  }

  @Test
  fun `writeLabeledImpressionData logs progress without dates or URIs in REDACTED mode`() =
    runBlocking {
      val messages: List<String> = captureLogMessages {
        writeAndReadImpressions(
          eventGroupReferenceId = "some-event-group-reference-id",
          entityKeys = emptyList(),
          includeEventGroupReferenceIdInImpressions = false,
          outputLogMode = OutputLogMode.REDACTED,
        )
      }

      assertThat(messages).contains("Wrote impressions and metadata for 1 day(s)")
      for (message in messages) {
        assertThat(message).doesNotContain("2020-01-01")
        assertThat(message).doesNotContain("identifier-impressions-bucket")
        assertThat(message).doesNotContain("identifier-metadata-bucket")
        assertThat(message).doesNotContain("identifier-test")
      }
    }

  /** Returns the messages that [ImpressionsWriter] logs while running [block]. */
  private suspend fun captureLogMessages(block: suspend () -> Unit): List<String> {
    val messages = CopyOnWriteArrayList<String>()
    val handler =
      object : Handler() {
        override fun publish(record: LogRecord) {
          messages += record.message
        }

        override fun flush() {}

        override fun close() {}
      }
    val logger = Logger.getLogger(ImpressionsWriter::class.java.packageName)
    logger.addHandler(handler)
    try {
      block()
    } finally {
      logger.removeHandler(handler)
    }
    return messages
  }

  private fun assertNoImpressionsWritten() {
    assertThat(
        tempFolder.root
          .resolve("identifier-impressions-bucket/identifier-test/2020-01-01/impressions")
          .exists()
      )
      .isFalse()
    assertThat(
        tempFolder.root
          .resolve("identifier-metadata-bucket/identifier-test/2020-01-01/metadata.binpb")
          .exists()
      )
      .isFalse()
  }

  private suspend fun writeAndReadImpressions(
    eventGroupReferenceId: String,
    entityKeys: List<EntityKey>,
    includeEventGroupReferenceIdInImpressions: Boolean,
    aead: Aead? = null,
    storageRoot: File = tempFolder.root,
    outputLogMode: OutputLogMode = OutputLogMode.DETAILED,
  ): WrittenImpressions {
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "key1"
    val kmsClient =
      FakeKmsClient().apply {
        val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
        setAead(
          kekUri,
          aead ?: kmsKeyHandle.getPrimitive(RegistryConfiguration.get(), Aead::class.java),
        )
      }
    val impressionsBucket = "identifier-impressions-bucket"
    val metadataBucket = "identifier-metadata-bucket"
    storageRoot.resolve(impressionsBucket).mkdirs()
    storageRoot.resolve(metadataBucket).mkdirs()
    val impressionWriter =
      ImpressionsWriter(
        eventGroupReferenceId = eventGroupReferenceId,
        eventGroupPath = "some-event-group-path",
        kekUri = kekUri,
        kmsClient = kmsClient,
        impressionsBucket = impressionsBucket,
        impressionsMetadataBucket = metadataBucket,
        storagePath = storageRoot,
        schema = "file:///",
        includeEventGroupReferenceIdInImpressions = includeEventGroupReferenceIdInImpressions,
        outputLogMode = outputLogMode,
      )
    val date = LocalDate.parse("2020-01-01")
    val timestamp = date.atStartOfDay(ZoneId.of("UTC")).toInstant()
    val events =
      sequenceOf(
        EntityKeyedLabeledEventDateShard(
          date,
          sequenceOf(
            EntityKeysWithLabeledEvents(
              entityKeys = entityKeys,
              labeledEvents =
                sequenceOf(
                  LabeledEvent(timestamp, vid = 1, message = TestEvent.getDefaultInstance()),
                  LabeledEvent(timestamp, vid = 2, message = TestEvent.getDefaultInstance()),
                ),
            )
          ),
        )
      )
    val basePath = "identifier-test"
    impressionWriter.writeLabeledImpressionData(
      events,
      "modelProviders/provider1/modelSuites/suite1/modelLines/some-model-line",
      flatOutputBasePath = basePath,
    )

    val storageClient = FileSystemStorageClient(storageRoot)
    val blobDetails =
      BlobDetails.parseFrom(
        storageClient.getBlob("$metadataBucket/$basePath/$date/metadata.binpb")!!.read().flatten()
      )
    val selectedStorageClient = SelectedStorageClient(blobDetails.blobUri, storageRoot)
    val decryptionClient =
      selectedStorageClient.withEnvelopeEncryption(
        kmsClient,
        kekUri,
        blobDetails.encryptedDek.ciphertext,
      )
    val impressions: List<LabeledImpression> =
      MesosRecordIoStorageClient(decryptionClient)
        .getBlob("$basePath/$date/impressions")!!
        .read()
        .toList()
        .map { LabeledImpression.parseFrom(it) }
    return WrittenImpressions(blobDetails, impressions)
  }

  private fun kmsHttpFailure(statusCode: Int): GeneralSecurityException {
    return GeneralSecurityException(
      "Synthetic KMS failure",
      HttpResponseException.Builder(statusCode, "Synthetic KMS failure", HttpHeaders()).build(),
    )
  }

  private class FailingAead(
    private val failure: GeneralSecurityException,
    private var failuresRemaining: Int,
    private val failEncrypt: Boolean = false,
  ) : Aead {
    private val delegate =
      KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
        .getPrimitive(RegistryConfiguration.get(), Aead::class.java)
    var encryptCalls = 0
      private set

    var decryptCalls = 0
      private set

    override fun encrypt(plaintext: ByteArray, associatedData: ByteArray?): ByteArray {
      encryptCalls++
      if (failEncrypt && shouldFail()) throw failure
      return delegate.encrypt(plaintext, associatedData)
    }

    override fun decrypt(ciphertext: ByteArray, associatedData: ByteArray?): ByteArray {
      decryptCalls++
      if (!failEncrypt && shouldFail()) throw failure
      return delegate.decrypt(ciphertext, associatedData)
    }

    private fun shouldFail(): Boolean {
      if (failuresRemaining == 0) return false
      failuresRemaining--
      return true
    }
  }

  private data class WrittenImpressions(
    val blobDetails: BlobDetails,
    val impressions: List<LabeledImpression>,
  )

  companion object {
    init {
      AeadConfig.register()
      StreamingAeadConfig.register()
    }
  }
}
