// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.aead.AeadConfig
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.nio.ByteBuffer
import java.nio.file.Files
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.HadoopReadOptions
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import org.apache.parquet.schema.Type
import org.junit.Assert.assertThrows
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigestExtractor
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetKmsClient

class ParquetReferenceBucketScrubberTest {
  @get:Rule val temp = TemporaryFolder()
  private val conf = Configuration()
  private val encryptedConf = encryptedConfiguration()
  private val scrubber = ParquetReferenceBucketScrubber(conf, encryptedConf)
  private val schema =
    MessageTypeParser.parseMessageType(
      "message input { required int64 bucket = 3; required binary other (STRING); " +
        "optional group nested { repeated int32 samples; } }"
    )

  @Test
  fun `clears first and repeated match and preserves schema metadata and other data`() =
    runBlocking {
      val source = source(conf)
      val output = path("output.pq")
      assertThat(scrubber.stage(source, output, "bucket", setOf("22"))).isTrue()

      ParquetFileReader.open(
          HadoopInputFile.fromPath(output, encryptedConf),
          HadoopReadOptions.builder(encryptedConf, output).build(),
        )
        .use { file ->
          val metadata = file.footer.fileMetaData
          assertThat(metadata.keyValueMetaData["event_date"]).isEqualTo("2026-01-01")
          assertThat(metadata.schema.getType("bucket").repetition)
            .isEqualTo(Type.Repetition.OPTIONAL)
          assertThat(metadata.schema.getType("bucket").id.intValue()).isEqualTo(3)
          assertThat(metadata.schema.getType("nested")).isEqualTo(schema.getType("nested"))
        }

      val rows = read(output, encryptedConf)
      assertThat(rows.map { it.getFieldRepetitionCount("bucket") })
        .containsExactly(0, 1, 0)
        .inOrder()
      assertThat(rows[1].getLong("bucket", 0)).isEqualTo(11L)
      assertThat(rows.map { it.getString("other", 0) }).containsExactly("a", "b", "c").inOrder()
      val nested = rows.first().getGroup("nested", 0)
      assertThat(nested.getFieldRepetitionCount("samples")).isEqualTo(2)
      assertThat(nested.getInteger("samples", 1)).isEqualTo(6)
    }

  @Test
  fun `writes NULL for matching string and integer buckets in required and nullable columns`() =
    runBlocking<Unit> {
      for (stringId in listOf(true, false)) {
        for (nullable in listOf(true, false)) {
          val type = if (stringId) "binary bucket (STRING)" else "int64 bucket"
          val repetition = if (nullable) "optional" else "required"
          val schema =
            MessageTypeParser.parseMessageType(
              "message input { $repetition $type; required int32 event; }"
            )
          val groups = SimpleGroupFactory(schema)
          val input = path("bucket-$stringId-$nullable.pq")
          ExampleParquetWriter.builder(input).withConf(conf).withType(schema).build().use {
            val match = groups.newGroup().append("event", 1)
            val alreadyBlank = groups.newGroup().append("event", 2)
            val existingId = groups.newGroup().append("event", 3)
            val zero = groups.newGroup().append("event", 4)
            if (stringId) {
              match.append("bucket", "123")
              if (!nullable) alreadyBlank.append("bucket", "")
              existingId.append("bucket", "00123")
              zero.append("bucket", "0")
            } else {
              match.append("bucket", 123L)
              if (!nullable) alreadyBlank.append("bucket", -1L)
              existingId.append("bucket", -1L)
              zero.append("bucket", 0L)
            }
            for (row in listOf(match, alreadyBlank, existingId, zero)) it.write(row)
          }

          val output = path("clean-$stringId-$nullable.pq")
          assertThat(scrubber.stage(input, output, "bucket", setOf("123"))).isTrue()
          val rows = read(output, encryptedConf)
          val writtenBucket = rows.first().type.getType("bucket").asPrimitiveType()
          val originalBucket = schema.getType("bucket").asPrimitiveType()
          assertThat(writtenBucket.repetition).isEqualTo(Type.Repetition.OPTIONAL)
          assertThat(writtenBucket.primitiveTypeName).isEqualTo(originalBucket.primitiveTypeName)
          assertThat(writtenBucket.logicalTypeAnnotation)
            .isEqualTo(originalBucket.logicalTypeAnnotation)
          assertThat(rows.map { it.getInteger("event", 0) }).containsExactly(1, 2, 3, 4).inOrder()
          assertThat(rows.map { it.getFieldRepetitionCount("bucket") })
            .containsExactly(0, if (nullable) 0 else 1, 1, 1)
            .inOrder()
          if (stringId) {
            if (!nullable) assertThat(rows[1].getString("bucket", 0)).isEmpty()
            assertThat(rows[2].getString("bucket", 0)).isEqualTo("00123")
            assertThat(rows[3].getString("bucket", 0)).isEqualTo("0")
          } else {
            if (!nullable) assertThat(rows[1].getLong("bucket", 0)).isEqualTo(-1L)
            assertThat(rows[2].getLong("bucket", 0)).isEqualTo(-1L)
            assertThat(rows[3].getLong("bucket", 0)).isEqualTo(0L)
          }
        }
      }
    }

  @Test
  fun `rejects signed 32-bit reference bucket columns even for small IDs`() =
    runBlocking<Unit> {
      for (annotation in listOf("", " (INT_32)")) {
        val input = path(if (annotation.isEmpty()) "plain-int32.pq" else "signed-int32.pq")
        val schema =
          MessageTypeParser.parseMessageType("message input { required int32 bucket$annotation; }")
        ExampleParquetWriter.builder(input).withConf(conf).withType(schema).build().use {
          it.write(SimpleGroupFactory(schema).newGroup().append("bucket", 123))
        }

        val output = path("signed-output.pq")
        val error =
          assertFailsWith<IllegalArgumentException> {
            scrubber.stage(input, output, "bucket", setOf("123"))
          }
        assertThat(error).hasMessageThat().contains("unsigned 32-bit integer")
        assertThat(Files.exists(temp.root.toPath().resolve("signed-output.pq"))).isFalse()
      }
    }

  @Test
  fun `clears zero and four billion in an unsigned 32-bit reference bucket column`() =
    runBlocking<Unit> {
      val input = path("unsigned-int32.pq")
      val schema =
        MessageTypeParser.parseMessageType(
          "message input { required int32 bucket (UINT_32); required int32 other; }"
        )
      val factory = SimpleGroupFactory(schema)
      ExampleParquetWriter.builder(input).withConf(conf).withType(schema).build().use { writer ->
        for ((event, bucket) in listOf(0u, 4_000_000_000u, 123u).withIndex()) {
          writer.write(factory.newGroup().append("bucket", bucket.toInt()).append("other", event))
        }
      }

      val output = path("unsigned-output.pq")
      assertThat(scrubber.stage(input, output, "bucket", setOf("0", "4000000000"))).isTrue()
      val rows = read(output, encryptedConf)
      assertThat(rows.map { it.getFieldRepetitionCount("bucket") })
        .containsExactly(0, 0, 1)
        .inOrder()
      assertThat(rows.map { it.getInteger("other", 0) }).containsExactly(0, 1, 2).inOrder()
      assertThat(rows.last().getInteger("bucket", 0)).isEqualTo(123)
    }

  @Test
  fun `clears every configured identity on matching rows and leaves unrelated data intact`() =
    runBlocking {
      val multiIdSchema =
        MessageTypeParser.parseMessageType(
          "message input { required binary email (STRING); optional int64 phone (UINT_64); " +
            "required binary event (STRING); }"
        )
      val groups = SimpleGroupFactory(multiIdSchema)
      val input = path("multi-id.pq")
      val output = path("output.pq")
      ExampleParquetWriter.builder(input).withConf(conf).withType(multiIdSchema).build().use {
        it.write(
          groups.newGroup().append("email", "match").append("phone", 0L).append("event", "a")
        )
        it.write(groups.newGroup().append("email", "keep").append("phone", 9L).append("event", "b"))
        it.write(groups.newGroup().append("email", "match").append("event", "c"))
      }

      assertThat(
          scrubber.stage(
            input,
            output,
            "email",
            setOf("match"),
            identityColumns = setOf("email", "phone", "historical_phone"),
          )
        )
        .isTrue()

      val rewritten = read(output, encryptedConf)
      assertThat(rewritten.map { it.getFieldRepetitionCount("email") })
        .containsExactly(0, 1, 0)
        .inOrder()
      assertThat(rewritten.map { it.getFieldRepetitionCount("phone") })
        .containsExactly(0, 1, 0)
        .inOrder()
      assertThat(rewritten[1].getString("email", 0)).isEqualTo("keep")
      assertThat(rewritten[1].getLong("phone", 0)).isEqualTo(9)
      assertThat(rewritten.map { it.getString("event", 0) })
        .containsExactly("a", "b", "c")
        .inOrder()
    }

  @Test
  fun `matches one parsed ID list across column positions and preserves integer range checks`() =
    runBlocking {
      val ids =
        ImpressionScrubIdList.read(
          "reference_bucket\n4000000000\n".encodeToByteArray(),
          "reference_bucket",
        )
      fun writeInput(name: String, fields: String, fill: (Group) -> Unit): Path {
        val inputSchema = MessageTypeParser.parseMessageType("message input { " + fields + " }")
        val input = path(name)
        val row = SimpleGroupFactory(inputSchema).newGroup()
        fill(row)
        ExampleParquetWriter.builder(input).withConf(conf).withType(inputSchema).build().use {
          it.write(row)
        }
        return input
      }
      val first =
        writeInput("first.pq", "required int32 bucket (UINT_32); required int32 other;") {
          it.append("bucket", 4_000_000_000L.toInt()).append("other", 10)
        }
      val second =
        writeInput("second.pq", "required int32 other; required int32 bucket (UINT_32);") {
          it.append("other", 20).append("bucket", 4_000_000_000L.toInt())
        }
      val signed = writeInput("signed.pq", "required int32 bucket;") { it.append("bucket", 1) }

      for ((source, expected) in listOf(first to 10, second to 20)) {
        val destination = path("scrubbed-" + source.name)
        assertThat(scrubber.stage(source, destination, "bucket", ids)).isTrue()
        val row = read(destination, encryptedConf).single()
        assertThat(row.getFieldRepetitionCount("bucket")).isEqualTo(0)
        assertThat(row.getInteger("other", 0)).isEqualTo(expected)
      }
      assertFailsWith<IllegalArgumentException> {
        scrubber.stage(signed, path("signed-output.pq"), "bucket", ids)
      }
      Unit
    }

  @Test
  fun `clears an unsigned fingerprint above the signed 64-bit range`() = runBlocking {
    val fingerprintSchema =
      MessageTypeParser.parseMessageType(
        "message input { optional int64 user_id_fingerprint (UINT_64); }"
      )
    val rows = SimpleGroupFactory(fingerprintSchema)
    val source = path("fingerprints.pq")
    ExampleParquetWriter.builder(source).withConf(conf).withType(fingerprintSchema).build().use {
      it.write(rows.newGroup().append("user_id_fingerprint", ULong.MAX_VALUE.toLong()))
      it.write(rows.newGroup().append("user_id_fingerprint", 7L))
    }

    val output = path("output.pq")
    assertThat(
        scrubber.stage(source, output, "user_id_fingerprint", setOf(ULong.MAX_VALUE.toString()))
      )
      .isTrue()

    val rewritten = read(output, encryptedConf)
    assertThat(rewritten[0].getFieldRepetitionCount("user_id_fingerprint")).isEqualTo(0)
    assertThat(rewritten[1].getLong("user_id_fingerprint", 0)).isEqualTo(7L)
  }

  @Test
  fun `makes no replacement for an unmatched Parquet file`() = runBlocking {
    val source = source(conf)
    val output = path("output.pq")
    assertThat(scrubber.stage(source, output, "bucket", setOf("5"))).isFalse()
    assertThat(Files.exists(temp.root.toPath().resolve("output.pq"))).isFalse()
  }

  @Test
  fun `counts completed bucket scans by result and file version`() =
    runBlocking<Unit> {
      val reader = InMemoryMetricReader.create()
      SdkMeterProvider.builder().registerMetricReader(reader).build().use { provider ->
        val meter = provider.get("test")
        val parquet = ParquetReferenceBucketScrubber(conf, encryptedConf, meter = meter)
        val input = source(conf)
        for (archived in listOf(false, true)) {
          assertThat(
              parquet.stage(input, path("match-$archived.pq"), "bucket", setOf("22"), archived)
            )
            .isTrue()
          assertThat(
              parquet.stage(input, path("miss-$archived.pq"), "bucket", setOf("5"), archived)
            )
            .isFalse()
        }
        assertThat(
            parquet.stage(input, path("no-column.pq"), "added_later", setOf("22"), archived = true)
          )
          .isFalse()

        assertFailsWith<IllegalArgumentException> {
          parquet.stage(input, path("invalid-bucket.pq"), "bucket", setOf("invalid"))
        }

        // Scanning this file again counts even though the rewrite fails.
        assertFailsWith<IllegalStateException> {
          ParquetReferenceBucketScrubber(conf, conf, meter = meter)
            .stage(input, path("no-encryption.pq"), "bucket", setOf("22"))
        }

        val metric =
          reader.collectAllMetrics().single {
            it.name == "edpa.impression_deletion.parquet_files_scanned"
          }
        val result = AttributeKey.stringKey("result")
        val version = AttributeKey.stringKey("file_version")
        val counts =
          metric.longSumData.points.map { point ->
            Triple(point.attributes.get(result), point.attributes.get(version), point.value)
          }
        assertThat(counts)
          .containsExactly(
            Triple("match", "live", 2L),
            Triple("no_match", "live", 1L),
            Triple("match", "archived", 1L),
            Triple("no_match", "archived", 1L),
          )
      }
    }

  @Test
  fun `rejects binary reference buckets without a string annotation`() =
    runBlocking<Unit> {
      val input = path("binary-bucket.pq")
      val schema = MessageTypeParser.parseMessageType("message input { required binary bucket; }")
      val row = SimpleGroupFactory(schema).newGroup().append("bucket", Binary.fromString("123"))
      ExampleParquetWriter.builder(input).withConf(conf).withType(schema).build().use {
        it.write(row)
      }

      val output = path("binary-output.pq")
      val error =
        assertFailsWith<IllegalArgumentException> {
          scrubber.stage(input, output, "bucket", setOf("123"))
        }
      assertThat(error).hasMessageThat().contains("annotated as a UTF-8 string")
      assertThat(Files.exists(temp.root.toPath().resolve("binary-output.pq"))).isFalse()
    }

  @Test
  fun `finds a match after the first row group`() = runBlocking {
    val input = path("multi-group.pq")
    val output = path("output.pq")
    val rows = SimpleGroupFactory(schema)
    ExampleParquetWriter.builder(input)
      .withConf(conf)
      .withType(schema)
      .withRowGroupSize(1024L)
      .build()
      .use { writer ->
        repeat(400) { i ->
          writer.write(rows.newGroup().append("bucket", i.toLong()).append("other", i.toString()))
        }
      }
    ParquetFileReader.open(HadoopInputFile.fromPath(input, conf)).use { file ->
      assertThat(file.footer.blocks.size).isGreaterThan(1)
    }

    assertThat(scrubber.stage(input, output, "bucket", setOf("399"))).isTrue()
    val rewritten = read(output, encryptedConf)
    assertThat(rewritten).hasSize(400)
    assertThat(rewritten.last().getFieldRepetitionCount("bucket")).isEqualTo(0)
    assertThat(rewritten.first().getLong("bucket", 0)).isEqualTo(0)
  }

  @Test
  fun `rejects missing columns and invalid typed inputs before writing`() {
    val source = source(conf)
    val output = path("output.pq")
    for ((column, id) in listOf("absent" to "22", "bucket" to "22.0", "nested" to "22")) {
      assertThrows(IllegalArgumentException::class.java) {
        runBlocking { scrubber.stage(source, output, column, setOf(id)) }
      }
    }
    assertThat(Files.exists(temp.root.toPath().resolve("output.pq"))).isFalse()
  }

  @Test
  fun `rejects a missing crypto factory or key before opening the replacement`() = runBlocking {
    val input = source(conf)

    for (setting in listOf("parquet.crypto.factory.class", "parquet.encryption.uniform.key")) {
      val output = path("output.pq")
      val incomplete = Configuration(encryptedConf).apply { unset(setting) }
      val failure =
        assertFailsWith<IllegalStateException> {
          ParquetReferenceBucketScrubber(conf, incomplete)
            .stage(input, output, "bucket", setOf("22"))
        }
      assertThat(failure).hasMessageThat().contains("Encryption must be configured")
      assertThat(Files.exists(temp.root.toPath().resolve("output.pq"))).isFalse()
    }
  }

  @Test
  fun `PME input stays encrypted after scrubbing`() = runBlocking {
    val input = source(encryptedConf)
    val output = path("output.pq")
    assertThat(
        ParquetReferenceBucketScrubber(encryptedConf, encryptedConf)
          .stage(input, output, "bucket", setOf("22"))
      )
      .isTrue()
    assertThat(read(output, encryptedConf).map { it.getFieldRepetitionCount("bucket") })
      .containsExactly(0, 1, 0)
      .inOrder()
    assertThrows(Exception::class.java) { read(output, conf) }
    Unit
  }

  @Test
  fun `an encrypted miss does not require access to unrelated column data`() = runBlocking {
    AeadConfig.register()
    val kms = FakeKmsClient()
    val bucketKey = "fake-kms://test/bucket"
    val payloadKey = "fake-kms://test/payload"
    for (key in listOf(bucketKey, payloadKey)) {
      kms.setAead(
        key,
        KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
          .getPrimitive(RegistryConfiguration.get(), Aead::class.java),
      )
    }
    val writeConf =
      Configuration().apply {
        set("parquet.encryption.footer.key", "ids")
        set("parquet.encryption.column.keys", "ids:bucket;payload:other")
        setBoolean("parquet.encryption.plaintext.footer", true)
      }
    ParquetKmsClient.register(
      writeConf,
      ParquetEncryptionConfig(
        kmsProvider = { kms },
        keyMapping = mapOf("ids" to bucketKey, "payload" to payloadKey),
      ),
    )
    val scanConf = Configuration()
    ParquetKmsClient.register(
      scanConf,
      ParquetEncryptionConfig(kmsProvider = { kms }, keyMapping = mapOf("ids" to bucketKey)),
    )
    val schema =
      MessageTypeParser.parseMessageType(
        "message input { required binary other (STRING); optional int64 bucket; }"
      )
    val input = path("split-keys.pq")
    val rows = SimpleGroupFactory(schema)
    ExampleParquetWriter.builder(input).withConf(writeConf).withType(schema).build().use {
      it.write(rows.newGroup().append("other", "anonymous"))
      it.write(rows.newGroup().append("other", "matched").append("bucket", 22L))
    }
    val output = path("output.pq")
    val restrictedScrubber = ParquetReferenceBucketScrubber(scanConf, writeConf)
    assertThat(restrictedScrubber.hasMatchingBucket(input, "bucket", setOf("11"), archived = false))
      .isFalse()
    assertThat(restrictedScrubber.hasMatchingBucket(input, "bucket", setOf("22"), archived = false))
      .isTrue()
    var matchingRankKeys = 0
    restrictedScrubber.collectRankFingerprints(input, "bucket", setOf("22"), setOf("bucket")) {
      column,
      _ ->
      assertThat(column).isEqualTo("bucket")
      matchingRankKeys++
    }
    assertThat(matchingRankKeys).isEqualTo(1)
    assertThat(restrictedScrubber.stage(input, output, "bucket", setOf("11"))).isFalse()
    assertThat(Files.exists(temp.root.toPath().resolve("output.pq"))).isFalse()

    // A match must fail the rewrite, not be reported as a verified miss.
    val failure =
      assertFailsWith<Exception> {
        restrictedScrubber.stage(input, path("missing-payload-key.pq"), "bucket", setOf("22"))
      }
    assertThat(
        generateSequence<Throwable>(failure) { it.cause }
          .any { it.message.orEmpty().contains("No KMS URI for key 'payload'") }
      )
      .isTrue()

    assertThat(
        ParquetReferenceBucketScrubber(writeConf, writeConf)
          .stage(input, output, "bucket", setOf("22"))
      )
      .isTrue()
    val rewritten = read(output, writeConf)
    assertThat(rewritten.map { it.getString("other", 0) })
      .containsExactly("anonymous", "matched")
      .inOrder()
    assertThat(rewritten.all { it.getFieldRepetitionCount("bucket") == 0 }).isTrue()
  }

  @Test
  fun `historical files without the column remain unchanged and do not contribute fingerprints`() =
    runBlocking {
      val parquet = ParquetReferenceBucketScrubber(conf, encryptedConf)
      val source = source(conf)
      val destination = path("historical-output.pq")

      assertThat(parquet.stage(source, destination, "added_later", setOf("22"), archived = true))
        .isFalse()
      assertThat(java.io.File(destination.toUri()).exists()).isFalse()
      var fingerprints = 0
      parquet.collectRankFingerprints(
        source,
        "added_later",
        setOf("22"),
        emptySet(),
        archived = true,
      ) { _, _ ->
        fingerprints++
      }
      assertThat(fingerprints).isEqualTo(0)

      try {
        parquet.stage(source, destination, "added_later", setOf("22"))
        throw AssertionError("An active raw file without the requested column must fail")
      } catch (e: IllegalArgumentException) {
        assertThat(e).hasMessageThat().contains("column is absent")
      }
    }

  @Test
  fun `a file without a retained rank key can still have matching reference buckets cleared`() =
    runBlocking {
      val input = source(conf)
      val output = path("no-rank-key-output.pq")
      var rankKeys = 0

      scrubber.collectRankFingerprints(input, "bucket", setOf("22"), setOf("new_user_id")) { _, _ ->
        rankKeys++
      }

      assertThat(rankKeys).isEqualTo(0)
      assertThat(scrubber.stage(input, output, "bucket", setOf("22"))).isTrue()
      val rows = read(output, encryptedConf)
      assertThat(rows.map { it.getFieldRepetitionCount("bucket") })
        .containsExactly(0, 1, 0)
        .inOrder()
      assertThat(rows[1].getLong("bucket", 0)).isEqualTo(11L)
    }

  @Test
  fun `collects labeling rank keys from signed and unsigned IDs on matching rows`() =
    runBlocking<Unit> {
      val schema =
        MessageTypeParser.parseMessageType(
          "message input { required binary bucket (STRING); " +
            "optional int32 signed32; optional int32 unsigned32 (UINT_32); " +
            "optional int64 signed64; optional int64 unsigned64 (UINT_64); " +
            "optional binary text (STRING); optional binary empty_id (STRING); " +
            "optional int64 missing_id; }"
        )
      val rows = SimpleGroupFactory(schema)
      val input = path("rank-keys.pq")
      ExampleParquetWriter.builder(input).withConf(conf).withType(schema).build().use {
        it.write(
          rows
            .newGroup()
            .append("bucket", "match")
            .append("signed32", -24)
            .append("unsigned32", UInt.MAX_VALUE.toInt())
            .append("signed64", 0L)
            .append("unsigned64", ULong.MAX_VALUE.toLong())
            .append("text", "4294967295")
            .append("empty_id", "")
        )
        it.write(rows.newGroup().append("bucket", "keep").append("unsigned32", 55))
      }
      val found = mutableListOf<Pair<String, UserIdDigest>>()
      val userIdColumns = schema.fields.map { it.name }.filter { it != "bucket" }.toSet()

      scrubber.collectRankFingerprints(input, "bucket", setOf("match"), userIdColumns) { key, digest
        ->
        found += key to digest
      }

      val extractor = UserIdDigestExtractor()
      fun digest(id: String) = extractor.extract(ByteBuffer.wrap(id.encodeToByteArray()))
      assertThat(found)
        .containsExactly(
          "signed32" to digest("-24"),
          "unsigned32" to digest("4294967295"),
          "signed64" to digest("0"),
          "unsigned64" to digest("18446744073709551615"),
          "text" to digest("4294967295"),
        )
    }

  @Test
  fun `rejects decimal rank keys even when physically stored as integers`() = runBlocking {
    val schema =
      MessageTypeParser.parseMessageType(
        "message input { required binary bucket (STRING); optional int32 rank_key (DECIMAL(9,2)); }"
      )
    val input = path("decimal-rank-key.pq")
    ExampleParquetWriter.builder(input).withConf(conf).withType(schema).build().use {
      it.write(
        SimpleGroupFactory(schema).newGroup().append("bucket", "match").append("rank_key", 42)
      )
    }

    val failure =
      assertFailsWith<IllegalArgumentException> {
        scrubber.collectRankFingerprints(input, "bucket", setOf("match"), setOf("rank_key")) { _, _
          ->
          throw AssertionError("Invalid schema must not emit a rank key")
        }
      }
    assertThat(failure).hasMessageThat().contains("Rank user ID column 'rank_key'")
  }

  @Test
  fun `rejects unannotated binary rank keys`() = runBlocking {
    val schema =
      MessageTypeParser.parseMessageType(
        "message input { required binary bucket (STRING); optional binary rank_key; }"
      )
    val input = path("binary-rank-key.pq")
    ExampleParquetWriter.builder(input).withConf(conf).withType(schema).build().use {
      it.write(
        SimpleGroupFactory(schema)
          .newGroup()
          .append("bucket", "match")
          .append("rank_key", Binary.fromConstantByteArray(byteArrayOf(1)))
      )
    }

    val failure =
      assertFailsWith<IllegalArgumentException> {
        scrubber.collectRankFingerprints(input, "bucket", setOf("match"), setOf("rank_key")) { _, _
          ->
          throw AssertionError("Invalid schema must not emit a rank key")
        }
      }
    assertThat(failure).hasMessageThat().contains("Rank user ID column 'rank_key'")
  }

  private fun encryptedConfiguration(): Configuration {
    AeadConfig.register()
    val kms = FakeKmsClient()
    val kek = "fake-kms://test/parquet"
    kms.setAead(
      kek,
      KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
        .getPrimitive(RegistryConfiguration.get(), Aead::class.java),
    )
    return Configuration().apply {
      set("parquet.encryption.uniform.key", kek)
      setBoolean("parquet.encryption.plaintext.footer", true)
      ParquetKmsClient.register(this, ParquetEncryptionConfig(kmsProvider = { kms }))
    }
  }

  private fun source(configuration: Configuration): Path {
    val source = path("source.pq")
    val factory = SimpleGroupFactory(schema)
    ExampleParquetWriter.builder(source)
      .withConf(configuration)
      .withType(schema)
      .withExtraMetaData(mapOf("event_date" to "2026-01-01"))
      .build()
      .use {
        val first = factory.newGroup().append("bucket", 22L).append("other", "a")
        first.addGroup("nested").append("samples", 4).append("samples", 6)
        it.write(first)
        it.write(factory.newGroup().append("bucket", 11L).append("other", "b"))
        it.write(factory.newGroup().append("bucket", 22L).append("other", "c"))
      }
    return source
  }

  private fun read(path: Path, configuration: Configuration): List<Group> =
    ParquetReader.builder(GroupReadSupport(), path).withConf(configuration).build().use { reader ->
      generateSequence { reader.read() }.toList()
    }

  private fun path(name: String): Path = Path(temp.root.toPath().resolve(name).toUri())
}
