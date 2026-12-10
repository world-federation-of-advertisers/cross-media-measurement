// Copyright 2026 The Cross-Media Measurement Authors
// SPDX-License-Identifier: Apache-2.0

package org.wfanet.measurement.edpaggregator.tools

import com.google.crypto.tink.KmsClient
import java.nio.file.Path
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.HadoopReadOptions
import org.apache.parquet.crypto.ParquetCryptoRuntimeException
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.MessageTypeParser
import org.apache.parquet.schema.Type
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetKmsClient

/** The small, fixed Parquet contract for a market's dedicated synthetic provider. */
class ImpressionDeletionSmokeFixture(runId: UUID) {
  private val matchedId = 2_200_000_000L + (runId.leastSignificantBits and 0x3fffffff)
  val referenceBucketsCsv = "reference_bucket\n$matchedId\n"
  val targetUserId = "smoke-$runId-delete"
  val controlUserId = "smoke-$runId-keep"
  private val campaignId = "smoke-campaign"
  private val schema =
    MessageTypeParser.parseMessageType(
      """
    message impressions {
      required binary event_id (STRING);
      required int64 event_time_usec;
      required binary campaign_id (STRING);
      required int64 reference_bucket (UINT_64);
      required binary secondary_user_id (STRING);
    }
    """
        .trimIndent()
    )

  private data class Row(
    val eventId: String,
    val eventTime: Long,
    val campaignId: String,
    val referenceBucket: Long?,
    val userId: String?,
  )

  private fun rows(date: LocalDate): List<Row> {
    val start = date.atStartOfDay().toEpochSecond(ZoneOffset.UTC) * 1_000_000
    return listOf(
      Row("$targetUserId-$date", start, campaignId, matchedId, targetUserId),
      Row("$controlUserId-$date", start + 1_000_000, campaignId, matchedId + 1, controlUserId),
    )
  }

  fun write(path: Path, date: LocalDate, keyUri: String, kms: KmsClient) {
    val conf =
      configuration(kms).apply {
        set("parquet.encryption.uniform.key", keyUri)
        setBoolean("parquet.encryption.plaintext.footer", true)
      }
    val groups = SimpleGroupFactory(schema)
    ExampleParquetWriter.builder(HadoopPath(path.toUri()))
      .withType(schema)
      .withConf(conf)
      .withExtraMetaData(mapOf("event_date" to date.toString()))
      .build()
      .use { writer ->
        for (row in rows(date)) {
          writer.write(
            groups
              .newGroup()
              .append("event_id", row.eventId)
              .append("event_time_usec", row.eventTime)
              .append("campaign_id", row.campaignId)
              .append("reference_bucket", checkNotNull(row.referenceBucket))
              .append("secondary_user_id", checkNotNull(row.userId))
          )
        }
      }
  }

  /**
   * Reads every field. Fails if a targeted field was missed, other data changed, or PME was lost.
   */
  fun verify(path: Path, date: LocalDate, kms: KmsClient) {
    val hadoopPath = HadoopPath(path.toUri())
    val conf = configuration(kms)
    ParquetFileReader.open(
        HadoopInputFile.fromPath(hadoopPath, conf),
        HadoopReadOptions.builder(conf, hadoopPath).build(),
      )
      .use { reader ->
        val footer = reader.footer
        val metadata = footer.fileMetaData
        val decryptor = metadata.fileDecryptor?.takeUnless { it.plaintextFile() }
        check(
          footer.blocks.isNotEmpty() &&
            footer.blocks.all { block ->
              block.columns.size == metadata.schema.columns.size &&
                block.columns.all { chunk ->
                  // Chunk metadata detects column-key encryption. The footer-key flag lives in
                  // the reader's decryption setup even when the chunk's metadata is already clear.
                  chunk.isEncrypted || decryptor?.getColumnSetup(chunk.path)?.isEncrypted == true
                }
            }
        ) {
          "Every synthetic Parquet column chunk must be encrypted"
        }
        check(metadata.keyValueMetaData["event_date"] == date.toString()) {
          "The rewritten fixture has a different event date"
        }
        check(
          metadata.schema.fields.size == schema.fields.size &&
            metadata.schema.fields.zip(schema.fields).all { (actual, original) ->
              val repetition =
                if (original.name in setOf(REFERENCE_BUCKET, USER_ID)) Type.Repetition.OPTIONAL
                else original.repetition
              actual.isPrimitive &&
                actual.name == original.name &&
                actual.repetition == repetition &&
                actual.asPrimitiveType().primitiveTypeName ==
                  original.asPrimitiveType().primitiveTypeName &&
                actual.logicalTypeAnnotation == original.logicalTypeAnnotation
            }
        ) {
          "The rewritten schema differs beyond making identity fields nullable"
        }
      }
    val expected =
      rows(date).map { row ->
        if (row.userId == targetUserId) row.copy(referenceBucket = null, userId = null) else row
      }
    val actual =
      ParquetReader.builder(GroupReadSupport(), hadoopPath).withConf(conf).build().use { reader ->
        // A third row is enough to prove that the row count changed.
        generateSequence { reader.read() }
          .take(expected.size + 1)
          .map { row ->
            Row(
              row.getString("event_id", 0),
              row.getLong("event_time_usec", 0),
              row.getString("campaign_id", 0),
              if (row.getFieldRepetitionCount("reference_bucket") == 0) null
              else row.getLong("reference_bucket", 0),
              if (row.getFieldRepetitionCount("secondary_user_id") == 0) null
              else row.getString("secondary_user_id", 0),
            )
          }
          .toList()
      }
    check(actual == expected) { "The deleted identities or preserved impression fields differ" }
    try {
      ParquetReader.builder(GroupReadSupport(), hadoopPath)
        .withConf(Configuration(false))
        .build()
        .use { it.read() }
    } catch (_: ParquetCryptoRuntimeException) {
      return
    }
    error("The rewritten fixture is readable without KMS")
  }

  private fun configuration(kms: KmsClient) =
    Configuration().apply {
      ParquetKmsClient.register(this, ParquetEncryptionConfig(kmsProvider = { kms }))
    }

  companion object {
    const val REFERENCE_BUCKET = "reference_bucket"
    const val USER_ID = "secondary_user_id"
  }
}
