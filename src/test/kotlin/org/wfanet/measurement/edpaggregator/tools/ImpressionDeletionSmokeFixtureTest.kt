// Copyright 2026 The Cross-Media Measurement Authors
// SPDX-License-Identifier: Apache-2.0

package org.wfanet.measurement.edpaggregator.tools

import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.aead.AeadConfig
import java.nio.file.Path
import java.time.LocalDate
import java.util.UUID
import kotlin.test.assertContains
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.apache.parquet.schema.MessageType
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.edpaggregator.impressionscrub.ParquetReferenceBucketScrubber
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetKmsClient

class ImpressionDeletionSmokeFixtureTest {
  @get:Rule val temp = TemporaryFolder()
  private val date = LocalDate.of(2026, 12, 1)
  private val key = "fake-kms://test"
  private val kms = FakeKmsClient().apply { setAead(key, createAead()) }
  private val fixture = ImpressionDeletionSmokeFixture(UUID(0L, 0L))

  @Test
  fun `decrypted verification accepts the worker rewrite and preserves the source footer`() =
    runBlocking<Unit> {
      val input = temp.root.toPath().resolve("input.parquet")
      val output = temp.root.toPath().resolve("output.parquet")
      fixture.write(input, date, key, kms)
      rewrite(input, output, setOf("reference_bucket", "secondary_user_id"))
      fixture.verify(output, date, kms)
      assertFailsWith<IllegalStateException> { fixture.verify(output, date.plusDays(1), kms) }
    }

  @Test
  fun `an archive must preserve its own rows`() =
    runBlocking<Unit> {
      val live = temp.root.toPath().resolve("live.parquet")
      val archived = temp.root.toPath().resolve("archived.parquet")
      val liveOutput = temp.root.toPath().resolve("live-cleaned.parquet")
      val archivedOutput = temp.root.toPath().resolve("archived-cleaned.parquet")
      val identities = setOf("reference_bucket", "secondary_user_id")
      fixture.write(live, date, key, kms)
      fixture.write(archived, date, key, kms, archived = true)
      rewrite(live, liveOutput, identities)
      rewrite(archived, archivedOutput, identities)

      fixture.verify(liveOutput, date, kms)
      fixture.verify(archivedOutput, date, kms, archived = true)
      assertFailsWith<IllegalStateException> {
        fixture.verify(liveOutput, date, kms, archived = true)
      }
      assertFailsWith<IllegalStateException> { fixture.verify(archivedOutput, date, kms) }
    }

  @Test
  fun `a successful rewrite of only the matching reference bucket is insufficient`() =
    runBlocking<Unit> {
      val input = temp.root.toPath().resolve("input.parquet")
      val output = temp.root.toPath().resolve("output.parquet")
      fixture.write(input, date, key, kms)
      rewrite(input, output, setOf("reference_bucket"))
      assertFailsWith<IllegalStateException> { fixture.verify(output, date, kms) }
    }

  @Test
  fun `correct row contents are insufficient if output columns are plaintext`() =
    runBlocking<Unit> {
      val input = temp.root.toPath().resolve("input.parquet")
      val output = temp.root.toPath().resolve("output.parquet")
      val plain = temp.root.toPath().resolve("plaintext.parquet")
      fixture.write(input, date, key, kms)
      rewrite(input, output, setOf("reference_bucket", "secondary_user_id"))
      val outputPath = HadoopPath(output.toUri())
      ParquetReader.builder(GroupReadSupport(), outputPath)
        .withConf(encryptionConfiguration())
        .build()
        .use { reader ->
          val first = checkNotNull(reader.read())
          ExampleParquetWriter.builder(HadoopPath(plain.toUri()))
            .withType(first.type as MessageType)
            .withExtraMetaData(mapOf("event_date" to date.toString()))
            .build()
            .use { writer ->
              writer.write(first)
              generateSequence { reader.read() }.forEach(writer::write)
            }
        }
      assertFailsWith<IllegalStateException> { fixture.verify(plain, date, kms) }
    }

  @Test
  fun `correct rows with only the campaign column encrypted are rejected`() =
    runBlocking<Unit> {
      val input = temp.root.toPath().resolve("input.parquet")
      val output = temp.root.toPath().resolve("output.parquet")
      val mixed = temp.root.toPath().resolve("mixed.parquet")
      fixture.write(input, date, key, kms)
      rewrite(input, output, setOf("reference_bucket", "secondary_user_id"))

      // Parquet separates the column key alias from its column names with a colon.
      val alias = "campaign-key"
      val kmsWithAlias =
        object : KmsClient by kms {
          override fun doesSupport(keyUri: String?): Boolean =
            keyUri == alias || kms.doesSupport(keyUri)

          override fun getAead(keyUri: String?): Aead =
            kms.getAead(if (keyUri == alias) key else keyUri)
        }
      val mixedConfig =
        Configuration().apply {
          ParquetKmsClient.register(this, ParquetEncryptionConfig(kmsProvider = { kmsWithAlias }))
          set("parquet.encryption.footer.key", key)
          set("parquet.encryption.column.keys", "$alias:campaign_id")
          setBoolean("parquet.encryption.plaintext.footer", true)
        }
      ParquetReader.builder(GroupReadSupport(), HadoopPath(output.toUri()))
        .withConf(encryptionConfiguration())
        .build()
        .use { reader ->
          val first = checkNotNull(reader.read())
          ExampleParquetWriter.builder(HadoopPath(mixed.toUri()))
            .withConf(mixedConfig)
            .withType(first.type as MessageType)
            .withExtraMetaData(mapOf("event_date" to date.toString()))
            .build()
            .use { writer ->
              writer.write(first)
              generateSequence { reader.read() }.forEach(writer::write)
            }
        }
      val failure =
        assertFailsWith<IllegalStateException> { fixture.verify(mixed, date, kmsWithAlias) }
      assertContains(
        checkNotNull(failure.message),
        "Every synthetic Parquet column chunk must be encrypted",
      )
    }

  private suspend fun rewrite(input: Path, output: Path, identities: Set<String>) {
    val config = encryptionConfiguration()
    val scrubber = ParquetReferenceBucketScrubber(config, config)
    check(
      scrubber.stage(
        HadoopPath(input.toUri()),
        HadoopPath(output.toUri()),
        "reference_bucket",
        setOf(fixture.referenceBucketsCsv.lineSequence().elementAt(1)),
        identityColumns = identities,
      )
    )
  }

  private fun encryptionConfiguration() =
    Configuration().apply {
      set("parquet.encryption.uniform.key", key)
      setBoolean("parquet.encryption.plaintext.footer", true)
      ParquetKmsClient.register(this, ParquetEncryptionConfig(kmsProvider = { kms }))
    }

  private fun createAead(): Aead {
    AeadConfig.register()
    return KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      .getPrimitive(RegistryConfiguration.get(), Aead::class.java)
  }
}
