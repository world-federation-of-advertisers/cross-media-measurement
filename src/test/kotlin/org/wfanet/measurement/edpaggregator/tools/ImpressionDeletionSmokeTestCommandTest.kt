// Copyright 2026 The Cross-Media Measurement Authors
// SPDX-License-Identifier: Apache-2.0

package org.wfanet.measurement.edpaggregator.tools

import com.google.api.gax.paging.Page
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import java.io.PrintWriter
import java.io.StringWriter
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever

class ImpressionDeletionSmokeTestCommandTest {
  @get:Rule val temp = TemporaryFolder()

  @Test
  fun `entry point requires exactly one archive action before reading storage`() {
    assertEquals(2, runCli().first)
    assertEquals(2, runCli("--purge-archived-files", "--delete-archived-files").first)
  }

  @Test
  fun `entry point rejects a zero operation timeout before reading storage`() {
    val (status, error) = runCli("--delete-archived-files", "--operation-timeout=PT0S")
    assertNotEquals(0, status)
    assertContains(error, "--operation-timeout must be at least one millisecond")
  }

  @Test
  fun `entry point rejects an unverified fixture bucket before seeding`() {
    val storage: Storage = mock()
    val labeler =
      temp.newFile("labeling.textproto").apply {
        writeText(
          """
          configs {
            data_provider: "dataProviders/synthetic"
            model_line_configs {
              key: "line"
              value {
                labeler_input_field_mapping {
                  field_path: "event_id.id"
                  scalar { column: "event_id" }
                }
                labeler_input_field_mapping {
                  field_path: "profile_info.logged_in_id_user_info.user_id"
                  scalar { column: "secondary_user_id" }
                }
                labeler_input_field_mapping {
                  field_path: "profile_info.logged_in_id_user_info.user_id_fingerprint"
                  scalar { column: "reference_bucket" }
                }
              }
            }
          }
          """
            .trimIndent()
        )
      }
    val config =
      """
      providers=synthetic
      vid-labeling-config=${labeler.absolutePath}
      input-prefix=gs://request/stage
      synthetic.event-id-columns=event_id
      synthetic.raw-prefix=gs://fixture/raw
      synthetic.managed-raw-prefix=gs://fixture/managed
      synthetic.private-stage=gs://fixture/stage
      synthetic.archive-prefix=gs://fixture/archives
      verified-no-soft-delete-buckets=other-bucket
      """
        .trimIndent()
        .encodeToByteArray()
    val id = BlobId.of("config", "scrub.properties")
    val blob: Blob = mock()
    whenever(blob.blobId).thenReturn(id)
    whenever(blob.size).thenReturn(config.size.toLong())
    whenever(storage.get(id)).thenReturn(blob)
    whenever(storage.readAllBytes(id, Storage.BlobSourceOption.generationMatch()))
      .thenReturn(config)

    val (status, error) = runCli("--delete-archived-files", storageClient = { storage })
    assertNotEquals(0, status)
    assertContains(error, "Add the independently verified fixture bucket")
    assertEquals(listOf(labeler.name), temp.root.list()?.toList())
  }

  @Test
  fun `whole archive verification rejects a prior run outside this run's objects`() {
    val storage: Storage = mock()
    val page: Page<Blob> = mock()
    whenever(page.iterateAll()).thenReturn(listOf(mock()))
    whenever(
        storage.list(
          BUCKET,
          Storage.BlobListOption.prefix("archives/raw/"),
          Storage.BlobListOption.versions(true),
        )
      )
      .thenReturn(page)

    val error =
      assertFailsWith<IllegalStateException> {
        verifyEmptyPrivateArchives(storage, ARCHIVES, includeRanks = false) {
          error("Regular objects must be caught without the policy fallback")
        }
      }
    assertContains(checkNotNull(error.message), "A private raw archive is still present")
  }

  @Test
  fun `whole archive verification checks recoverable ranks when requested`() {
    val storage: Storage = mock()
    val empty: Page<Blob> = mock()
    val recoverable: Page<Blob> = mock()
    whenever(empty.iterateAll()).thenReturn(emptyList())
    whenever(recoverable.iterateAll()).thenReturn(listOf(mock()))
    for (prefix in listOf("archives/raw/", "archives/ranks/")) {
      whenever(
          storage.list(
            BUCKET,
            Storage.BlobListOption.prefix(prefix),
            Storage.BlobListOption.versions(true),
          )
        )
        .thenReturn(empty)
      whenever(
          storage.list(
            BUCKET,
            Storage.BlobListOption.prefix(prefix),
            Storage.BlobListOption.softDeleted(true),
          )
        )
        .thenReturn(if (prefix == "archives/raw/") empty else recoverable)
    }
    verifyEmptyPrivateArchives(storage, ARCHIVES, includeRanks = false) {
      error("Unexpected policy check")
    }

    val error =
      assertFailsWith<IllegalStateException> {
        verifyEmptyPrivateArchives(storage, ARCHIVES, includeRanks = true) {
          error("Unexpected policy check")
        }
      }
    assertContains(checkNotNull(error.message), "A private ranks archive is still recoverable")
  }

  @Test
  fun `an unsupported soft delete listing still requires a verified policy`() {
    val storage: Storage = mock()
    val empty: Page<Blob> = mock()
    whenever(empty.iterateAll()).thenReturn(emptyList())
    val prefix = Storage.BlobListOption.prefix("archives/raw/")
    whenever(storage.list(BUCKET, prefix, Storage.BlobListOption.versions(true))).thenReturn(empty)
    whenever(storage.list(BUCKET, prefix, Storage.BlobListOption.softDeleted(true)))
      .thenThrow(StorageException(400, "Soft-delete listing is unavailable"))

    val error =
      assertFailsWith<IllegalArgumentException> {
        verifyEmptyPrivateArchives(storage, ARCHIVES, includeRanks = false) {
          throw IllegalArgumentException("Bucket is not verified")
        }
      }
    assertEquals("Bucket is not verified", error.message)
    var policyChecks = 0
    verifyEmptyPrivateArchives(storage, ARCHIVES, includeRanks = false) { policyChecks++ }
    assertEquals(1, policyChecks)
  }

  private fun runCli(
    vararg extra: String,
    storageClient: () -> Storage = { error("Invalid flags must not read storage") },
  ): Pair<Int, String> {
    val err = StringWriter()
    val status =
      main(
        arrayOf(
          "--metadata-storage-public-api-target=localhost:1234",
          "--secure-computation-public-api-target=localhost:1235",
          "--tls-cert-file=cert.pem",
          "--tls-key-file=key.pem",
          "--cert-collection-file=roots.pem",
          "--data-provider=dataProviders/synthetic",
          "--scrub-storage-config=gs://config/scrub.properties",
          "--kek-uri=gcp-kms://test",
          "--first-event-date=2025-01-01",
          "--artifacts-directory=${temp.root}",
          *extra,
        ),
        ImpressionDeletionSmokeTestCommand(storageClient),
        out = PrintWriter(StringWriter()),
        err = PrintWriter(err),
      )
    check(!err.toString().contains("Invalid flags must not read storage"))
    return status to err.toString()
  }

  companion object {
    private const val BUCKET = "fixture"
    private const val ARCHIVES = "gs://fixture/archives"
  }
}
