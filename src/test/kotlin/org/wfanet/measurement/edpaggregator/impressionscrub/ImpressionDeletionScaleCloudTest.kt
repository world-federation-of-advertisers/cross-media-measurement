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

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageOptions
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import java.io.File
import java.net.URI
import java.nio.file.Files
import java.time.Duration
import java.time.Instant
import java.util.Properties
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.runBlocking
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixture.Companion.SCALE_ROWS
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixture.Companion.pollCloudFixture
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixture.Companion.scaleMatches
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.Companion.PROVIDER
import org.wfanet.measurement.edpaggregator.tools.ImpressionDeletionFileVerification
import org.wfanet.measurement.edpaggregator.tools.ImpressionScrubCommand
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionTask
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.getImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetKmsClient
import picocli.CommandLine

/** Opt-in benchmark of the deployed synthetic deletion fixture in dev. */
class ImpressionDeletionScaleCloudTest {
  @get:Rule val temp = TemporaryFolder()

  @Test
  fun `benchmark deletion of synthetic impressions`() = runBlocking {
    check(System.getenv("IMPRESSION_SCRUB_CLOUD_ENVIRONMENT") == "dev")
    val count =
      requireNotNull(System.getenv("IMPRESSION_DELETION_SCALE_FILES")?.toIntOrNull()) {
        "Set the benchmark file count through the dev runner"
      }
    require(count in 500..20_000)
    val binding = ImpressionScrubCloudFixtureBinding.DEV
    val input =
      Properties().apply {
        File(checkNotNull(System.getenv("IMPRESSION_SCRUB_CLOUD_FIXTURE"))).inputStream().use {
          load(it)
        }
      }
    val settings = binding.seedSettings(input)
    fun setting(key: String) = checkNotNull(settings.getProperty(key))
    fun credential(key: String) = File(setting(key))

    val storage = StorageOptions.getDefaultInstance().service
    val fixture = ImpressionScrubCloudFixture(binding)
    val seedStart = Instant.now()
    val run = fixture.seed(storage, settings, temp.newFolder(), count)
    val seeded = Instant.now()
    val sourceBytes = run.scaleFiles.sumOf { it.registration.sizeBytes }
    println(
      "Seeded $count files, $SCALE_ROWS rows/file, $sourceBytes bytes in ${Duration.between(seedStart, seeded)}"
    )

    val cert = credential("cert-file")
    val key = credential("key-file")
    val metadataRoots = credential("metadata-cert-collection-file")
    val controlPlaneRoots = credential("cert-collection-file")
    val cliRoots = temp.newFile()
    ImpressionScrubCloudFixtureBinding.writeCliTrustBundle(
      cliRoots,
      controlPlaneRoots,
      metadataRoots,
    )
    val catalog =
      buildMutualTlsChannel(binding.catalog, SigningCerts.fromPemFiles(cert, key, metadataRoots))
    val controlPlane =
      buildMutualTlsChannel(
        binding.controlPlane,
        SigningCerts.fromPemFiles(cert, key, controlPlaneRoots),
      )
    try {
      val kms = GcpKmsClient().withDefaultCredentials()
      val parquetConf =
        Configuration().apply {
          ParquetKmsClient.register(this, ParquetEncryptionConfig(kmsProvider = { kms }))
        }
      val csv =
        temp.newFile().apply {
          writeBytes(
            kms
              .getAead(binding.kek)
              .encrypt("reference_bucket\nerase-${run.id}\n".encodeToByteArray(), byteArrayOf())
          )
        }
      val config = ImpressionScrubConfiguration.load(storage, binding.configUri)
      val id = UUID.randomUUID()
      val deletionName = "$PROVIDER/impressionDeletions/impression-scrub-$id"
      val submitStart = Instant.now()
      println("Submitting deletion $deletionName at $submitStart (seed ${run.id})")
      val command = CommandLine(ImpressionScrubCommand(storage, config))
      check(
        command.execute(
          "--secure-computation-public-api-target=${binding.controlPlane}",
          "--metadata-storage-public-api-target=${binding.catalog}",
          "--tls-cert-file=$cert",
          "--tls-key-file=$key",
          "--cert-collection-file=$cliRoots",
          "--data-provider=$PROVIDER",
          "--scrub-storage-config=${binding.configUri}",
          "--request-id=$id",
          "--input-file=$csv",
          "--input-format=edp-kms",
          "--reference-bucket-column=rank_user_id",
          "--purge-rank-maps",
        ) == 0
      ) {
        "Could not submit $deletionName"
      }

      val deletions = ImpressionDeletionServiceCoroutineStub(catalog)
      awaitCompletion(deletions, deletionName)
      val finished = Instant.now()
      println("Deletion succeeded in ${Duration.between(submitStart, finished)}")

      val workItems = WorkItemsCoroutineStub(controlPlane)
      val planTask = ImpressionDeletionTasks.plan(deletionName)
      val planId = ImpressionDeletionTasks.id(planTask)
      val stage = URI.create(setting("private-staging-prefix"))
      val manifestPrefix =
        ObjectPrefix(stage.host, stage.path.removePrefix("/"))
          .child("deletion-manifests")
          .child(planId)
      val manifests =
        ImpressionDeletionManifests(GcsImpressionDeletionManifestObjects(storage, manifestPrefix))
      val plan = checkNotNull(manifests.getPlan()) { "The benchmark deletion has no sealed plan" }
      val expectedVersions =
        (run.controlFiles.asSequence() + run.scaleFiles.asSequence().map { it.registration })
          .map { ScrubObjectVersion(it.blobUri, it.blobGeneration) }
          .toSet()
      val plannedVersions = buildSet {
        for (index in 0 until plan.dispatch.batchCount) {
          for (version in manifests.loadBatch(plan, index).files) {
            check(add(version)) { "The sealed plan repeats $version" }
          }
        }
      }
      check(plannedVersions == expectedVersions) {
        "The sealed plan differs from this fixture. " +
          "Missing: ${(expectedVersions - plannedVersions).take(5)}. " +
          "Unexpected: ${(plannedVersions - expectedVersions).take(5)}."
      }
      println(
        "Sealed plan covers exactly $count benchmark files and ${run.controlFiles.size} control files"
      )
      val planner = workItem(workItems, planTask)
      val staged =
        List(plan.dispatch.batchCount) { index ->
          workItem(workItems, ImpressionDeletionTasks.batch(deletionName, index))
        }
      val rank = workItem(workItems, ImpressionDeletionTasks.cleanRanks(deletionName))
      val publication = workItem(workItems, ImpressionDeletionTasks.apply(deletionName))
      val firstStage = staged.minOf { it.createTime.seconds }
      val lastStage = staged.maxOf { it.updateTime.seconds }
      println("Plan WorkItem: ${planner.updateTime.seconds - planner.createTime.seconds}s")
      println("Rank WorkItem: ${rank.updateTime.seconds - rank.createTime.seconds}s")
      println(
        "Raw batch creation through last completion: ${lastStage - firstStage}s (${staged.size} batches)"
      )
      println(
        "Final publication and cleanup WorkItem: ${publication.updateTime.seconds - publication.createTime.seconds}s"
      )

      verifyFiles(
        storage,
        RawImpressionUploadFileServiceCoroutineStub(catalog),
        run.scaleFiles,
        parquetConf,
      )
      println("Verification finished in ${Duration.between(finished, Instant.now())}")
      fixture.cleanupVerifiedRun(storage, run.id)
    } finally {
      catalog.shutdownNow()
      controlPlane.shutdownNow()
    }
  }

  private suspend fun awaitCompletion(
    deletions: ImpressionDeletionServiceCoroutineStub,
    name: String,
  ) {
    var last = ImpressionDeletion.State.STATE_UNSPECIFIED
    pollCloudFixture(Duration.ofHours(2)) {
      val state =
        deletions
          .withDeadlineAfter(30, TimeUnit.SECONDS)
          .getImpressionDeletion(getImpressionDeletionRequest { this.name = name })
          .state
      if (state != last) println("${Instant.now()} $name: $state")
      last = state
      when (state) {
        ImpressionDeletion.State.SUCCEEDED -> Unit
        ImpressionDeletion.State.RANKS_CLEANED,
        ImpressionDeletion.State.PREPARING,
        ImpressionDeletion.State.APPLYING -> null
        else -> error("Unexpected benchmark deletion state $state for $name")
      }
    }
  }

  private suspend fun workItem(
    workItems: WorkItemsCoroutineStub,
    task: ImpressionDeletionTask,
  ): WorkItem {
    val name = "workItems/${ImpressionDeletionTasks.id(task)}"
    return pollCloudFixture(Duration.ofMinutes(2)) {
      val result =
        workItems
          .withDeadlineAfter(30, TimeUnit.SECONDS)
          .getWorkItem(getWorkItemRequest { this.name = name })
      check(result.state != WorkItem.State.FAILED) { "$name failed" }
      result.takeIf { it.state == WorkItem.State.SUCCEEDED }
    }
  }

  private suspend fun verifyFiles(
    storage: Storage,
    files: RawImpressionUploadFileServiceCoroutineStub,
    seeded: List<ImpressionScrubCloudFixture.ScaleFile>,
    parquetConf: Configuration,
  ) {
    val samples =
      seeded
        .chunked((seeded.size + 2) / 3)
        .flatMap { cohort -> cohort.distinctBy { scaleMatches(it.index) }.map { it.index } }
        .toSet()
    for ((parent, group) in
      seeded.groupBy { it.registration.name.substringBeforeLast("/files/") }) {
      val current = mutableMapOf<String, RawImpressionUploadFile>()
      var token = ""
      do {
        val page =
          files
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .listRawImpressionUploadFiles(
              listRawImpressionUploadFilesRequest {
                this.parent = parent
                pageSize = 100
                pageToken = token
              }
            )
        current.putAll(page.rawImpressionUploadFilesList.associateBy { it.name })
        token = page.nextPageToken
      } while (token.isNotEmpty())
      check(current.size == group.size)
      for ((index, original) in group) {
        val file = current.getValue(original.name)
        val matches = scaleMatches(index)
        check(file.blobUri == original.blobUri && file.sizeBytes > 0)
        check((file.blobGeneration != original.blobGeneration) == (matches > 0)) {
          "Unexpected catalog generation for ${file.name}: ${file.blobGeneration}"
        }
        if (index !in samples) continue
        val uri = java.net.URI(file.blobUri)
        val blob = checkNotNull(storage.get(BlobId.of(uri.host, uri.path.removePrefix("/"))))
        check(blob.generation == file.blobGeneration && blob.size == file.sizeBytes)
        val local = temp.newFile()
        try {
          ImpressionDeletionFileVerification.downloadParquet(storage, blob, local.toPath())
          ParquetReader.builder(GroupReadSupport(), Path(local.toURI()))
            .withConf(parquetConf)
            .build()
            .use { reader ->
              for (rowIndex in 0 until SCALE_ROWS) {
                val row = checkNotNull(reader.read())
                check(row.getString("event_id", 0) == "$index-$rowIndex")
                val expected = if (rowIndex < matches) 0 else 1
                check(row.getFieldRepetitionCount("rank_user_id") == expected)
                check(row.getFieldRepetitionCount("reference_bucket") == expected)
              }
              check(reader.read() == null)
            }
        } finally {
          Files.deleteIfExists(local.toPath())
        }
      }
    }
    println(
      "Verified all ${seeded.size} catalog generations and ${samples.size} encrypted Parquet files"
    )
  }
}
