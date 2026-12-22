// Copyright 2026 The Cross-Media Measurement Authors
// Licensed under the Apache License, Version 2.0.

package org.wfanet.measurement.edpaggregator.tools

import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.aead.AeadConfig
import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.Struct
import com.google.protobuf.Value
import com.google.protobuf.util.JsonFormat
import java.io.PrintWriter
import java.net.URI
import java.time.LocalDate
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.system.exitProcess
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeout
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.event_templates.testing.Person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.crypto.tink.withEnvelopeEncryption
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.rawimpressions.RawImpressionFileMetadata
import org.wfanet.measurement.edpaggregator.rawimpressions.UndigestedEvent
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.vidlabeler.ConvertedImpression
import org.wfanet.measurement.edpaggregator.vidlabeler.ImpressionConverter
import org.wfanet.measurement.edpaggregator.vidlabeler.LabeledOutputPublication
import org.wfanet.measurement.edpaggregator.vidlabeler.ModelLineContext
import org.wfanet.measurement.edpaggregator.vidlabeler.PlainVidLabelingSink
import org.wfanet.measurement.edpaggregator.vidlabeler.PopulationAttributeWriter
import org.wfanet.measurement.edpaggregator.vidlabeler.VidAssigner
import org.wfanet.measurement.edpaggregator.vidlabeler.VidLabelerMetrics
import org.wfanet.measurement.edpaggregator.vidlabeler.utils.ActiveWindow
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.ParquetValue
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.virtualpeople.common.LabelerInput
import org.wfanet.virtualpeople.common.LabelerOutput
import org.wfanet.virtualpeople.common.VirtualPersonActivity
import picocli.CommandLine

private const val TEST_PREFIX_ENV = "VID_LABELING_PUBLICATION_SMOKE_TEST_PREFIX"
private val SMOKE_TIMEOUT = 120.seconds

/**
 * Production-sink publication smoke with synthetic events and an ephemeral local test KEK.
 * Exercises GCS generation conditions and sidecar selection without production KMS/data access.
 */
internal class VidLabelingPublicationSmokeRunner(
  private val allowedTestPrefix: String?,
  private val storageClientFactory: (String) -> ConditionalOperationStorageClient,
) {
  suspend fun run(prefix: String): Struct =
    withTimeout(SMOKE_TIMEOUT) {
      val allowed =
        parseTestPrefix(
          requireNotNull(allowedTestPrefix) {
            "$TEST_PREFIX_ENV must name the approved smoke prefix"
          }
        )
      val requested = parseTestPrefix(prefix)
      require(requested == allowed || requested.startsWith("$allowed/")) {
        "--blob-prefix must be within the approved test prefix ($TEST_PREFIX_ENV)"
      }
      val runPrefix = "$requested/${UUID.randomUUID()}"
      val root = SelectedStorageClient.parseBlobUri(runPrefix)
      val bucketClient = storageClientFactory(runPrefix)
      AeadConfig.register()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + UUID.randomUUID()
      val kms =
        FakeKmsClient().apply {
          setAead(
            kekUri,
            KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
              .getPrimitive(RegistryConfiguration.get(), Aead::class.java),
          )
        }
      val population =
        PopulationSpec.newBuilder()
          .addSubpopulations(
            PopulationSpec.SubPopulation.newBuilder()
              .addAttributes(
                ProtoAny.pack(
                  Person.newBuilder()
                    .setGender(Person.Gender.FEMALE)
                    .setAgeGroup(Person.AgeGroup.YEARS_35_TO_54)
                    .setSocialGradeGroup(Person.SocialGradeGroup.C2_D_E)
                    .build()
                )
              )
              .addVidRanges(
                PopulationSpec.VidRange.newBuilder().setStartVid(1L).setEndVidInclusive(1000L)
              )
          )
          .build()
      val populationWriter = PopulationAttributeWriter(TestEvent.getDescriptor(), population)
      val assigner =
        object : VidAssigner {
          override fun assign(input: LabelerInput): LabelerOutput =
            LabelerOutput.newBuilder()
              .addPeople(VirtualPersonActivity.newBuilder().setVirtualPersonId(42L))
              .build()
        }
      val context =
        ModelLineContext(
          "modelProviders/rollout/modelSuites/smoke/modelLines/publication",
          ActiveWindow(1000L, 2000L),
          assigner,
          VidLabelerParams.ModelLineConfig.getDefaultInstance(),
        )
      val converter = ImpressionConverter { _, _ ->
        ConvertedImpression(
          labelerInput = LabelerInput.newBuilder().setTimestampUsec(1500L).build(),
          buildEvent = { TestEvent.getDefaultInstance() },
          populationAttributeWriter = populationWriter,
          entityKeys =
            listOf(
              LabeledImpression.EntityKey.newBuilder()
                .setEntityType("rollout")
                .setEntityId("synthetic")
                .build()
            ),
        )
      }
      val publications = CopyOnWriteArrayList<LabeledOutputPublication>()
      val sinks =
        List(2) {
          PlainVidLabelingSink(
            inputBlobUri = "$runPrefix/input.parquet",
            modelLineContexts = listOf(context),
            impressionConverter = converter,
            fileMetadata = RawImpressionFileMetadata(LocalDate.of(1970, 1, 1)),
            encryptKmsClient = kms,
            encryptKekUri = kekUri,
            outputStorageParams =
              VidLabelerParams.StorageParams.newBuilder()
                .setImpressionsBlobPrefix("$runPrefix/output")
                .build(),
            storageConfig = StorageConfig(),
            dataProvider = "dataProviders/rollout",
            metrics = VidLabelerMetrics(),
            encryptionKeySemaphore = Semaphore(2),
            publicationObserver = { publications += it },
            storageClientFactory = storageClientFactory,
          )
        }
      var records = 0
      try {
        val input = UndigestedEvent(emptyMap<String, ParquetValue>())
        sinks.forEach { it.processBatch(listOf(input)) }
        coroutineScope { sinks.map { sink -> async(Dispatchers.IO) { sink.commit() } }.awaitAll() }
        val blobs = bucketClient.listBlobs(root.key + "/").toList()
        val sidecars = blobs.filter { it.blobKey.endsWith(".metadata.binpb") }
        val data =
          blobs.filter { ".attempt-" in it.blobKey && !it.blobKey.endsWith(".metadata.binpb") }
        check(sidecars.size == 1 && data.size == 2) {
          "Smoke did not produce two competing writes and one sidecar"
        }
        val selected = BlobDetails.parseFrom(sidecars.single().read().flatten())
        val selectedUri = SelectedStorageClient.parseBlobUri(selected.blobUri)
        check(
          selectedUri.scheme == root.scheme &&
            selectedUri.bucket == root.bucket &&
            data.any { it.blobKey == selectedUri.key }
        ) {
          "Sidecar selected an unrelated/missing data object"
        }
        val encrypted =
          storageClientFactory(selected.blobUri)
            .withEnvelopeEncryption(kms, kekUri, selected.encryptedDek.ciphertext)
        val blob = checkNotNull(MesosRecordIoStorageClient(encrypted).getBlob(selectedUri.key))
        val impressions = blob.read().toList().map { LabeledImpression.parseFrom(it) }
        check(impressions.size == 1 && impressions.single().vid == 42L) {
          "Winning data/key pair is invalid"
        }
        check(
          publications.count {
            it.type == LabeledOutputPublication.Type.METADATA_SIDECAR &&
              it.outcome == "already_completed"
          } == 1
        ) {
          "Both writers did not observe the same committed winner"
        }
        records = impressions.size
      } finally {
        sinks.forEach { it.close() }
        val objects = bucketClient.listBlobs(root.key + "/").toList()
        objects.forEach { blob ->
          check(blob.blobKey.startsWith(root.key + "/")) { "Unsafe cleanup scope" }
          blob.delete()
        }
        check(bucketClient.listBlobs(root.key + "/").toList().isEmpty()) {
          "Smoke cleanup incomplete"
        }
      }
      Struct.newBuilder()
        .putFields("status", Value.newBuilder().setStringValue("PASS").build())
        .putFields("competing_writers", Value.newBuilder().setNumberValue(2.0).build())
        .putFields("sidecar_winners", Value.newBuilder().setNumberValue(1.0).build())
        .putFields(
          "decrypted_records",
          Value.newBuilder().setNumberValue(records.toDouble()).build(),
        )
        .putFields("cleanup_complete", Value.newBuilder().setBoolValue(true).build())
        .build()
    }

  private fun parseTestPrefix(value: String): String {
    val uri = URI.create(value)
    val bucket = uri.host
    val path = uri.rawPath?.trimEnd('/').orEmpty()
    require(
      uri.scheme == "gs" &&
        bucket != null &&
        uri.rawAuthority == bucket &&
        uri.rawQuery == null &&
        uri.rawFragment == null &&
        uri.rawPath == uri.path &&
        path.startsWith("/") &&
        path.drop(1).split('/').none { it.isEmpty() || it == "." || it == ".." }
    ) {
      "Smoke requires a GCS bucket and a nonempty, unambiguous object prefix"
    }
    return "gs://$bucket$path"
  }
}

@CommandLine.Command(name = "vid-labeling-publication-smoke", mixinStandardHelpOptions = true)
class VidLabelingPublicationSmoke
private constructor(
  private val allowedTestPrefix: String?,
  private val storageClientFactory: (String, String) -> ConditionalOperationStorageClient,
  private val out: PrintWriter,
) : Runnable {
  @CommandLine.Option(names = ["--blob-prefix"], required = true)
  private lateinit var prefix: String
  @CommandLine.Option(names = ["--project"], required = true) private lateinit var project: String

  override fun run() = runBlocking {
    val result =
      VidLabelingPublicationSmokeRunner(allowedTestPrefix) { uri ->
          storageClientFactory(uri, project)
        }
        .run(prefix)
    out.println(JsonFormat.printer().omittingInsignificantWhitespace().print(result))
  }

  companion object {
    @JvmStatic
    fun main(args: Array<String>) {
      val status =
        main(
          args,
          System.getenv(TEST_PREFIX_ENV),
          { uri, project ->
            SelectedStorageClient(SelectedStorageClient.parseBlobUri(uri), projectId = project)
              .underlyingClient
          },
          PrintWriter(System.out, true),
          PrintWriter(System.err, true),
        )
      if (status != 0) exitProcess(status)
    }

    internal fun main(
      args: Array<String>,
      allowedTestPrefix: String?,
      storageClientFactory: (String, String) -> ConditionalOperationStorageClient,
      out: PrintWriter,
      err: PrintWriter,
    ): Int =
      CommandLine(VidLabelingPublicationSmoke(allowedTestPrefix, storageClientFactory, out))
        .setOut(out)
        .setErr(err)
        .execute(*args)
  }
}
