// Copyright 2026 The Cross-Media Measurement Authors
// SPDX-License-Identifier: Apache-2.0

package org.wfanet.measurement.edpaggregator.tools

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.cloud.storage.StorageOptions
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.protobuf.ByteString
import io.grpc.Channel
import java.io.PrintWriter
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.security.MessageDigest
import java.time.Duration
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.Base64
import java.util.HexFormat
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.TlsFlags
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubConfiguration
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigestExtractor
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.GetImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequestKt.filter as uploadFilter
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadFileRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsRequest
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import picocli.CommandLine
import picocli.CommandLine.ArgGroup
import picocli.CommandLine.Command
import picocli.CommandLine.Mixin
import picocli.CommandLine.Model.CommandSpec
import picocli.CommandLine.Option
import picocli.CommandLine.Spec

private const val FIXTURE_LABEL = "edpa-deletion-fixture"
private const val ARCHIVE_ORIGIN = "edpa-archive-origin"
private const val FILE_SIZE_LIMIT = 16L * 1024 * 1024
private const val PAGE_SIZE = 25

@Command(
  name = "impression-deletion-smoke-test",
  description = ["Tests a market's deployed deletion lane with an isolated synthetic EDP."],
  mixinStandardHelpOptions = true,
)
internal class ImpressionDeletionSmokeTestCommand(
  private val storageClient: () -> Storage = { StorageOptions.getDefaultInstance().service }
) : Callable<Int> {
  @Mixin private lateinit var tls: TlsFlags
  @Spec private lateinit var spec: CommandSpec
  @Option(names = ["--metadata-storage-public-api-target"], required = true)
  private lateinit var metadataTarget: String
  @Option(names = ["--metadata-storage-public-api-cert-host"])
  private var metadataHost: String? = null
  @Option(names = ["--secure-computation-public-api-target"], required = true)
  private lateinit var workItemsTarget: String
  @Option(names = ["--secure-computation-public-api-cert-host"])
  private var workItemsHost: String? = null
  @Option(names = ["--data-provider"], required = true) private lateinit var provider: String
  @Option(names = ["--scrub-storage-config"], required = true)
  private lateinit var configUri: String
  @Option(names = ["--kek-uri"], required = true) private lateinit var kekUri: String
  @Option(names = ["--first-event-date"], required = true) private lateinit var firstDate: LocalDate
  @Option(names = ["--artifacts-directory"], required = true) private lateinit var artifacts: Path
  @Option(names = ["--purge-rank-maps"]) private var purgeRanks = false

  @Option(
    names = ["--operation-timeout"],
    defaultValue = "PT30M",
    description =
      [
        "Maximum wait for both uploads, and separately for deletion (ISO-8601, default: \${DEFAULT-VALUE})."
      ],
  )
  private lateinit var operationTimeout: Duration
  @ArgGroup(exclusive = true, multiplicity = "1")
  private lateinit var archive: ImpressionScrubCommand.ArchiveOptions

  override fun call(): Int {
    require(archive.purge != archive.delete) { "Choose exactly one archive option" }
    val providerId = provider.removePrefix("dataProviders/")
    require(
      provider == "dataProviders/$providerId" && providerId.matches(Regex("[A-Za-z0-9_-]{1,63}"))
    ) {
      "Expected the resource name of the synthetic DataProvider"
    }
    require(configUri.startsWith("gs://") && kekUri.startsWith("gcp-kms://")) {
      "Use the deployed GCS storage configuration and a Cloud KMS key"
    }
    require(!firstDate.plusDays(1).isAfter(LocalDate.now(ZoneOffset.UTC))) {
      "Both synthetic event dates must be today or earlier (UTC)"
    }
    require(Files.isDirectory(artifacts)) { "Create a private artifacts directory first" }
    require(operationTimeout.toMillis() > 0L) {
      "--operation-timeout must be at least one millisecond"
    }
    val storage = storageClient()
    val config = ImpressionScrubConfiguration.load(storage, configUri)
    val paths = FixturePaths.load(storage, config, providerId, purgeRanks)
    val ranksByLine = config.rankUserIdColumns[provider].orEmpty()
    if (purgeRanks) {
      require(ImpressionDeletionSmokeFixture.USER_ID in ranksByLine.values) {
        "The fixture must use secondary_user_id as the memoized model's rank key"
      }
    }
    AeadConfig.register()
    StreamingAeadConfig.register()
    val kms = GcpKmsClient().withDefaultCredentials()
    val runId = UUID.randomUUID()
    val request = artifacts.resolve("$runId.csv.enc")
    val fixture = ImpressionDeletionSmokeFixture(runId)
    val output = spec.commandLine().out
    val certs = SigningCerts.fromPemFiles(tls.certFile, tls.privateKeyFile, tls.certCollectionFile)
    val channel = buildMutualTlsChannel(metadataTarget, certs, metadataHost)
    try {
      runBlocking {
        val smoke = MarketSmoke(storage, kms, channel, paths, fixture, output)
        val days = listOf(firstDate, firstDate.plusDays(1))
        smoke.checkEmptyDates(days)
        Files.write(
          request,
          kms
            .getAead(kekUri)
            .encrypt(fixture.referenceBucketsCsv.encodeToByteArray(), byteArrayOf()),
          StandardOpenOption.CREATE_NEW,
        )
        val files = days.map { smoke.upload(runId, it, kekUri) }
        val uploads =
          withTimeout(operationTimeout.toMillis()) {
            files.map { smoke.waitForUpload(provider, it) }
          }
        val beforeRanks = if (purgeRanks) smoke.readRanks(uploads.map { it.upload }) else emptyMap()
        if (purgeRanks) {
          require(beforeRanks.values.any { smoke.target in it.entries }) {
            "Labeling produced no rank entry for the synthetic target"
          }
          require(beforeRanks.values.any { smoke.control in it.entries }) {
            "Labeling produced no rank entry for the synthetic control"
          }
          require(
            beforeRanks.keys
              .filter { smoke.target in beforeRanks.getValue(it).entries }
              .all { ranksByLine[it.modelLine] == ImpressionDeletionSmokeFixture.USER_ID }
          ) {
            "A synthetic rank used a different user ID column"
          }
        }
        val name = "$provider/impressionDeletions/impression-scrub-$runId"
        output.println("Submitting $name with encrypted request $request")
        val args =
          mutableListOf(
            "--metadata-storage-public-api-target=$metadataTarget",
            "--secure-computation-public-api-target=$workItemsTarget",
            "--tls-cert-file=${tls.certFile}",
            "--tls-key-file=${tls.privateKeyFile}",
            "--cert-collection-file=${tls.certCollectionFile}",
            "--data-provider=$provider",
            "--staging-prefix=${paths.request.uri}",
            "--request-id=$runId",
            "--scrub-storage-config=$configUri",
            "--reference-bucket-column=${ImpressionDeletionSmokeFixture.REFERENCE_BUCKET}",
            "--input-format=edp-kms",
            "--input-file=$request",
            if (archive.purge) "--purge-archived-files" else "--delete-archived-files",
          )
        metadataHost?.let { args += "--metadata-storage-public-api-cert-host=$it" }
        workItemsHost?.let { args += "--secure-computation-public-api-cert-host=$it" }
        if (purgeRanks) args += "--purge-rank-maps"
        val submit = CommandLine(ImpressionScrubCommand())
        submit.out = output
        submit.err = spec.commandLine().err
        check(submit.execute(*args.toTypedArray()) == 0) {
          "Submission did not finish. Retry with the same request UUID, file, and options."
        }
        withTimeout(operationTimeout.toMillis()) { smoke.waitForDeletion(name) }
        for ((file, registration) in files.zip(uploads)) {
          smoke.verifyRaw(file, registration.file, archive.purge)
        }
        if (purgeRanks) smoke.verifyRanks(uploads.map { it.upload }, beforeRanks, archive.purge)
        if (!archive.purge) smoke.verifyWholeArchiveDeletion(purgeRanks)
        smoke.verifyStoragePolicy()
        smoke.verifyPrivateStaging()
        output.println(
          "PASS: $name; verified two encrypted Parquet files and their archives" +
            if (purgeRanks) ", including rank maps." else "."
        )
      }
    } finally {
      channel.shutdownNow()
    }
    return 0
  }
}

private data class Location(val bucket: String, val key: String) {
  val uri: String
    get() = "gs://$bucket/$key"

  fun objectId() = BlobId.of(bucket, key)

  fun child(part: String) = Location(bucket, "$key/$part")

  fun contains(id: BlobId) = id.bucket == bucket && id.name.startsWith("$key/")

  companion object {
    fun parse(uri: String): Location {
      val parsed = SelectedStorageClient.parseBlobUri(uri)
      require(
        parsed.scheme == "gs" && parsed.bucket.isNotBlank() && parsed.key.trim('/').isNotEmpty()
      ) {
        "Expected a named GCS prefix or object"
      }
      return Location(parsed.bucket, parsed.key.trim('/'))
    }
  }
}

private data class FixturePaths(
  val providerId: String,
  val request: Location,
  val raw: Location,
  val managed: Location,
  val stage: Location,
  val archives: Location,
  val ranks: Location?,
  val verifiedNoSoftDeleteBuckets: Set<String>,
) {
  fun checkBucket(storage: Storage) {
    require(raw.bucket in verifiedNoSoftDeleteBuckets) {
      "Add the independently verified fixture bucket to the worker's verified-no-soft-delete-buckets"
    }
    val bucket = requireNotNull(storage.get(raw.bucket)) { "Synthetic bucket not found" }
    val binding =
      HexFormat.of()
        .formatHex(
          MessageDigest.getInstance("SHA-256")
            .digest("dataProviders/$providerId".encodeToByteArray())
        )
        .take(32)
    require(bucket.labels?.get(FIXTURE_LABEL) == binding) {
      "The storage bucket must be dedicated to the selected synthetic DataProvider"
    }
    val softDeletePolicy = bucket.softDeletePolicy
    require(
      bucket.versioningEnabled() == true &&
        bucket.retentionPeriod == null &&
        (softDeletePolicy == null || softDeletePolicy.retentionDuration == Duration.ZERO)
    ) {
      "The synthetic bucket must enable Object Versioning and disable retention and soft delete"
    }
  }

  companion object {
    fun load(
      storage: Storage,
      config: ImpressionScrubConfiguration,
      id: String,
      ranks: Boolean,
    ): FixturePaths {
      val provider = "dataProviders/$id"
      require(
        config.referenceBucketColumns[provider] ==
          setOf(
            ImpressionDeletionSmokeFixture.REFERENCE_BUCKET,
            ImpressionDeletionSmokeFixture.USER_ID,
          ) && config.protectedIdentityColumns[provider].orEmpty().isEmpty()
      ) {
        "The dedicated provider must map exactly the two fixture identity columns"
      }
      val names =
        listOf("raw-prefix", "managed-raw-prefix", "private-stage", "archive-prefix", "rank-prefix")
      fun required(key: String) =
        Location.parse(
          requireNotNull(config.properties.getProperty(key)) {
            "Missing $key in deployed configuration"
          }
        )
      val paths =
        FixturePaths(
          id,
          required("input-prefix"),
          required("$id.raw-prefix"),
          required("$id.managed-raw-prefix"),
          required("$id.private-stage"),
          required("$id.archive-prefix"),
          config.properties.getProperty("$id.rank-prefix")?.let { Location.parse(it) },
          config.properties
            .getProperty("verified-no-soft-delete-buckets", "")
            .split(Regex("[,\\s]+"))
            .filter { it.isNotBlank() }
            .toSet(),
        )
      require(!ranks || paths.ranks != null) { "Configure rank-prefix before testing rank cleanup" }
      val fixtureScopes =
        listOfNotNull(paths.raw, paths.managed, paths.stage, paths.archives, paths.ranks)
      require(fixtureScopes.all { it.bucket == paths.raw.bucket }) {
        "All fixture data prefixes must be in the dedicated synthetic bucket"
      }
      for (other in config.eventIdColumnsByProvider.keys - provider) {
        val otherId = other.substringAfterLast('/')
        require(
          names
            .mapNotNull { config.properties.getProperty("$otherId.$it") }
            .none { Location.parse(it).bucket == paths.raw.bucket }
        ) {
          "Another DataProvider uses the synthetic bucket"
        }
      }
      val scopes = fixtureScopes + paths.request
      require(
        scopes.indices.all { first ->
          (first + 1 until scopes.size).all { second ->
            val left = scopes[first]
            val right = scopes[second]
            left.bucket != right.bucket ||
              (left.key != right.key &&
                !left.contains(right.objectId()) &&
                !right.contains(left.objectId()))
          }
        }
      ) {
        "Fixture and request prefixes must not overlap"
      }
      paths.checkBucket(storage)
      return paths
    }
  }
}

private data class Seed(val date: LocalDate, val original: Blob, val live: Blob, val done: Blob)

private data class Registration(val upload: String, val file: String)

private data class RankSlot(
  val upload: String,
  val modelLine: String,
  val poolOffset: Long,
  val type: RankIndexBlob.BlobType,
)

private data class RankEntry(val rank: Int, val lastSeenEpochDay: Int?)

private data class RankAssignments(val rankedSize: Int, val entries: Map<UserIdDigest, RankEntry>)

private data class RankContents(val version: Blob, val assignments: RankAssignments) {
  val entries
    get() = assignments.entries
}

private class MarketSmoke(
  private val storage: Storage,
  private val kms: KmsClient,
  channel: Channel,
  private val paths: FixturePaths,
  private val fixture: ImpressionDeletionSmokeFixture,
  private val output: PrintWriter,
) {
  private val uploads = RawImpressionUploadServiceCoroutineStub(channel)
  private val files = RawImpressionUploadFileServiceCoroutineStub(channel)
  private val deletions = ImpressionDeletionServiceCoroutineStub(channel)
  private val rankApi = RankIndexBlobServiceCoroutineStub(channel)
  val target = UserIdDigestExtractor().extract(ByteString.copyFromUtf8(fixture.targetUserId))
  val control = UserIdDigestExtractor().extract(ByteString.copyFromUtf8(fixture.controlUserId))

  fun checkEmptyDates(dates: List<LocalDate>) {
    for (date in dates) {
      val prefix = paths.raw.child(date.toString())
      require(
        storage
          .list(
            prefix.bucket,
            Storage.BlobListOption.prefix(prefix.key + "/"),
            Storage.BlobListOption.versions(true),
            Storage.BlobListOption.pageSize(1),
          )
          .values
          .none()
      ) {
        "Choose unused dates for this synthetic run: $date already has objects"
      }
    }
  }

  fun upload(runId: UUID, date: LocalDate, key: String): Seed {
    val directory = paths.raw.child(date.toString())
    val parquet = directory.child("smoke-$runId.parquet").objectId()
    val temp = Files.createTempDirectory("impression-deletion-seed")
    val local = temp.resolve("synthetic.parquet")
    try {
      fixture.write(local, date, key, kms)
      val bytes = Files.readAllBytes(local)
      val info = BlobInfo.newBuilder(parquet).build()
      val first = storage.create(info, bytes, Storage.BlobTargetOption.doesNotExist())
      val live =
        storage.create(info, bytes, Storage.BlobTargetOption.generationMatch(first.generation))
      val done =
        storage.create(
          BlobInfo.newBuilder(directory.child("done").objectId()).build(),
          byteArrayOf(),
          Storage.BlobTargetOption.doesNotExist(),
        )
      output.println("Uploaded synthetic date $date; waiting for the normal intake path")
      return Seed(date, first, live, done)
    } finally {
      Files.deleteIfExists(local)
      Files.deleteIfExists(temp)
    }
  }

  suspend fun waitForUpload(provider: String, seed: Seed): Registration {
    val uri = uri(seed.done)
    while (true) {
      var token = ""
      do {
        val page =
          uploads
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .listRawImpressionUploads(
              listRawImpressionUploadsRequest {
                parent = provider
                filter = uploadFilter { doneBlobUri = uri }
                pageSize = PAGE_SIZE
                pageToken = token
              }
            )
        for (row in
          page.rawImpressionUploadsList.filter { it.doneBlobGeneration == seed.done.generation }) {
          when (row.state) {
            RawImpressionUpload.State.COMPLETED -> {
              check(row.registrationComplete) { "Synthetic upload did not finish registration" }
              return Registration(row.name, findFile(row.name, seed.live).name)
            }
            RawImpressionUpload.State.FAILED,
            RawImpressionUpload.State.CORRECTION_REQUIRED,
            RawImpressionUpload.State.REMOVED_WITHOUT_REPLACEMENT ->
              error("Synthetic upload ${row.name} reached ${row.state}")
            else -> {}
          }
        }
        token = page.nextPageToken
      } while (token.isNotEmpty())
      delay(3_000)
    }
  }

  private suspend fun findFile(parent: String, live: Blob): RawImpressionUploadFile {
    val page =
      files
        .withDeadlineAfter(30, TimeUnit.SECONDS)
        .listRawImpressionUploadFiles(
          listRawImpressionUploadFilesRequest {
            this.parent = parent
            pageSize = 2
          }
        )
    val file = page.rawImpressionUploadFilesList.singleOrNull()
    check(
      file != null &&
        page.nextPageToken.isEmpty() &&
        file.blobUri == uri(live) &&
        file.blobGeneration == live.generation
    ) {
      "Expected one registration for the exact synthetic upload generation"
    }
    return file
  }

  suspend fun waitForDeletion(name: String) {
    var last: ImpressionDeletion.State? = null
    while (true) {
      val result =
        deletions
          .withDeadlineAfter(30, TimeUnit.SECONDS)
          .getImpressionDeletion(GetImpressionDeletionRequest.newBuilder().setName(name).build())
      if (result.state != last) output.println("$name ${result.state}")
      last = result.state
      when (result.state) {
        ImpressionDeletion.State.SUCCEEDED -> return
        ImpressionDeletion.State.PREPARING,
        ImpressionDeletion.State.APPLYING,
        ImpressionDeletion.State.RANKS_CLEANED -> delay(3_000)
        else -> error("Synthetic deletion did not succeed: ${result.state}")
      }
    }
  }

  suspend fun verifyRaw(seed: Seed, fileName: String, preserve: Boolean) {
    val registered =
      files
        .withDeadlineAfter(30, TimeUnit.SECONDS)
        .getRawImpressionUploadFile(getRawImpressionUploadFileRequest { name = fileName })
    val location = Location.parse(registered.blobUri)
    check(
      location.bucket == seed.live.bucket &&
        location.key == seed.live.name &&
        registered.blobGeneration != seed.live.generation
    ) {
      "Metadata Storage did not move the fixture registration to a replacement generation"
    }
    val exact =
      checkNotNull(
        storage.get(BlobId.of(location.bucket, location.key, registered.blobGeneration))
      ) {
        "The registered replacement generation is missing"
      }
    check(
      exact.size == registered.sizeBytes &&
        storage.get(location.objectId())?.generation == exact.generation
    ) {
      "Metadata Storage does not match the live replacement"
    }
    verifyParquet(exact, seed.date)
    check(versions(exact).map { it.generation }.toSet() == setOf(exact.generation)) {
      "An original raw generation is still readable or recoverable"
    }
    for (old in listOf(seed.original, seed.live)) {
      val copy = retainedArchive("raw", old, "parquet")
      if (preserve) verifyParquet(checkNotNull(copy) { "Missing cleaned raw archive" }, seed.date)
      else check(copy == null) { "Found a raw archive after whole-file deletion" }
    }
  }

  private fun verifyParquet(blob: Blob, date: LocalDate) {
    check(blob.size in 1..FILE_SIZE_LIMIT) { "Unexpected synthetic Parquet file size" }
    val local = Files.createTempFile("verify-impression-deletion", ".parquet")
    try {
      Files.write(
        local,
        storage.readAllBytes(blob.blobId, Storage.BlobSourceOption.generationMatch()),
      )
      fixture.verify(local, date, kms)
    } finally {
      Files.deleteIfExists(local)
    }
  }

  suspend fun readRanks(parents: List<String>): Map<RankSlot, RankContents> = buildMap {
    val scope = checkNotNull(paths.ranks)
    for (parent in parents) {
      var token = ""
      do {
        val page =
          rankApi
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .listRankIndexBlobs(
              listRankIndexBlobsRequest {
                this.parent = parent
                pageToken = token
                pageSize = PAGE_SIZE
              }
            )
        for (row in page.rankIndexBlobsList) {
          val id =
            if (row.blobUri.startsWith("gs://")) Location.parse(row.blobUri).objectId()
            else BlobId.of(scope.bucket, row.blobUri)
          check(scope.contains(id)) { "Rank registration points outside the fixture" }
          val blob = checkNotNull(storage.get(id)) { "Registered rank map is missing" }
          val slot = RankSlot(parent, row.cmmsModelLine, row.poolOffset, row.blobType)
          check(
            put(
              slot,
              RankContents(
                blob,
                readRankAssignments(blob, row.encryptedDek, row.blobChecksum, row.poolOffset),
              ),
            ) == null
          ) {
            "More than one active synthetic rank registration in a slot"
          }
        }
        token = page.nextPageToken
      } while (token.isNotEmpty())
    }
  }

  suspend fun verifyRanks(
    parents: List<String>,
    before: Map<RankSlot, RankContents>,
    preserve: Boolean,
  ) {
    val after = readRanks(parents)
    check(after.keys == before.keys) { "The registered rank map slots changed" }
    for ((slot, old) in before) {
      val replacement = after.getValue(slot)
      check(replacement.assignments == old.assignments.copy(entries = old.entries - target)) {
        "The target rank is still present, or a retained rank, last-seen date or rank bound changed"
      }
      if (target !in old.entries) {
        if (!preserve) {
          check(retainedArchive("ranks", old.version, "rank") == null) {
            "Found an archive for an unmatched rank map after whole-file deletion"
          }
        }
        continue
      }
      check(replacement.version.name != old.version.name && versions(old.version).isEmpty()) {
        "The original rank map is still readable or recoverable"
      }
      val copy = retainedArchive("ranks", old.version, "rank")
      if (!preserve) {
        check(copy == null) { "Found a rank archive after whole-file deletion" }
        continue
      }
      checkNotNull(copy) { "Missing cleaned rank archive" }
      val metadata = copy.metadata.orEmpty()
      val dek =
        EncryptedDek.parseFrom(
          Base64.getDecoder().decode(metadata.getValue("edpa-archive-encrypted-dek"))
        )
      val checksum =
        ByteString.copyFrom(Base64.getDecoder().decode(metadata.getValue("edpa-archive-checksum")))
      check(readRankAssignments(copy, dek, checksum, slot.poolOffset) == replacement.assignments) {
        "The retained rank archive does not match the cleaned rank map"
      }
    }
  }

  private suspend fun readRankAssignments(
    blob: Blob,
    dek: EncryptedDek,
    checksum: ByteString,
    expectedPoolOffset: Long,
  ): RankAssignments {
    check(blob.size in 1..FILE_SIZE_LIMIT) { "Unexpected synthetic rank map size" }
    val store = RankIndexStore(GcsStorageClient(storage, blob.bucket), kms)
    val entries = mutableMapOf<UserIdDigest, RankEntry>()
    var rankedSize: Int? = null
    store.readBlob(blob.name, dek, checksum).collect { record ->
      check(record.poolOffset == expectedPoolOffset && record.rankedSize >= 0) {
        "Unexpected synthetic rank map pool or rank bound"
      }
      check(rankedSize == null || rankedSize == record.rankedSize) {
        "Rank bound differs between records for the same pool"
      }
      rankedSize = record.rankedSize
      check(record.fingerprints.size().toLong() == record.ranksCount * 12L) {
        "Invalid synthetic rank record"
      }
      check(
        record.lastSeenDays.isEmpty || record.lastSeenDays.size().toLong() == record.ranksCount * 2L
      ) {
        "Invalid synthetic rank retention dates"
      }
      val bytes = record.fingerprints.asReadOnlyByteBuffer()
      val days = record.lastSeenDays.takeUnless { it.isEmpty }?.asReadOnlyByteBuffer()
      for (rank in record.ranksList) {
        check(rank in 0 until record.rankedSize) { "Synthetic rank is outside the ranked range" }
        val fingerprint = UserIdDigest(bytes.long, bytes.int)
        check(entries.put(fingerprint, RankEntry(rank, days?.short?.toUShort()?.toInt())) == null) {
          "Duplicate fingerprint in a synthetic rank map"
        }
      }
    }
    check(storage.get(BlobId.of(blob.bucket, blob.name))?.generation == blob.generation) {
      "The synthetic rank map changed while it was being verified"
    }
    return RankAssignments(
      checkNotNull(rankedSize) { "Missing synthetic rank map records" },
      entries,
    )
  }

  private fun retainedArchive(kind: String, original: Blob, extension: String): Blob? {
    val origin = "${uri(original)}#${original.generation}"
    val name =
      Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(MessageDigest.getInstance("SHA-256").digest(origin.encodeToByteArray()))
    val id = paths.archives.child("$kind/$name.$extension").objectId()
    val versions = versions(id)
    val latest = storage.get(id)
    if (latest == null) {
      check(versions.isEmpty()) { "A private archive version is still recoverable" }
      return null
    }
    check(
      versions.map { it.generation }.toSet() == setOf(latest.generation) &&
        latest.metadata?.get(ARCHIVE_ORIGIN) == origin
    ) {
      "Archive generation or origin did not match"
    }
    return latest
  }

  private fun versions(blob: Blob) = versions(blob.blobId)

  fun verifyWholeArchiveDeletion(includeRanks: Boolean) =
    verifyEmptyPrivateArchives(storage, paths.archives.uri, includeRanks, ::verifyStoragePolicy)

  private fun versions(id: BlobId): List<Blob> {
    val prefix = Storage.BlobListOption.prefix(id.name)
    val regular =
      storage.list(id.bucket, prefix, Storage.BlobListOption.versions(true)).iterateAll().filter {
        it.name == id.name
      }
    val softDeleted =
      withSoftDeleteInventory(emptyList<Blob>(), ::verifyStoragePolicy) {
        storage
          .list(id.bucket, prefix, Storage.BlobListOption.softDeleted(true))
          .iterateAll()
          .filter { it.name == id.name }
      }
    return regular + softDeleted
  }

  fun verifyPrivateStaging() {
    val path = paths.stage
    fun hasPayload(option: Storage.BlobListOption): Boolean =
      hasVersionInPrefix(storage, path, option) {
        !path.child("deletion-manifests").contains(it.blobId)
      }
    check(!hasPayload(Storage.BlobListOption.versions(true))) {
      "A fixture temporary payload is still present"
    }
    check(
      !withSoftDeleteInventory(false, ::verifyStoragePolicy) {
        hasPayload(Storage.BlobListOption.softDeleted(true))
      }
    ) {
      "A fixture temporary payload is still recoverable"
    }
  }

  fun verifyStoragePolicy() = paths.checkBucket(storage)

  private fun uri(blob: Blob) = "gs://${blob.bucket}/${blob.name}"
}

internal fun verifyEmptyPrivateArchives(
  storage: Storage,
  archiveUri: String,
  includeRanks: Boolean,
  verifyStoragePolicy: () -> Unit,
) {
  val archive = Location.parse(archiveUri)
  val kinds = if (includeRanks) listOf("raw", "ranks") else listOf("raw")
  for (kind in kinds) {
    val path = archive.child(kind)
    check(!hasVersionInPrefix(storage, path, Storage.BlobListOption.versions(true))) {
      "A private $kind archive is still present under ${path.uri}"
    }
    check(
      !withSoftDeleteInventory(false, verifyStoragePolicy) {
        hasVersionInPrefix(storage, path, Storage.BlobListOption.softDeleted(true))
      }
    ) {
      "A private $kind archive is still recoverable under ${path.uri}"
    }
  }
}

private fun hasVersionInPrefix(
  storage: Storage,
  path: Location,
  option: Storage.BlobListOption,
  include: (Blob) -> Boolean = { true },
): Boolean =
  storage
    .list(path.bucket, Storage.BlobListOption.prefix(path.key + "/"), option)
    .iterateAll()
    .any(include)

private inline fun <T> withSoftDeleteInventory(
  verifiedEmpty: T,
  verifyStoragePolicy: () -> Unit,
  list: () -> T,
): T =
  try {
    list()
  } catch (e: StorageException) {
    if (e.code != 400) throw e
    // The worker uses this same allowlist only after independent verification.
    verifyStoragePolicy()
    verifiedEmpty
  }

fun main(args: Array<String>) {
  val status = main(args, ImpressionDeletionSmokeTestCommand())
  if (status != 0) exitProcess(status)
}

internal fun main(
  args: Array<String>,
  command: ImpressionDeletionSmokeTestCommand,
  out: PrintWriter? = null,
  err: PrintWriter? = null,
): Int =
  CommandLine(command)
    .apply {
      if (out != null) this.out = out
      if (err != null) this.err = err
    }
    .execute(*args)
