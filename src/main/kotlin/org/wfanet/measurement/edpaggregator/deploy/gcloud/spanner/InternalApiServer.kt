/*
 * Copyright 2024 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.cloud.storage.StorageOptions
import io.grpc.ServerInterceptors
import io.grpc.ServerServiceDefinition
import java.io.File
import java.net.URI
import java.util.logging.Logger
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.wfanet.measurement.common.commandLineMain
import org.wfanet.measurement.common.crypto.readCertificate
import org.wfanet.measurement.common.grpc.CommonServer
import org.wfanet.measurement.common.grpc.RateLimiterProvider
import org.wfanet.measurement.common.grpc.RateLimitingServerInterceptor
import org.wfanet.measurement.common.grpc.ServiceFlags
import org.wfanet.measurement.common.grpc.withInterceptor
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.RateLimitConfig
import org.wfanet.measurement.config.RateLimitConfigKt
import org.wfanet.measurement.config.rateLimitConfig
import org.wfanet.measurement.edpaggregator.deploy.common.server.ScrubPublicationPeerInterceptor
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.SpannerRawImpressionUploadFileService.SourceBlobCreateTimeLookup
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.SpannerFlags
import org.wfanet.measurement.gcloud.spanner.usingSpanner
import picocli.CommandLine

private const val SERVER_NAME = "EdpAggregatorInternalApiServer"

@CommandLine.Command(name = SERVER_NAME)
class InternalApiServer : Runnable {
  @CommandLine.Mixin private lateinit var serverFlags: CommonServer.Flags
  @CommandLine.Mixin private lateinit var serviceFlags: ServiceFlags
  @CommandLine.Mixin private lateinit var spannerFlags: SpannerFlags

  @CommandLine.Option(
    names = ["--rate-limit-config-file"],
    description =
      [
        "File path to a RateLimitConfig protobuf message in text format.",
        "If unset, expensive List methods are bounded by a conservative default and all other " +
          "methods are unlimited.",
      ],
    required = false,
  )
  private var rateLimitConfigFile: File? = null

  @CommandLine.Option(
    names = ["--impression-scrub-publication-client-cert-file"],
    description = ["PEM file with the public API relay certificate. Enables publication RPCs."],
  )
  private var impressionScrubPublicationClientCertFile: File? = null

  @CommandLine.Option(
    names = ["--enable-impression-deletion-api"],
    description = ["Enables the API for coordinated impression deletions."],
  )
  private var enableImpressionDeletionApi: Boolean = false

  @CommandLine.Option(
    names = ["--impression-scrub-rank-storage-prefix"],
    paramLabel = "PROVIDER=gs://BUCKET/PREFIX",
    description = ["Repeat for each DataProvider with bucket-relative rank map registrations."],
  )
  private var scrubRankStoragePrefixes: Map<String, String> = emptyMap()

  @CommandLine.Option(
    names = ["--impression-scrub-managed-raw-storage-prefix"],
    paramLabel = "PROVIDER=gs://BUCKET/PREFIX",
    description = ["Repeat for each DataProvider's protected managed raw replacement storage."],
  )
  private var managedRawStoragePrefixes: Map<String, String> = emptyMap()

  private val rateLimitConfig: RateLimitConfig by lazy {
    val configFile = rateLimitConfigFile
    if (configFile == null) {
      DEFAULT_RATE_LIMIT_CONFIG
    } else {
      parseTextProto(configFile, RateLimitConfig.getDefaultInstance())
    }
  }

  override fun run() {
    require(
      scrubRankStoragePrefixes.all { (provider, prefix) ->
        provider.isNotBlank() && Regex("gs://[^/]+/[^/].*").matches(prefix)
      }
    ) {
      "Invalid impression scrub rank storage prefix"
    }
    require(
      managedRawStoragePrefixes.all { (provider, prefix) ->
        provider.isNotBlank() && Regex("gs://[^/]+/[^/].*").matches(prefix)
      }
    ) {
      "Invalid managed raw storage prefix"
    }
    runBlocking {
      spannerFlags.usingSpanner { spanner ->
        val databaseClient: AsyncDatabaseClient = spanner.databaseClient
        val sourceBlobCreateTimeLookup = sourceBlobCreateTimeLookup()
        // Global per-method limiting (the principal extractor returns null): this is overload
        // protection, not per-client fairness.
        val rateLimitingInterceptor =
          RateLimitingServerInterceptor(
            RateLimiterProvider(rateLimitConfig) { null }::getRateLimiter
          )
        val services: List<ServerServiceDefinition> = buildList {
          addAll(
            InternalApiServices.build(
                databaseClient,
                serviceFlags.executor.asCoroutineDispatcher(),
                requireActiveDeletionForWorkItemFence = enableImpressionDeletionApi,
                sourceBlobCreateTimeLookup = sourceBlobCreateTimeLookup,
              )
              .toList()
              .map { it.withInterceptor(rateLimitingInterceptor) }
          )
          impressionScrubPublicationClientCertFile?.let { certFile ->
            val service =
              SpannerImpressionScrubPublicationService(
                ImpressionScrubPublicationJournal(
                  databaseClient,
                  scrubRankStoragePrefixes,
                  requireAcceptedDeletion = enableImpressionDeletionApi,
                  managedRawStoragePrefixes = managedRawStoragePrefixes,
                  originalBlobCreateTimeLookup = { uri, generation ->
                    sourceBlobCreateTimeLookup.get(uri, generation)?.let {
                      com.google.cloud.Timestamp.ofTimeSecondsAndNanos(it.seconds, it.nanos)
                    }
                  },
                ),
                serviceFlags.executor.asCoroutineDispatcher(),
              )
            add(
              ServerInterceptors.intercept(
                service,
                ScrubPublicationPeerInterceptor(readCertificate(certFile)),
              )
            )
          }

          if (enableImpressionDeletionApi) {
            val certFile = requireNotNull(impressionScrubPublicationClientCertFile)
            add(
              ServerInterceptors.intercept(
                SpannerImpressionDeletionService(
                  databaseClient,
                  serviceFlags.executor.asCoroutineDispatcher(),
                ),
                ScrubPublicationPeerInterceptor(readCertificate(certFile)),
              )
            )
          }
        }
        val server = CommonServer.fromFlags(serverFlags, SERVER_NAME, services)

        server.start().blockUntilShutdown()
      }
    }
  }

  private fun sourceBlobCreateTimeLookup(): SourceBlobCreateTimeLookup {
    val storage by lazy { StorageOptions.getDefaultInstance().service }
    val dispatcher = Dispatchers.IO.limitedParallelism(16)
    return SourceBlobCreateTimeLookup { uri, generation ->
      val parsed =
        try {
          URI.create(uri)
        } catch (_: IllegalArgumentException) {
          return@SourceBlobCreateTimeLookup null
        }
      if (parsed.scheme != "gs") return@SourceBlobCreateTimeLookup null
      val bucket = parsed.host ?: return@SourceBlobCreateTimeLookup null
      val key =
        parsed.path?.removePrefix("/")?.takeIf { it.isNotEmpty() }
          ?: return@SourceBlobCreateTimeLookup null
      withContext(dispatcher) {
        try {
          storage
            .get(
              BlobId.of(bucket, key, generation),
              Storage.BlobGetOption.fields(
                Storage.BlobField.GENERATION,
                Storage.BlobField.TIME_CREATED,
              ),
            )
            ?.takeIf { it.generation == generation }
            ?.createTimeOffsetDateTime
            ?.toInstant()
            ?.toProtoTime()
        } catch (e: StorageException) {
          logger.fine { "Raw object creation time unavailable (GCS status ${e.code})" }
          null
        }
      }
    }
  }

  companion object {
    private val logger = Logger.getLogger(InternalApiServer::class.java.name)
    private const val LIST_IMPRESSION_METADATA_METHOD =
      "wfa.measurement.internal.edpaggregator.ImpressionMetadataService/ListImpressionMetadata"
    private const val LIST_REQUISITION_METADATA_METHOD =
      "wfa.measurement.internal.edpaggregator.RequisitionMetadataService/ListRequisitionMetadata"

    /**
     * Default rate-limit config: bounds the expensive internal `List*` methods (which can OOM the
     * server under load) with a conservative token bucket and leaves every other method unlimited.
     * Override per-environment with `--rate-limit-config-file`.
     */
    private val DEFAULT_RATE_LIMIT_CONFIG = rateLimitConfig {
      rateLimit =
        RateLimitConfigKt.rateLimit {
          // maximumRequestCount < 0 short-circuits to unlimited before any token bucket is built.
          defaultRateLimit = RateLimitConfigKt.methodRateLimit { maximumRequestCount = -1 }
          val boundedRateLimit =
            RateLimitConfigKt.methodRateLimit {
              maximumRequestCount = 200
              averageRequestRate = 100.0
            }
          perMethodRateLimit[LIST_IMPRESSION_METADATA_METHOD] = boundedRateLimit
          perMethodRateLimit[LIST_REQUISITION_METADATA_METHOD] = boundedRateLimit
        }
    }

    @JvmStatic fun main(args: Array<String>) = commandLineMain(InternalApiServer(), args)
  }
}
