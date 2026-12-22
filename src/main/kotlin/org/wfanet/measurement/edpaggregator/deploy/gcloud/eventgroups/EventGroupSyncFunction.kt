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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.eventgroups

import com.google.cloud.functions.HttpRequest
import com.google.cloud.functions.HttpResponse
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.StorageOptions
import io.grpc.ClientInterceptors
import io.grpc.ManagedChannel
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.LongCounter
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry
import java.io.File
import java.net.HttpURLConnection
import java.nio.file.Files
import java.time.Clock
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.logging.Level
import java.util.logging.Logger
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.wfanet.measurement.api.v2alpha.ClientAccountsGrpcKt.ClientAccountsCoroutineStub
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.UnlinkedClientAccountsGrpcKt.UnlinkedClientAccountsCoroutineStub
import org.wfanet.measurement.common.EnvVars
import org.wfanet.measurement.common.ExponentialBackoff
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.edpaggregator.EdpAggregatorConfig
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.throttler.MaximumRateThrottler
import org.wfanet.measurement.common.throttler.MinimumIntervalThrottler
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.config.edpaggregator.EventGroupSyncConfig
import org.wfanet.measurement.config.edpaggregator.EventGroupSyncConfigs
import org.wfanet.measurement.edpaggregator.ConfigLoader
import org.wfanet.measurement.edpaggregator.EventGroupReferenceIdEntityKeyMapping
import org.wfanet.measurement.edpaggregator.eventgroups.EventGroupReader
import org.wfanet.measurement.edpaggregator.eventgroups.EventGroupSync
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup
import org.wfanet.measurement.edpaggregator.telemetry.EdpaTelemetry
import org.wfanet.measurement.edpaggregator.telemetry.Tracing
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceAttributes
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.deploy.gcloud.workitems.WorkItemCloudFunction
import org.wfanet.measurement.securecomputation.deploy.gcloud.workitems.WorkItemInvocation
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient

/*
 * Cloud Run Function that receives a [HTTPRequest] with EventGroupSyncConfig. It updates/registers
 * EventGroups with the kingdom and writes the complete map for the configured provider and entity
 * types to storage.
 */
class EventGroupSyncFunction() : WorkItemCloudFunction() {

  override fun isWorkItemRequest(request: HttpRequest): Boolean {
    logger.fine("Starting EventGroupSyncFunction")
    return request.getFirstHeader("x-goog-pubsub-message-id").isPresent ||
      request.contentType.orElse("").substringBefore(';') == "application/octet-stream"
  }

  override fun flushTelemetry() {
    EdpaTelemetry.flush()
  }

  override fun handleFailure(error: Exception, response: HttpResponse) {
    reportFailure(error, response, Attributes.empty())
  }

  override fun serviceLegacyRequest(request: HttpRequest, response: HttpResponse) {
    var failureAttributes: Attributes = Attributes.empty()
    try {
      val dataWatcherPath: String = request.getFirstHeader(DATA_WATCHER_PATH_HEADER).orElse("")
      logger.fine(
        "Received DataWatcher path hash: " +
          dataWatcherPath
            .takeIf { it.isNotEmpty() }
            ?.let { VidLabelingTraceAttributes.gcsObjectPathHash(it) }
      )
      val requestBody = request.reader.readText()
      val eventGroupSyncConfig =
        ConfigLoader.buildEventGroupSyncConfig(requestBody, runtimeConfigs.configsList)
      failureAttributes =
        Attributes.of(DATA_PROVIDER_NAME_ATTRIBUTE, eventGroupSyncConfig.dataProvider)
      functionFailureCounter.add(0, failureAttributes)

      runBlocking {
        synchronize(eventGroupSyncConfig, readEventGroups(eventGroupSyncConfig, dataWatcherPath)) {}
      }
    } catch (e: Exception) {
      reportFailure(e, response, failureAttributes)
    }
  }

  private fun reportFailure(e: Exception, response: HttpResponse, failureAttributes: Attributes) {
    functionFailureCounter.add(1, failureAttributes)
    val errorType = e::class.java.simpleName
    val errorCode = Status.fromThrowable(e).code.name
    if (isRetryableKingdomFailure(e)) {
      logger.warning(
        "Transient EventGroupSync failure; requesting redelivery: " +
          "errorType=$errorType, errorCode=$errorCode"
      )
      response.setStatusCode(HttpURLConnection.HTTP_UNAVAILABLE)
      response.writer.write("EventGroup sync failed due to a transient error")
      return
    }
    val configurationError =
      generateSequence<Throwable>(e) { it.cause }
        .filterIsInstance<EventGroupSync.UnconfiguredEntityTypeException>()
        .firstOrNull()
    if (configurationError == null) {
      logger.warning("EventGroupSync failed: errorType=$errorType, errorCode=$errorCode")
    } else {
      logger.log(Level.WARNING, configurationError.message, configurationError)
    }
    response.setStatusCode(HttpURLConnection.HTTP_INTERNAL_ERROR)
    response.writer.write("EventGroup sync failed")
    return
  }

  private suspend fun synchronize(
    eventGroupSyncConfig: EventGroupSyncConfig,
    eventGroups: Flow<EventGroup>,
    beforePublish: suspend () -> Unit,
  ) {
    Tracing.traceSuspending(
      spanName = "event_group_sync_function",
      attributes = mapOf("data_provider_name" to eventGroupSyncConfig.dataProvider),
    ) {
      val managedChannel =
        createKingdomPublicApiChannel(
          target = kingdomTarget,
          eventGroupSyncConfig = eventGroupSyncConfig,
          certHost = kingdomCertHost,
        )
      val kingdomChannel =
        ClientInterceptors.intercept(
          managedChannel,
          GrpcTelemetry.create(Instrumentation.openTelemetry).newClientInterceptor(),
        )
      try {
        val eventGroupsClient = EventGroupsCoroutineStub(kingdomChannel)
        val clientAccountsClient = ClientAccountsCoroutineStub(kingdomChannel)
        val unlinkedClientAccountsClient = UnlinkedClientAccountsCoroutineStub(kingdomChannel)
        val eventGroupReferenceIdEntityKeyMapping: EventGroupReferenceIdEntityKeyMapping? =
          if (eventGroupSyncConfig.hasEventGroupReferenceIdEntityKeyMapping()) {
            eventGroupSyncConfig.eventGroupReferenceIdEntityKeyMapping.let { mapping ->
              EventGroupReferenceIdEntityKeyMapping(
                entityType = mapping.entityType,
                eventGroupReferenceIdPrefix = mapping.eventGroupReferenceIdPrefix,
                entityIdPrefix = mapping.entityIdPrefix,
              )
            }
          } else {
            null
          }

        val guardedThrottler =
          object : Throttler {
            override suspend fun <T> onReady(block: suspend () -> T): T =
              kingdomThrottler.onReady {
                beforePublish()
                block()
              }
          }

        writeEventGroupMapToStorage(
          mappedData =
            EventGroupSync(
                edpName = eventGroupSyncConfig.dataProvider,
                eventGroupsStub = eventGroupsClient,
                clientAccountsStub = clientAccountsClient,
                unlinkedClientAccountsStub = unlinkedClientAccountsClient,
                eventGroups = eventGroups,
                throttler = guardedThrottler,
                listEventGroupPageSize,
                entityKeyTypes = eventGroupSyncConfig.entityKeyTypesList,
                eventGroupReferenceIdEntityKeyMapping = eventGroupReferenceIdEntityKeyMapping,
              )
              .syncWithCompleteEventGroupMap(),
          eventGroupSyncConfig = eventGroupSyncConfig,
          beforePublish = beforePublish,
        )
      } finally {
        withContext(NonCancellable + Dispatchers.IO) {
          managedChannel.shutdown()
          if (
            !managedChannel.awaitTermination(
              channelShutdownDuration.toMillis(),
              TimeUnit.MILLISECONDS,
            )
          ) {
            managedChannel.shutdownNow()
          }
        }
      }
    }
  }

  private fun readEventGroups(config: EventGroupSyncConfig, path: String): Flow<EventGroup> {
    val uri = SelectedStorageClient.parseBlobUri(path.ifBlank { config.eventGroupsBlobUri })
    val storage =
      SelectedStorageClient(
        uri,
        rootDirectory =
          if (config.eventGroupStorage.hasFileSystem()) File(checkNotNull(fileSystemStorageRoot))
          else null,
        projectId = config.eventGroupStorage.gcs.projectId,
      )
    return EventGroupReader(storage).read(uri.key)
  }

  override suspend fun createWorkItemInvocation(workItem: WorkItem): WorkItemInvocation {
    val input = EventGroupSyncWorkItem.parse(workItem)
    val config =
      runtimeConfigs.configsList.single { it.dataProvider == input.appParams.dataProvider }
    val failureAttributes = Attributes.of(DATA_PROVIDER_NAME_ATTRIBUTE, config.dataProvider)
    functionFailureCounter.add(0, failureAttributes)
    val channel =
      createSecureComputationControlPlaneChannel(
        EnvVars.checkNotNullOrEmpty("SECURE_COMPUTATION_CONTROL_PLANE_TARGET"),
        System.getenv("SECURE_COMPUTATION_CERT_HOST"),
      )
    try {
      val instrumented =
        ClientInterceptors.intercept(
          channel,
          GrpcTelemetry.create(Instrumentation.openTelemetry).newClientInterceptor(),
        )
      val processor =
        EventGroupSyncWorkItemProcessor(
          WorkItemsCoroutineStub(instrumented),
          WorkItemAttemptsCoroutineStub(instrumented),
          synchronize = { task, ensureLeaseActive ->
            synchronizeWorkItem(task, config, ensureLeaseActive)
          },
          uuidGenerator = UUID::randomUUID,
          activeAttemptDelay = { delay(30_000L) },
          renewalDelay = { delay(60_000L) },
          updateRetryDelay = { attempt ->
            delay(ExponentialBackoff().durationForAttempt(attempt).toMillis())
          },
          recordConfigurationFailure = { functionFailureCounter.add(1, failureAttributes) },
        )
      return processor.createInvocation(
        input,
        close = { withContext(NonCancellable + Dispatchers.IO) { channel.shutdownNow() } },
      )
    } catch (e: Exception) {
      withContext(NonCancellable + Dispatchers.IO) { channel.shutdownNow() }
      throw e
    }
  }

  private suspend fun synchronizeWorkItem(
    task: EventGroupSyncWorkItem,
    config: EventGroupSyncConfig,
    ensureLeaseActive: suspend () -> Unit,
  ) {
    if (config.eventGroupStorage.hasFileSystem()) {
      synchronize(config, readEventGroups(config, task.source.dataPath), ensureLeaseActive)
      return
    }
    val uri = SelectedStorageClient.parseBlobUri(task.source.dataPath)
    task.validateGcsSource(config.eventGroupsBlobUri)
    val storage =
      StorageOptions.newBuilder()
        .also { builder ->
          config.eventGroupStorage.gcs.projectId
            .takeIf(String::isNotEmpty)
            ?.let(builder::setProjectId)
        }
        .build()
        .service
    fun verifyGeneration() {
      require(storage.get(BlobId.of(uri.bucket, uri.key))?.generation == task.source.generation) {
        "EventGroupSync source generation is no longer current"
      }
    }
    val directory =
      withContext(Dispatchers.IO) { Files.createTempDirectory("event-group-source-").toFile() }
    try {
      val key = uri.key.substringAfterLast('/')
      withContext(Dispatchers.IO) {
        verifyGeneration()
        val blob =
          requireNotNull(storage.get(BlobId.of(uri.bucket, uri.key, task.source.generation))) {
            "EventGroupSync source generation does not exist"
          }
        blob.downloadTo(File(directory, key).toPath())
      }
      ensureLeaseActive()
      synchronize(config, EventGroupReader(FileSystemStorageClient(directory)).read(key)) {
        ensureLeaseActive()
        withContext(Dispatchers.IO) { verifyGeneration() }
      }
    } finally {
      withContext(NonCancellable + Dispatchers.IO) { directory.deleteRecursively() }
    }
  }

  /**
   * Writes the event group mapping data to blob storage after staging it locally.
   *
   * The destination is updated only after [mappedData] completes. A failed sync therefore leaves
   * the previous mapping intact. The conditional write also prevents an older concurrent invocation
   * from overwriting a mapping published after this invocation started.
   *
   * @param mappedData Flow of MappedEventGroup containing event group reference IDs and resource
   *   names
   * @param eventGroupSyncConfig Configuration specifying storage location and credentials
   */
  private suspend fun writeEventGroupMapToStorage(
    mappedData: Flow<org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.MappedEventGroup>,
    eventGroupSyncConfig: EventGroupSyncConfig,
    beforePublish: suspend () -> Unit,
  ) {
    Tracing.traceSuspending(
      spanName = "write_event_group_map",
      attributes = mapOf("blob_uri" to eventGroupSyncConfig.eventGroupMapBlobUri),
    ) {
      val mappedDataBlobUri =
        SelectedStorageClient.parseBlobUri(eventGroupSyncConfig.eventGroupMapBlobUri)
      val destinationStorageClient =
        SelectedStorageClient(
          blobUri = mappedDataBlobUri,
          rootDirectory =
            if (eventGroupSyncConfig.eventGroupMapStorage.hasFileSystem())
              File(checkNotNull(fileSystemStorageRoot))
            else null,
          projectId = eventGroupSyncConfig.eventGroupMapStorage.gcs.projectId,
        )
      val destinationFreshnessToken =
        destinationStorageClient.getFreshnessToken(mappedDataBlobUri.key)
      val stagingDirectory =
        withContext(Dispatchers.IO) { Files.createTempDirectory("event-group-map-").toFile() }
      try {
        val stagingStorageClient = FileSystemStorageClient(stagingDirectory)
        MesosRecordIoStorageClient(stagingStorageClient)
          .writeBlob(STAGING_BLOB_KEY, mappedData.map { it.toByteString() })
        val stagingBlob = checkNotNull(stagingStorageClient.getBlob(STAGING_BLOB_KEY))

        beforePublish()
        if (destinationFreshnessToken == null) {
          destinationStorageClient.writeBlobIfNotFound(mappedDataBlobUri.key, stagingBlob.read())
        } else {
          destinationStorageClient.writeBlobIfUnchanged(
            mappedDataBlobUri.key,
            destinationFreshnessToken,
            stagingBlob.read(),
          )
        }
      } finally {
        withContext(NonCancellable + Dispatchers.IO) { stagingDirectory.deleteRecursively() }
      }
    }
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
    private const val KINGDOM_SHUTDOWN_DURATION_SECONDS: Long = 3L
    private const val DEFAULT_KINGDOM_REQUESTS_PER_SECOND = 4.0
    private const val LIST_EVENT_GROUPS_PAGE_SIZE: Int = 100

    private val RETRYABLE_KINGDOM_STATUS_CODES =
      setOf(
        Status.Code.ABORTED,
        Status.Code.CANCELLED,
        Status.Code.DEADLINE_EXCEEDED,
        Status.Code.RESOURCE_EXHAUSTED,
        Status.Code.UNAVAILABLE,
      )

    private val listEventGroupPageSize: Int =
      System.getenv("LIST_EVENT_GROUPS_PAGE_SIZE")?.toInt() ?: LIST_EVENT_GROUPS_PAGE_SIZE

    private val kingdomTarget = EnvVars.checkNotNullOrEmpty("KINGDOM_TARGET")
    private val kingdomCertHost: String? = System.getenv("KINGDOM_CERT_HOST")
    private val kingdomThrottler: Throttler by lazy {
      val requestsPerSecond = System.getenv("KINGDOM_REQUESTS_PER_SECOND")
      val throttlerMillis = System.getenv("THROTTLER_MILLIS")
      when {
        requestsPerSecond != null -> MaximumRateThrottler(requestsPerSecond.toDouble())
        throttlerMillis != null ->
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(throttlerMillis.toLong()))
        else -> MaximumRateThrottler(DEFAULT_KINGDOM_REQUESTS_PER_SECOND)
      }
    }
    private val channelShutdownDuration =
      Duration.ofSeconds(
        System.getenv("KINGDOM_SHUTDOWN_DURATION_SECONDS")?.toLong()
          ?: KINGDOM_SHUTDOWN_DURATION_SECONDS
      )
    private val fileSystemStorageRoot = System.getenv("FILE_STORAGE_ROOT")
    private const val STAGING_BLOB_KEY = "event-group-map.recordio"
    private val DATA_PROVIDER_NAME_ATTRIBUTE = AttributeKey.stringKey("data_provider_name")
    private val functionFailureCounter: LongCounter by lazy {
      Instrumentation.meter
        .counterBuilder("edpa.event_group.sync_function_failure")
        .setDescription("Number of failed EventGroupSyncFunction executions")
        .build()
    }

    private fun isRetryableKingdomFailure(throwable: Throwable): Boolean {
      var cause: Throwable? = throwable
      while (cause != null) {
        val statusCode =
          when (cause) {
            is StatusException -> cause.status.code
            is StatusRuntimeException -> cause.status.code
            else -> null
          }
        if (statusCode != null) {
          return statusCode in RETRYABLE_KINGDOM_STATUS_CODES
        }
        cause = cause.cause
      }
      return false
    }

    private val DATA_WATCHER_PATH_HEADER =
      System.getenv("DATA_WATCHER_PATH_HEADER") ?: "X-DataWatcher-Path"

    private val configBlobKey: String =
      requireNotNull(System.getenv("CONFIG_BLOB_KEY")) {
        "CONFIG_BLOB_KEY environment variable must be set"
      }
    private val runtimeConfigs: EventGroupSyncConfigs = runBlocking {
      EdpAggregatorConfig.getConfigAsProtoMessage(
        configBlobKey,
        EventGroupSyncConfigs.getDefaultInstance(),
      )
    }

    init {
      EdpaTelemetry.ensureInitialized()
    }

    /**
     * Creates an instrumented gRPC channel for the Kingdom Public API.
     *
     * The channel is configured with:
     * - Mutual TLS authentication (certificates loaded from eventGroupSyncConfig)
     * - OpenTelemetry gRPC instrumentation for automatic span and metric creation
     *
     * This channel should be shared across all stubs for the same target to avoid creating
     * expensive duplicate connections.
     *
     * @param target The Kingdom API target (e.g., "kingdom.example.com:443")
     * @param eventGroupSyncConfig Configuration containing certificate file paths for mutual TLS
     * @param certHost The expected certificate hostname (optional, for cert verification) The
     *   caller owns the channel and closes it after the invocation.
     * @return Channel ready for instrumentation and use with multiple stubs
     */
    private fun createKingdomPublicApiChannel(
      target: String,
      eventGroupSyncConfig: EventGroupSyncConfig,
      certHost: String?,
    ): ManagedChannel {
      val cmmsConnection = eventGroupSyncConfig.cmmsConnection
      val certificateFile = File(cmmsConnection.certFilePath)
      val privateKeyFile = File(cmmsConnection.privateKeyFilePath)
      val trustedCertCollectionFile = File(cmmsConnection.certCollectionFilePath)
      require(certificateFile.isFile) {
        "cmms_connection.cert_file_path must point to an existing file: ${certificateFile.path}"
      }
      require(privateKeyFile.isFile) {
        "cmms_connection.private_key_file_path must point to an existing file: ${privateKeyFile.path}"
      }
      require(trustedCertCollectionFile.isFile) {
        "cmms_connection.cert_collection_file_path must point to an existing file: ${trustedCertCollectionFile.path}"
      }
      val signingCerts =
        SigningCerts.fromPemFiles(
          certificateFile = certificateFile,
          privateKeyFile = privateKeyFile,
          trustedCertCollectionFile = trustedCertCollectionFile,
        )

      return buildMutualTlsChannel(target, signingCerts, certHost)
    }

    private fun createSecureComputationControlPlaneChannel(
      target: String,
      certHost: String?,
    ): ManagedChannel {
      val certificateFile = File(EnvVars.checkNotNullOrEmpty("SECURE_COMPUTATION_CERT_FILE"))
      val privateKeyFile = File(EnvVars.checkNotNullOrEmpty("SECURE_COMPUTATION_PRIVATE_KEY_FILE"))
      val trustedCertCollectionFile =
        File(EnvVars.checkNotNullOrEmpty("SECURE_COMPUTATION_CERT_COLLECTION_FILE"))
      require(certificateFile.isFile) {
        "SECURE_COMPUTATION_CERT_FILE must point to an existing file: ${certificateFile.path}"
      }
      require(privateKeyFile.isFile) {
        "SECURE_COMPUTATION_PRIVATE_KEY_FILE must point to an existing file: ${privateKeyFile.path}"
      }
      require(trustedCertCollectionFile.isFile) {
        "SECURE_COMPUTATION_CERT_COLLECTION_FILE must point to an existing file: " +
          trustedCertCollectionFile.path
      }
      return buildMutualTlsChannel(
        target,
        SigningCerts.fromPemFiles(certificateFile, privateKeyFile, trustedCertCollectionFile),
        certHost,
      )
    }
  }
}
