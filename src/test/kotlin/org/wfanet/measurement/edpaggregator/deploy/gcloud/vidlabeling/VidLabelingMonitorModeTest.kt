/*
 * Copyright 2026 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling

import com.google.api.gax.paging.Page
import com.google.cloud.functions.HttpRequest
import com.google.cloud.functions.HttpResponse
import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.Value
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageBatch
import com.google.cloud.storage.StorageBatchResult
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import com.google.type.Date
import io.grpc.ServerCall
import io.grpc.ServerCallHandler
import io.grpc.ServerInterceptor
import io.grpc.ServerInterceptors
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.io.BufferedWriter
import java.io.StringWriter
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.util.Optional
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.BeforeClass
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.config.edpaggregator.vidLabelingConfig
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.SpannerRankIndexBlobService
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.edpaggregator.service.v1alpha.RankIndexBlobService
import org.wfanet.measurement.edpaggregator.telemetry.EdpaTelemetry
import org.wfanet.measurement.edpaggregator.v1alpha.GetRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListUploadHealingOperationsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListUploadHealingStepsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingStep
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingOperationsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingStepsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.uploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.uploadHealingStep
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingMonitor
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingScheduledRunMetrics
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.BlobType
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.admitRankIndexPublicationAttemptRequest
import org.wfanet.measurement.internal.edpaggregator.batchCreateRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.createRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.createRankIndexPublicationAttemptRequest
import org.wfanet.measurement.internal.edpaggregator.encryptedDek
import org.wfanet.measurement.internal.edpaggregator.rankIndexBlob

@RunWith(JUnit4::class)
class VidLabelingMonitorModeTest {
  @Test
  fun `parses the dispatch mode`() {
    assertThat(parseMonitorMode("dispatch")).isEqualTo(MonitorMode.DISPATCH)
  }

  @Test
  fun `parses the health mode`() {
    assertThat(parseMonitorMode("health")).isEqualTo(MonitorMode.HEALTH)
  }

  @Test
  fun `returns null for an unrecognized mode`() {
    assertThat(parseMonitorMode("both")).isNull()
  }

  @Test
  fun `returns null for a null mode`() {
    assertThat(parseMonitorMode(null)).isNull()
  }

  @Test
  fun `returns null for an empty mode`() {
    assertThat(parseMonitorMode("")).isNull()
  }

  @Test
  fun `scheduled modes report independent results and continue after a provider fails`(): Unit =
    runBlocking {
      val reader = InMemoryMetricReader.create()
      SdkMeterProvider.builder().registerMetricReader(reader).build().use { meterProvider ->
        val firstRun = Instant.parse("2026-12-01T00:00:00Z")
        var now = firstRun
        val metrics = VidLabelingScheduledRunMetrics(meterProvider.get("vid-function-test")) { now }
        val providers =
          listOf("dataProviders/first", "dataProviders/second").map { name ->
            vidLabelingConfig { dataProvider = name }
          }
        val monitors = providers.associateWith { mock<VidLabelingMonitor>() }
        val function = VidLabelingMonitorFunction(metrics, { providers }) { monitors.getValue(it) }
        fun invoke(mode: String) {
          val request = mock<HttpRequest>()
          whenever(request.getFirstQueryParameter("mode")).thenReturn(Optional.of(mode))
          val response = mock<HttpResponse>()
          whenever(response.writer).thenReturn(BufferedWriter(StringWriter()))
          function.service(request, response)
          verify(response).setStatusCode(200)
        }
        val completeHealth =
          VidLabelingMonitor.HealthResult(
            stuckUploads = emptyList(),
            failedModelLines = emptyList(),
            missingLabeledOutputs = 0,
            lateArrivingFiles = 0,
            missingDoneBlobs = 0,
            zeroImpressionDates = 0,
            unregisteredDoneBlobs = 0,
            ambiguousDoneMarkerLayouts = 0,
            missingRawFiles = 0,
            dataQualityCheckFailed = false,
            availabilityCheckFailed = false,
            phaseRecoveryCheckFailed = false,
            recoveredTransitions = 0,
            recoveryExhausted = 0,
            unrecoverableRecoveries = 0,
          )
        val first = monitors.getValue(providers.first())
        val second = monitors.getValue(providers.last())
        whenever(first.runHealth()).thenReturn(completeHealth.copy(stuckUploads = listOf("upload")))
        whenever(second.runHealth())
          .thenReturn(completeHealth, completeHealth.copy(phaseRecoveryCheckFailed = true))
        val dispatch = VidLabelingMonitor.DispatchOnlyResult(null, 0, false, false)
        whenever(first.runDispatch()).thenReturn(dispatch.copy(availabilityCheckFailed = true))
        whenever(second.runDispatch()).thenReturn(dispatch)
        invoke("health")
        now = firstRun.plusSeconds(3600)
        invoke("dispatch")
        invoke("health")
        val samples = reader.collectAllMetrics().associateBy { it.name }
        val task = AttributeKey.stringKey("task")
        val provider = AttributeKey.stringKey("data_provider_name")
        val result = AttributeKey.stringKey("result")
        assertThat(
            samples.getValue("edpa.vid_labeling.scheduled_runs").longSumData.points.map {
              Triple(
                it.attributes.get(task),
                it.attributes.get(provider),
                it.attributes.get(result),
              ) to it.value
            }
          )
          .containsExactly(
            Triple("dispatch", "dataProviders/first", "error") to 1L,
            Triple("dispatch", "dataProviders/second", "success") to 1L,
            Triple("health", "dataProviders/first", "success") to 2L,
            Triple("health", "dataProviders/second", "success") to 1L,
            Triple("health", "dataProviders/second", "error") to 1L,
          )
        assertThat(
            samples.getValue("edpa.vid_labeling.scheduled_last_success").longGaugeData.points.map {
              Triple(it.attributes.get(task), it.attributes.get(provider), it.value)
            }
          )
          .containsExactly(
            Triple("dispatch", "dataProviders/second", now.epochSecond),
            Triple("health", "dataProviders/first", now.epochSecond),
            Triple("health", "dataProviders/second", firstRun.epochSecond),
          )
      }
    }

  @Test
  fun `cleanup uses its own opt-in route`() {
    assertThat(parseMonitorMode("cleanup")).isEqualTo(MonitorMode.CLEANUP)
    assertThat(parseCleanupDelete(null)).isNull()
    assertThat(parseCleanupDelete("disabled")).isNull()
    assertThat(parseCleanupDelete("DELETE")).isNull()
    assertThat(parseCleanupDelete("report")).isFalse()
    assertThat(parseCleanupDelete("delete")).isTrue()
  }

  private val database =
    SpannerEmulatorDatabaseRule(spanner, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)
  private var publicationTime = START.plusSeconds(60)
  private val proofTimeReads = AtomicInteger()
  private var modelLineState = RawImpressionUploadModelLine.State.RANKING
  private var healingStep: UploadHealingStep? = null
  private var rejectLaterPage = false
  private val uploadReads = AtomicInteger()
  private val lineReads = AtomicInteger()
  private val healingReads = AtomicInteger()
  private val stepReads = AtomicInteger()
  private val storage = GenerationStorage()
  @Volatile private var publisherAdmission: (suspend () -> Unit)? = null
  @Volatile private var receivedCleanup: CompletableDeferred<Unit>? = null
  private val publisherServer = GrpcTestServerRule {
    addService(
      SpannerRankIndexBlobService(
        database.databaseClient,
        readPublicationTime = {
          publisherAdmission?.invoke()
          START.plusSeconds(60)
        },
      )
    )
  }
  private val publisherStub =
    RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(publisherServer.channel)
  private val internalServer = GrpcTestServerRule {
    addService(
      SpannerRankIndexBlobService(
        database.databaseClient,
        readPublicationTime = {
          proofTimeReads.incrementAndGet()
          publicationTime
        },
      )
    )
  }
  private val rankStub =
    RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(internalServer.channel)
  private val publicServer = GrpcTestServerRule {
    addService(
      ServerInterceptors.intercept(
        RankIndexBlobService(rankStub),
        object : ServerInterceptor {
          override fun <ReqT : Any?, RespT : Any?> interceptCall(
            call: ServerCall<ReqT, RespT>,
            headers: io.grpc.Metadata,
            next: ServerCallHandler<ReqT, RespT>,
          ): ServerCall.Listener<ReqT> {
            if (call.methodDescriptor.bareMethodName == "ListRankIndexPublicationAttempts") {
              receivedCleanup?.complete(Unit)
            }
            return next.startCall(call, headers)
          }
        },
      )
    )
    addService(
      object : RawImpressionUploadServiceCoroutineImplBase() {
        override suspend fun getRawImpressionUpload(request: GetRawImpressionUploadRequest) =
          rawImpressionUpload {
            check(request.name == UPLOAD)
            uploadReads.incrementAndGet()
            name = UPLOAD
            registrationComplete = true
          }
      }
    )
    addService(
      object : RawImpressionUploadModelLineServiceCoroutineImplBase() {
        override suspend fun listRawImpressionUploadModelLines(
          request: ListRawImpressionUploadModelLinesRequest
        ) = listRawImpressionUploadModelLinesResponse {
          check(request.parent == UPLOAD)
          lineReads.incrementAndGet()
          if (request.pageToken.isEmpty()) {
            nextPageToken = "line-page-2"
          } else {
            check(request.pageToken == "line-page-2")
            rawImpressionUploadModelLines += rawImpressionUploadModelLine {
              name = UPLOAD_LINE
              cmmsModelLine = MODEL_LINE
              state = modelLineState
            }
          }
        }
      }
    )
    addService(
      object : UploadHealingOperationServiceCoroutineImplBase() {
        override suspend fun listUploadHealingOperations(
          request: ListUploadHealingOperationsRequest
        ) = listUploadHealingOperationsResponse {
          check(request.parent == PROVIDER)
          healingReads.incrementAndGet()
          when (request.pageToken) {
            "" -> nextPageToken = "operation-page-2"
            "operation-page-2" -> uploadHealingOperations += uploadHealingOperation {
                name = OPERATION
                state = UploadHealingOperation.State.APPROVAL_REQUIRED
              }
            else -> error("unexpected operation page token")
          }
        }

        override suspend fun listUploadHealingSteps(request: ListUploadHealingStepsRequest) =
          listUploadHealingStepsResponse {
            check(request.parent == OPERATION)
            stepReads.incrementAndGet()
            when (request.pageToken) {
              "" -> {
                uploadHealingSteps += uploadHealingStep {
                  cmmsModelLine = MODEL_LINE
                  sourceRawImpressionUpload = "${PROVIDER}/rawImpressionUploads/unrelated"
                }
                nextPageToken = "step-page-2"
              }
              "step-page-2" -> {
                if (rejectLaterPage) throw Status.ABORTED.asRuntimeException()
                healingStep?.let { uploadHealingSteps += it }
              }
              else -> error("unexpected step page token")
            }
          }
      }
    )
  }

  @get:Rule
  val rules = chainRulesSequentially(database, internalServer, publisherServer, publicServer)

  @Test
  fun cleanupFindsAnArchivedRankGenerationWithoutALiveObject() =
    runBlocking<Unit> {
      seedOwner()
      val attempt = allocateRankPair()
      val key = attempt.keys.first()
      storage.archived[key] = 16L
      publicationTime = START.plus(Duration.ofDays(9))
      sweep(delete = false)
      assertThat(storage.archived[key]).isEqualTo(16L)
      sweep(delete = true)
      assertThat(storage.deleteRequests).containsExactly(key to 16L)
      assertThat(storage.archived).isEmpty()
    }

  @Test
  fun rankCleanupAcknowledgesOnlyInDeleteModeAfterTheSessionFence() =
    runBlocking<Unit> {
      seedOwner()
      val abandoned = allocateRankPair()
      val key = abandoned.keys.first()
      publicationTime = START.plus(Duration.ofHours(25))
      sweep(delete = true, clock = { START.plus(Duration.ofDays(9)) })
      assertThat(storage.objects).doesNotContainKey(key)
      assertThat(expiredAttempts().single().cleanupReady).isFalse()
      // The other side of a timed-out upload becomes visible after the first sweep.
      storage.objects[key] = 19L

      publicationTime = START.plus(Duration.ofDays(9))
      sweep(delete = false, clock = { publicationTime })
      assertThat(storage.objects[key]).isEqualTo(19L)
      assertThat(expiredAttempts().single().cleanupReady).isTrue()

      sweep(delete = true, clock = { publicationTime })
      assertThat(storage.objects).doesNotContainKey(key)
      assertThat(storage.deleteRequests).containsExactly(key to 19L)
      assertThat(expiredAttempts()).isEmpty()
    }

  private suspend fun expiredAttempts() =
    org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt
      .RankIndexBlobServiceCoroutineStub(publicServer.channel)
      .listRankIndexPublicationAttempts(
        org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexPublicationAttemptsRequest {
          parent = "$PROVIDER/rawImpressionUploads/-"
          filter = "state = EXPIRED AND storage_bucket = \"$BUCKET\""
        }
      )
      .rankIndexPublicationAttemptsList

  @Test
  fun cleanupComposesWithPublicationGenerationChecksAndSeparateCutoverCheckpoints() =
    runBlocking<Unit> {
      seedOwner()
      val attemptOne = allocateRankPair()
      val attemptTwo = allocateRankPair()
      val simultaneous =
        listOf(attemptOne, attemptTwo)
          .map { pair -> async { pair to runCatching { publish(pair) } } }
          .map { it.await() }
      val winner = simultaneous.single { it.second.isSuccess }.first
      val loser = simultaneous.single { it.second.isFailure }.first
      assertThat(
          (simultaneous.single { it.second.isFailure }.second.exceptionOrNull() as StatusException)
            .status
            .code
        )
        .isEqualTo(Status.Code.ALREADY_EXISTS)
      val crash = allocateRankPair()
      val shard = phaseZero("shard/0/subpoolOffset/7")
      val merged = phaseZero("merged/subpoolOffset/7")
      (winner.keys + loser.keys + crash.keys.take(1) + shard + merged).forEach {
        storage.objects[it] = 17L
      }

      sweep(delete = true)
      assertThat(storage.objects.keys)
        .containsExactlyElementsIn(winner.keys + loser.keys + crash.keys.take(1) + shard + merged)
      publicationTime = START.plus(Duration.ofDays(9))
      // The report traverses this page without touching data or the delete checkpoint.
      val beforeReport =
        storage.checkpoints.filterKeys { it.startsWith("vid-intermediate-cleanup/delete/") }
      sweep(delete = false, pageSize = 2)
      assertThat(storage.deleted).isEmpty()
      assertThat(
          storage.checkpoints.filterKeys { it.startsWith("vid-intermediate-cleanup/delete/") }
        )
        .isEqualTo(beforeReport)
      assertThat(storage.checkpoints.keys.any { it.startsWith("vid-intermediate-cleanup/report/") })
        .isTrue()
      storage.replaceOnDelete = crash.keys.first()
      repeat(5) { sweep(delete = true, pageSize = 2) }
      assertThat(storage.objects.keys)
        .containsExactlyElementsIn(winner.keys + shard + merged + crash.keys.first())
      assertThat(storage.objects.getValue(crash.keys.first())).isEqualTo(18L)
      assertThat(storage.deleteRequests).contains(crash.keys.first() to 17L)
      assertThat(storage.deleteRequests).doesNotContain(crash.keys.first() to 18L)

      modelLineState = RawImpressionUploadModelLine.State.COMPLETED
      healingStep = uploadHealingStep {
        cmmsModelLine = MODEL_LINE
        sourceRawImpressionUpload = UPLOAD
      }
      sweep(delete = true)
      assertThat(storage.objects.keys).containsAtLeast(shard, merged)
      healingStep = null
      repeat(2) { sweep(delete = true) }
      assertThat(storage.objects.keys).containsExactlyElementsIn(winner.keys + crash.keys.first())
      assertThat(storage.phaseZeroBatches).containsExactly(listOf(merged, shard))
    }

  @Test
  fun newHealingStopsTheNextPhaseZeroBatchAndTheReplacementGenerationSurvives() =
    runBlocking<Unit> {
      modelLineState = RawImpressionUploadModelLine.State.COMPLETED
      val shards = (0 until 80).map { phaseZero("shard/0/subpoolOffset/$it") }.sorted()
      shards.forEach { storage.objects[it] = 17L }
      storage.replaceOnDelete = shards.first()
      storage.onPhaseZeroBatchSubmitted = {
        healingStep = uploadHealingStep {
          cmmsModelLine = MODEL_LINE
          sourceRawImpressionUpload = UPLOAD
        }
      }
      sweep(delete = true)
      assertThat(storage.phaseZeroBatches).containsExactly(shards.take(64))
      assertThat(storage.objects.keys).containsExactlyElementsIn(shards.drop(64) + shards.first())
      assertThat(storage.objects.getValue(shards.first())).isEqualTo(18L)
      assertThat(stepReads.get()).isEqualTo(4)
    }

  @Test
  fun publicCleanupOverlapsAnAdmittedPublisher() =
    runBlocking<Unit> {
      seedOwner()
      val winner = allocateRankPair()
      val crash = allocateRankPair()
      (winner.keys + crash.keys).forEach { storage.objects[it] = 17L }
      val admitted = CompletableDeferred<Unit>()
      val release = CompletableDeferred<Unit>()
      val arrived = CompletableDeferred<Unit>()
      publisherAdmission = {
        admitted.complete(Unit)
        release.await()
      }
      receivedCleanup = arrived
      val publisher = async { publish(winner) }
      try {
        withTimeout(5_000) { admitted.await() }
        // While the publication window is open, a public sweep must protect even
        // unregistered objects. The managed Spanner tests exercise lock ordering at closure.
        val cleanup = async { sweep(delete = true) }
        withTimeout(5_000) { arrived.await() }
        release.complete(Unit)
        publisher.await()
        cleanup.await()
        assertThat(storage.deleteRequests).isEmpty()

        publicationTime = START.plus(Duration.ofDays(9))
        sweep(delete = true)
        assertThat(storage.objects.keys).containsExactlyElementsIn(winner.keys)
        assertThat(storage.deleted).containsExactlyElementsIn(crash.keys)
      } finally {
        release.complete(Unit)
      }
    }

  @Test
  fun aReferenceOnTheSecondStepPageOrAnIncompleteReadKeepsPhaseZero() =
    runBlocking<Unit> {
      modelLineState = RawImpressionUploadModelLine.State.COMPLETED
      val shard = phaseZero("shard/0/subpoolOffset/10")
      storage.objects[shard] = 17
      val references =
        listOf(
          uploadHealingStep {
            cmmsModelLine = MODEL_LINE
            sourceRawImpressionUpload = UPLOAD
          },
          uploadHealingStep {
            cmmsModelLine = MODEL_LINE
            recoveryPredecessorRawImpressionUpload = UPLOAD
          },
          uploadHealingStep {
            cmmsModelLine = MODEL_LINE
            replacementRawImpressionUpload = UPLOAD
          },
          uploadHealingStep {
            cmmsModelLine = MODEL_LINE
            rawImpressionUploadModelLine = UPLOAD_LINE
          },
        )
      for ((i, step) in references.withIndex()) {
        healingStep = step
        sweep(delete = true)
        assertThat(storage.objects.keys).containsExactly(shard)
        assertThat(stepReads.get()).isEqualTo(2 * (i + 1))
      }
      healingStep = null
      rejectLaterPage = true
      sweep(delete = true)
      assertThat(storage.objects.keys).containsExactly(shard)
      rejectLaterPage = false
      sweep(delete = true)
      assertThat(storage.objects.keys).isEmpty()
    }

  @Test
  fun metadataCallsGrowWithOwnerBatchesAndPagesRatherThanSubpools() =
    runBlocking<Unit> {
      seedOwner()
      // Healthy winners never reach the storage lookup or the owner metadata services.
      for (subpool in 0 until 40) {
        val pair = allocateRankPair(subpool)
        publish(pair)
        pair.keys.forEach { storage.objects[it] = 17L }
      }
      publicationTime = START.plus(Duration.ofDays(8))
      modelLineState = RawImpressionUploadModelLine.State.COMPLETED
      healingStep = uploadHealingStep {
        cmmsModelLine = MODEL_LINE
        replacementRawImpressionUpload = UPLOAD
      }
      for (subpool in 0 until 40) storage.objects[phaseZero("shard/0/subpoolOffset/$subpool")] = 17L
      proofTimeReads.set(0)
      repeat(2) { sweep(delete = true, pageSize = 40) }
      assertThat(proofTimeReads.get()).isEqualTo(2)
      assertThat(uploadReads.get()).isEqualTo(1)
      assertThat(lineReads.get()).isEqualTo(2)
      assertThat(healingReads.get()).isEqualTo(2)
      assertThat(stepReads.get()).isEqualTo(2)
      assertThat(storage.rankLookups).isEmpty()
      assertThat(storage.deleteRequests).isEmpty()
    }

  private suspend fun sweep(
    delete: Boolean,
    pageSize: Int = 100,
    clock: () -> Instant = Instant::now,
  ) {
    VidIntermediateCleanupJob(
        storage.client,
        "checkpoints",
        VidIntermediateCleanupPolicy(
          Duration.ofDays(7),
          pageSize,
          100,
          Duration.ofMinutes(1),
          delete,
        ),
        mapOf(
          BUCKET to
            listOf(
              CleanupSource(
                PROVIDER,
                lazy { Result.success(publicServer.channel) },
                setOf("gs://$BUCKET"),
                true,
              )
            )
        ),
        clock = clock,
      )
      .run()
  }

  private fun phaseZero(suffix: String) = "upload/$UPLOAD_ID/modelLine/ml1/$suffix"

  private data class RankPair(val attemptId: String, val offset: Int, val keys: List<String>)

  private suspend fun allocateRankPair(offset: Int = 0): RankPair {
    val attempt =
      publisherStub.createRankIndexPublicationAttempt(
        createRankIndexPublicationAttemptRequest {
          requestId = UUID.randomUUID().toString()
          dataProviderResourceId = PROVIDER_ID
          rawImpressionUploadResourceId = UPLOAD_ID
          cmmsModelLine = MODEL_LINE
          poolOffset = offset.toLong()
          storageRoot = "gs://$BUCKET"
        }
      )
    publisherStub.admitRankIndexPublicationAttempt(
      admitRankIndexPublicationAttemptRequest {
        dataProviderResourceId = PROVIDER_ID
        rawImpressionUploadResourceId = UPLOAD_ID
        attemptId = attempt.attemptId
        requestId = UUID.randomUUID().toString()
      }
    )
    return RankPair(
      attempt.attemptId,
      offset,
      listOf(attempt.snapshotUri, attempt.dayOnlyUri).map { it.removePrefix("gs://$BUCKET/") },
    )
  }

  private suspend fun publish(pair: RankPair) =
    publisherStub.batchCreateRankIndexBlobs(
      batchCreateRankIndexBlobsRequest {
        dataProviderResourceId = PROVIDER_ID
        rawImpressionUploadResourceId = UPLOAD_ID
        publicationAttemptId = pair.attemptId
        requests +=
          pair.keys.mapIndexed { index, key ->
            createRankIndexBlobRequest {
              dataProviderResourceId = PROVIDER_ID
              rawImpressionUploadResourceId = UPLOAD_ID
              requestId = UUID.randomUUID().toString()
              rankIndexBlob = rankIndexBlob {
                cmmsModelLine = MODEL_LINE
                poolOffset = pair.offset.toLong()
                blobType =
                  if (index == 0) BlobType.BLOB_TYPE_SNAPSHOT else BlobType.BLOB_TYPE_DAY_ONLY
                blobUri = key
                blobChecksum = ByteString.copyFromUtf8("checksum")
                maxEventDate = Date.newBuilder().setYear(2026).setMonth(12).setDay(1).build()
                encryptedDek = encryptedDek {}
              }
            }
          }
      }
    )

  private suspend fun seedOwner() {
    database.databaseClient.write(
      listOf(
        Mutation.newInsertBuilder("RawImpressionUpload")
          .set("DataProviderResourceId")
          .to(PROVIDER_ID)
          .set("RawImpressionUploadId")
          .to(1L)
          .set("RawImpressionUploadResourceId")
          .to(UPLOAD_ID)
          .set("DoneBlobUri")
          .to("gs://data/done")
          .set("State")
          .to(Value.protoEnum(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED))
          .set("CreateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build(),
        Mutation.newInsertBuilder("RawImpressionUploadModelLine")
          .set("DataProviderResourceId")
          .to(PROVIDER_ID)
          .set("RawImpressionUploadId")
          .to(1L)
          .set("RawImpressionUploadModelLineId")
          .to(1L)
          .set("RawImpressionUploadModelLineResourceId")
          .to("line-row")
          .set("CmmsModelLine")
          .to(MODEL_LINE)
          .set("State")
          .to(
            Value.protoEnum(
              RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING
            )
          )
          .set("PoolOffsets")
          .toInt64Array(emptyList())
          .set("CreateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build(),
      )
    )
  }

  // Fake at the GCS SDK boundary; the production store supplies real listing, cursor and
  // generation options. Reject a delete that omits the generation selector or precondition.
  private class GenerationStorage {
    val objects = sortedMapOf<String, Long>()
    val archived = sortedMapOf<String, Long>()
    val checkpoints = mutableMapOf<String, Pair<Long, String>>()
    val deleted = mutableListOf<String>()
    val deleteRequests = mutableListOf<Pair<String, Long>>()
    val phaseZeroBatches = mutableListOf<List<String>>()
    var onPhaseZeroBatchSubmitted: () -> Unit = {}
    var replaceOnDelete: String? = null
    private var nextCheckpoint = 100L
    private val partition =
      VidIntermediateCleanup.partitions(BUCKET).single {
        it.prefix.isEmpty() && "upload/$UPLOAD_ID/" >= it.start && "upload/$UPLOAD_ID/" < it.end
      }
    val rankLookups = mutableListOf<String>()

    val client: Storage =
      mock(
        defaultAnswer = { call ->
          val options = (call.rawArguments.lastOrNull() as? Array<*>)?.toList().orEmpty()
          when (call.method.name) {
            "get" -> {
              val id = call.getArgument<BlobId>(0)
              check(id.bucket == "checkpoints")
              checkpoints[id.name]?.let { blob(id.bucket, id.name, it.first, OLD) }
            }
            "readAllBytes" -> {
              val id = call.getArgument<BlobId>(0)
              val saved = checkpoints.getValue(id.name)
              check(id.generation == saved.first)
              saved.second.toByteArray()
            }
            "create" -> {
              val info = call.getArgument<BlobInfo>(0)
              val data = call.getArgument<ByteArray>(1)
              val previous = checkpoints[info.name]
              check(
                options.contains(
                  previous?.let { Storage.BlobTargetOption.generationMatch(it.first) }
                    ?: Storage.BlobTargetOption.doesNotExist()
                )
              )
              val generation = nextCheckpoint++
              checkpoints[info.name] = generation to data.decodeToString()
              blob(info.bucket, info.name, generation, OLD)
            }
            "list" -> {
              check(call.getArgument<String>(0) == BUCKET)
              check(options.contains(Storage.BlobListOption.versions(true)))
              val size =
                listOf(1, 2, 40, 100).single {
                  options.contains(Storage.BlobListOption.pageSize(it.toLong()))
                }
              val candidates =
                if (options.contains(Storage.BlobListOption.startOffset(partition.start))) {
                  val after =
                    objects.keys.lastOrNull {
                      options.contains(Storage.BlobListOption.pageToken(it))
                    }
                      ?: deleteRequests
                        .map { it.first }
                        .lastOrNull { options.contains(Storage.BlobListOption.pageToken(it)) }
                  objects.entries.filter { after == null || it.key > after }
                } else if (size == 1) {
                  val destinations =
                    (objects.keys + archived.keys).filter {
                      options.contains(Storage.BlobListOption.prefix(it))
                    }
                  rankLookups.addAll(destinations)
                  destinations
                    .map { it to (objects[it] ?: archived.getValue(it)) }
                    .toMap()
                    .entries
                    .toList()
                } else emptyList()
              val page = candidates.take(size)
              val blobs =
                page.map { (name, generation) ->
                  blob(BUCKET, name, generation, if (generation == 18L) Instant.now() else OLD)
                }
              mock<Page<Blob>>().also {
                whenever(it.values).thenReturn(blobs)
                whenever(it.nextPageToken)
                  .thenReturn(if (candidates.size > size) page.last().key else null)
              }
            }
            "batch" -> newBatch()
            "delete" -> delete(call.getArgument(0), options)
            else -> error("Unexpected Storage call: ${call.method.name}")
          }
        }
      )

    private fun newBatch(): StorageBatch {
      val requests = mutableListOf<Pair<BlobId, List<*>>>()
      val results = mutableListOf<Result<Boolean>>()
      return mock(
        defaultAnswer = { call ->
          when (call.method.name) {
            "delete" -> {
              val id = call.getArgument<BlobId>(0)
              val options = (call.rawArguments.last() as Array<*>).toList()
              val index = requests.size
              requests += id to options
              mock<StorageBatchResult<Boolean>>(
                defaultAnswer = {
                  check(it.method.name == "get")
                  results[index].getOrThrow()
                }
              )
            }
            "submit" -> {
              phaseZeroBatches += requests.map { it.first.name }
              results += requests.map { (id, options) -> runCatching { delete(id, options) } }
              onPhaseZeroBatchSubmitted()
              null
            }
            else -> error("Unexpected StorageBatch call")
          }
        }
      )
    }

    private fun delete(id: BlobId, options: List<*>): Boolean {
      check(id.bucket == BUCKET)
      val generation = checkNotNull(id.generation)
      check(options.contains(Storage.BlobSourceOption.generationMatch(generation)))
      deleteRequests += id.name to generation
      if (id.name == replaceOnDelete) {
        objects[id.name] = 18L
        replaceOnDelete = null
      }
      when (generation) {
        objects[id.name] -> objects.remove(id.name)
        archived[id.name] -> archived.remove(id.name)
        else -> throw StorageException(412, "generation mismatch")
      }
      deleted += id.name
      return true
    }

    private fun blob(bucket: String, name: String, generation: Long, created: Instant): Blob =
      mock<Blob>().also {
        val id = BlobId.of(bucket, name, generation)
        whenever(it.blobId).thenReturn(id)
        whenever(it.name).thenReturn(name)
        whenever(it.generation).thenReturn(generation)
        whenever(it.createTimeOffsetDateTime).thenReturn(created.atOffset(ZoneOffset.UTC))
      }
  }

  companion object {
    @BeforeClass
    @JvmStatic
    fun initializeTelemetry() {
      EdpaTelemetry.ensureInitialized()
    }

    @get:ClassRule @JvmStatic val spanner = SpannerEmulatorRule()
    private const val BUCKET = "data"
    private const val PROVIDER_ID = "provider"
    private const val PROVIDER = "dataProviders/" + PROVIDER_ID
    private const val UPLOAD_ID = "rawImpressionUpload-0"
    private const val UPLOAD = PROVIDER + "/rawImpressionUploads/" + UPLOAD_ID
    private const val UPLOAD_LINE = UPLOAD + "/rawImpressionUploadModelLines/line-row"
    private const val MODEL_LINE = "modelProviders/mp1/modelSuites/ms1/modelLines/ml1"
    private const val OPERATION = PROVIDER + "/uploadHealingOperations/op"
    private val START = Instant.parse("2026-10-01T00:00:00Z")
    private val OLD = Instant.EPOCH
  }
}
