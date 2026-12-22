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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Any
import com.google.protobuf.TextFormat
import com.google.protobuf.TypeRegistry
import com.google.protobuf.timestamp
import com.google.protobuf.util.JsonFormat
import com.google.type.date
import com.google.type.interval
import io.grpc.Metadata
import io.grpc.ServerCall
import io.grpc.ServerCallHandler
import io.grpc.ServerInterceptor
import io.grpc.ServerInterceptors
import io.grpc.Status
import io.netty.handler.ssl.ClientAuth
import java.io.File
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Path
import java.nio.file.Paths
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
import java.util.logging.Logger
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.atLeastOnce
import org.mockito.kotlin.mock
import org.mockito.kotlin.stub
import org.mockito.kotlin.times
import org.mockito.kotlin.verifyBlocking
import org.mockito.kotlin.whenever
import org.wfanet.measurement.api.v2alpha.DataProvider
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.GetDataProviderRequest
import org.wfanet.measurement.api.v2alpha.ReplaceDataAvailabilityIntervalsRequest
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.CommonServer
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.toJson
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfigKt.modelLineList
import org.wfanet.measurement.config.edpaggregator.StorageParamsKt.fileSystemStorage
import org.wfanet.measurement.config.edpaggregator.copy
import org.wfanet.measurement.config.edpaggregator.dataAvailabilitySyncConfig
import org.wfanet.measurement.config.edpaggregator.dataAvailabilitySyncConfigs
import org.wfanet.measurement.config.edpaggregator.storageParams
import org.wfanet.measurement.config.edpaggregator.transportLayerSecurityParams
import org.wfanet.measurement.edpaggregator.v1alpha.AcquireDataAvailabilitySyncLeaseRequest
import org.wfanet.measurement.edpaggregator.v1alpha.BatchCreateImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ComputeModelLineBoundsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ComputeModelLineBoundsResponseKt.modelLineBoundMapEntry
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLease
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.EventGroupSyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.GetRawImpressionUploadModelLineRequest
import org.wfanet.measurement.edpaggregator.v1alpha.GetRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkRawImpressionUploadModelLineAvailabilitySynchronizedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.ReleaseDataAvailabilitySyncLeaseRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RenewDataAvailabilitySyncLeaseRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ValidateDataAvailabilitySyncLeaseRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.blobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.computeModelLineBoundsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.dataAvailabilitySyncLease
import org.wfanet.measurement.edpaggregator.v1alpha.dataAvailabilitySyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.eventGroupSyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.externalDataAvailabilitySyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadModelLineRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.vidlabeler.LabeledImpressionsBlobKeys
import org.wfanet.measurement.edpaggregator.vidlabeling.DataAvailabilitySyncWorkItems
import org.wfanet.measurement.gcloud.testing.FunctionsFrameworkInvokerProcess
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItem as InternalWorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CompleteWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.FailWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.FailWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.RenewWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttempt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineImplBase
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.WorkItemParamsKt.dataPathParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineImplBase
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.copy
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItemAttempt
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient

@RunWith(JUnit4::class)
class DataAvailabilitySyncFunctionTest {
  @Test
  fun `publication can resolve the model version while holding the sync throttle`() = runBlocking {
    val throttler = DataAvailabilitySyncThrottler(Clock.systemUTC(), Duration.ZERO)
    val resolved = withTimeout(5000) { throttler.onReady { throttler.resolveModelVersion { 6 } } }
    assertThat(resolved).isEqualTo(6)
  }

  @Test
  fun `legacy sync request cannot substitute provider storage or remove the validation policy`() {
    val deployed =
      org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig.newBuilder()
        .setDataProvider("dataProviders/AAAAAAAAAAE")
        .setEdpImpressionPath("operator/publisher")
        .setExternalLabeledValidation(
          org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig
            .ExternalLabeledValidation
            .newBuilder()
            .setProofPrefixUri("gs://private/validation")
        )
        .build()
    val request =
      deployed
        .toBuilder()
        .clearExternalLabeledValidation()
        .setEdpImpressionPath("untrusted")
        .build()
    assertThat(trustedLegacyConfig(request, listOf(deployed))).isEqualTo(deployed)
  }

  @Test
  fun `provider without external validation policy keeps its deployed configuration`() {
    val deployed =
      org.wfanet.measurement.config.edpaggregator.dataAvailabilitySyncConfig {
        dataProvider = "dataProviders/AAAAAAAAAAE"
        vidLabeledImpressionPath = "managed/publisher"
      }
    val request =
      deployed
        .toBuilder()
        .setExternalLabeledValidation(
          org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig
            .ExternalLabeledValidation
            .newBuilder()
            .setProofPrefixUri("gs://untrusted/validation")
        )
        .build()

    val resolved = trustedLegacyConfig(request, listOf(deployed))
    assertThat(resolved).isEqualTo(deployed)
    assertThat(resolved.hasExternalLabeledValidation()).isFalse()
  }

  private lateinit var grpcServer: CommonServer
  private lateinit var functionProcess: FunctionsFrameworkInvokerProcess

  @Volatile private var batchCreateStatus: Status? = null
  private val registeredMetadata = ConcurrentHashMap<String, ImpressionMetadata>()
  private val capturedTraceparentHeaders = Collections.synchronizedList(mutableListOf<String>())
  private val capturedGrpcTraceBinHeaders = Collections.synchronizedList(mutableListOf<ByteArray>())
  private val traceparentKey = Metadata.Key.of("traceparent", Metadata.ASCII_STRING_MARSHALLER)
  private val grpcTraceBinKey = Metadata.Key.of("grpc-trace-bin", Metadata.BINARY_BYTE_MARSHALLER)
  private val metadataCaptureInterceptor =
    object : ServerInterceptor {
      override fun <ReqT, RespT> interceptCall(
        call: ServerCall<ReqT, RespT>,
        headers: Metadata,
        next: ServerCallHandler<ReqT, RespT>,
      ): ServerCall.Listener<ReqT> {
        headers[traceparentKey]?.let { capturedTraceparentHeaders.add(it) }
        headers[grpcTraceBinKey]?.let { capturedGrpcTraceBinHeaders.add(it) }
        return next.startCall(call, headers)
      }
    }

  private val dataProvidersServiceMock: DataProvidersCoroutineImplBase = mockService {
    onBlocking { getDataProvider(any<GetDataProviderRequest>()) }
      .thenAnswer { DataProvider.getDefaultInstance() }
    onBlocking { replaceDataAvailabilityIntervals(any<ReplaceDataAvailabilityIntervalsRequest>()) }
      .thenAnswer { DataProvider.getDefaultInstance() }
  }

  private val impressionMetadataServiceMock: ImpressionMetadataServiceCoroutineImplBase =
    mockService {
      onBlocking { listImpressionMetadata(any<ListImpressionMetadataRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
          listImpressionMetadataResponse {
            impressionMetadata +=
              registeredMetadata.values.filter {
                (request.filter.blobUriPrefix.isEmpty() ||
                  it.blobUri.startsWith(request.filter.blobUriPrefix)) &&
                  (request.filter.blobUrisList.isEmpty() ||
                    it.blobUri in request.filter.blobUrisList)
              }
          }
        }
      onBlocking { batchCreateImpressionMetadata(any<BatchCreateImpressionMetadataRequest>()) }
        .thenAnswer { invocation ->
          batchCreateStatus?.let { throw it.asException() }
          val request = invocation.getArgument<BatchCreateImpressionMetadataRequest>(0)
          batchCreateImpressionMetadataResponse {
            impressionMetadata +=
              request.requestsList.map { create ->
                create.impressionMetadata
                  .copy {
                    name =
                      "${request.parent}/impressionMetadata/registered-${registeredMetadata.size}"
                    state = ImpressionMetadata.State.ACTIVE
                  }
                  .also { registeredMetadata[it.blobUri] = it }
              }
          }
        }
      onBlocking { computeModelLineBounds(any<ComputeModelLineBoundsRequest>()) }
        .thenAnswer { invocation ->
          computeModelLineBoundsResponse {
            modelLineBounds += modelLineBoundMapEntry {
              key = "modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line"
              value = interval {
                startTime = timestamp { seconds = 1735689600 } // 2025-01-01T00:00:00Z
                endTime = timestamp { seconds = 1736467200 } // 2025-01-10T00:00:00Z
              }
            }
          }
        }
    }

  private val registeredFiles =
    mutableMapOf(
      RAW_UPLOAD to
        listOf(
          rawImpressionUploadFile {
            name = "$RAW_UPLOAD/files/file-1"
            blobUri = RAW_INPUT_BLOB_URI
            sizeBytes = 1L
            eventDate = date {
              year = 2025
              month = 1
              day = 5
            }
            blobGeneration = 1L
          },
          rawImpressionUploadFile {
            name = "$RAW_UPLOAD/files/file-2"
            blobUri = OTHER_DATE_RAW_INPUT_BLOB_URI
            sizeBytes = 1L
            eventDate = date {
              year = 2025
              month = 1
              day = 6
            }
            blobGeneration = 1L
          },
        )
    )
  private val listedModelLineNames = mutableListOf(RAW_MODEL_LINE)

  private val rawImpressionUploadServiceMock: RawImpressionUploadServiceCoroutineImplBase =
    mockService {
      onBlocking { getRawImpressionUpload(any<GetRawImpressionUploadRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<GetRawImpressionUploadRequest>(0)
          check(request.name in registeredFiles) { "Unknown registered upload: ${request.name}" }
          rawImpressionUpload {
            name = request.name
            state = RawImpressionUpload.State.ACTIVE
            registrationComplete = true
          }
        }
    }

  private val rawImpressionUploadFileServiceMock: RawImpressionUploadFileServiceCoroutineImplBase =
    mockService {
      onBlocking { listRawImpressionUploadFiles(any<ListRawImpressionUploadFilesRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListRawImpressionUploadFilesRequest>(0)
          val files =
            if (request.parent == "$DATA_PROVIDER/rawImpressionUploads/-") {
              check(request.filter.blobUriInList.isNotEmpty())
              registeredFiles.values.flatten().filter { it.blobUri in request.filter.blobUriInList }
            } else {
              checkNotNull(registeredFiles[request.parent]) { "Unknown upload: ${request.parent}" }
            }
          val offset = request.pageToken.removePrefix("offset-").ifEmpty { "0" }.toInt()
          listRawImpressionUploadFilesResponse {
            rawImpressionUploadFiles += files.drop(offset).take(1)
            if (offset + 1 < files.size) nextPageToken = "offset-${offset + 1}"
          }
        }
    }

  private val rawImpressionUploadModelLineServiceMock:
    RawImpressionUploadModelLineServiceCoroutineImplBase =
    mockService {
      onBlocking { getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<GetRawImpressionUploadModelLineRequest>(0)
          readyAvailabilityParent(request.name)
        }

      onBlocking {
          listRawImpressionUploadModelLines(any<ListRawImpressionUploadModelLinesRequest>())
        }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
          check(request.parent == "$DATA_PROVIDER/rawImpressionUploads/-")
          check(request.pageToken.isEmpty())
          val rows = runBlocking {
            listedModelLineNames.map { name ->
              rawImpressionUploadModelLineServiceMock.getRawImpressionUploadModelLine(
                getRawImpressionUploadModelLineRequest { this.name = name }
              )
            }
          }
          listRawImpressionUploadModelLinesResponse {
            rawImpressionUploadModelLines +=
              rows.filter { it.cmmsModelLine == request.filter.cmmsModelLine }
          }
        }

      onBlocking {
          markRawImpressionUploadModelLineAvailabilitySynchronized(
            any<MarkRawImpressionUploadModelLineAvailabilitySynchronizedRequest>()
          )
        }
        .thenAnswer { invocation ->
          val request =
            invocation.getArgument<MarkRawImpressionUploadModelLineAvailabilitySynchronizedRequest>(
              0
            )
          rawImpressionUploadModelLine {
            name = request.name
            state = RawImpressionUploadModelLine.State.COMPLETED
          }
        }
    }

  private val dataAvailabilitySyncLeaseServiceMock:
    DataAvailabilitySyncLeaseServiceCoroutineImplBase =
    mockService {
      onBlocking {
          acquireDataAvailabilitySyncLease(any<AcquireDataAvailabilitySyncLeaseRequest>())
        }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<AcquireDataAvailabilitySyncLeaseRequest>(0)
          dataAvailabilitySyncLease {
            name = request.name
            state = DataAvailabilitySyncLease.State.ACTIVE
            etag = "etag"
          }
        }
      onBlocking { renewDataAvailabilitySyncLease(any<RenewDataAvailabilitySyncLeaseRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<RenewDataAvailabilitySyncLeaseRequest>(0)
          dataAvailabilitySyncLease {
            name = request.name
            state = DataAvailabilitySyncLease.State.ACTIVE
            etag = "renewed-etag"
          }
        }
      onBlocking {
          validateDataAvailabilitySyncLease(any<ValidateDataAvailabilitySyncLeaseRequest>())
        }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ValidateDataAvailabilitySyncLeaseRequest>(0)
          dataAvailabilitySyncLease {
            name = request.name
            state = DataAvailabilitySyncLease.State.ACTIVE
            etag = request.etag
          }
        }
      onBlocking {
          releaseDataAvailabilitySyncLease(any<ReleaseDataAvailabilitySyncLeaseRequest>())
        }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ReleaseDataAvailabilitySyncLeaseRequest>(0)
          dataAvailabilitySyncLease {
            name = request.name
            state = DataAvailabilitySyncLease.State.RELEASED
            etag = "released-etag"
          }
        }
    }

  private val workItemAttemptsServiceMock: WorkItemAttemptsCoroutineImplBase = mockService {
    onBlocking { createWorkItemAttempt(any<CreateWorkItemAttemptRequest>()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<CreateWorkItemAttemptRequest>(0)
        workItemAttempt {
          name = "${request.parent}/workItemAttempts/${request.workItemAttemptId}"
          state = WorkItemAttempt.State.ACTIVE
          attemptNumber = 1
        }
      }
    onBlocking { renewWorkItemAttempt(any<RenewWorkItemAttemptRequest>()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<RenewWorkItemAttemptRequest>(0)
        workItemAttempt {
          name = request.name
          state = WorkItemAttempt.State.ACTIVE
          attemptNumber = 1
        }
      }
    onBlocking { completeWorkItemAttempt(any<CompleteWorkItemAttemptRequest>()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<CompleteWorkItemAttemptRequest>(0)
        workItemAttempt {
          name = request.name
          state = WorkItemAttempt.State.SUCCEEDED
          attemptNumber = 1
        }
      }
    onBlocking { failWorkItemAttempt(any<FailWorkItemAttemptRequest>()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<FailWorkItemAttemptRequest>(0)
        workItemAttempt {
          name = request.name
          state = WorkItemAttempt.State.FAILED
          attemptNumber = 1
          errorMessage = request.errorMessage
        }
      }
  }

  private val workItemsServiceMock: WorkItemsCoroutineImplBase = mockService {
    onBlocking { failWorkItem(any<FailWorkItemRequest>()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<FailWorkItemRequest>(0)
        workItem {
          name = request.name
          state = WorkItem.State.FAILED
          generation = request.expectedWorkItemGeneration
        }
      }
  }

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(ServerInterceptors.intercept(dataProvidersServiceMock, metadataCaptureInterceptor))
    addService(
      ServerInterceptors.intercept(impressionMetadataServiceMock, metadataCaptureInterceptor)
    )
    addService(
      ServerInterceptors.intercept(rawImpressionUploadServiceMock, metadataCaptureInterceptor)
    )
    addService(
      ServerInterceptors.intercept(
        rawImpressionUploadModelLineServiceMock,
        metadataCaptureInterceptor,
      )
    )
    addService(
      ServerInterceptors.intercept(rawImpressionUploadFileServiceMock, metadataCaptureInterceptor)
    )
    addService(
      ServerInterceptors.intercept(dataAvailabilitySyncLeaseServiceMock, metadataCaptureInterceptor)
    )
    addService(
      ServerInterceptors.intercept(workItemAttemptsServiceMock, metadataCaptureInterceptor)
    )
    addService(ServerInterceptors.intercept(workItemsServiceMock, metadataCaptureInterceptor))
  }

  @get:Rule val tempFolder = TemporaryFolder()

  @Before
  fun startInfra() {
    batchCreateStatus = null
    capturedTraceparentHeaders.clear()
    capturedGrpcTraceBinHeaders.clear()
    /** Start gRPC server with mock EventGroups service */
    grpcServer =
      CommonServer.fromParameters(
          verboseGrpcLogging = true,
          certs = serverCerts,
          clientAuth = ClientAuth.REQUIRE,
          nameForLogging = "DataAvailabilityServers",
          services =
            listOf(
              ServerInterceptors.intercept(
                dataProvidersServiceMock.bindService(),
                metadataCaptureInterceptor,
              ),
              ServerInterceptors.intercept(
                impressionMetadataServiceMock.bindService(),
                metadataCaptureInterceptor,
              ),
              ServerInterceptors.intercept(
                rawImpressionUploadServiceMock.bindService(),
                metadataCaptureInterceptor,
              ),
              ServerInterceptors.intercept(
                rawImpressionUploadFileServiceMock.bindService(),
                metadataCaptureInterceptor,
              ),
              ServerInterceptors.intercept(
                rawImpressionUploadModelLineServiceMock.bindService(),
                metadataCaptureInterceptor,
              ),
              ServerInterceptors.intercept(
                dataAvailabilitySyncLeaseServiceMock.bindService(),
                metadataCaptureInterceptor,
              ),
              ServerInterceptors.intercept(
                workItemAttemptsServiceMock.bindService(),
                metadataCaptureInterceptor,
              ),
              ServerInterceptors.intercept(
                workItemsServiceMock.bindService(),
                metadataCaptureInterceptor,
              ),
            ),
        )
        .start()
    functionProcess =
      FunctionsFrameworkInvokerProcess(
        javaBinaryPath = FUNCTION_BINARY_PATH,
        classTarget = GCG_TARGET,
      )
    logger.info("Started gRPC server on port ${grpcServer.port}")
  }

  @After
  fun cleanUp() {
    try {
      if (::functionProcess.isInitialized) {
        functionProcess.close()
      }
    } finally {
      if (::grpcServer.isInitialized) {
        grpcServer.shutdown()
      }
    }
  }

  @Test
  fun `DataWatcher generation must be present and positive`() {
    for (value in listOf<String?>(null, "invalid", "0", "-1")) {
      assertFailsWith<IllegalArgumentException> { parseDataWatcherGeneration(value) }
    }
    assertThat(parseDataWatcherGeneration(DONE_BLOB_GENERATION.toString()))
      .isEqualTo(DONE_BLOB_GENERATION)
  }

  @Test
  fun `external WorkItem scans external folder without raw-upload discovery or bookkeeping`() =
    runBlocking {
      executeExternalWorkItem("edp/edp_name")
      assertExternalWorkItemCompleted("edp/edp_name")
    }

  @Test
  fun `external WorkItem uses its model line source prefix in the same bucket`() = runBlocking {
    executeExternalWorkItem("edp/alternate-external")
    assertExternalWorkItemCompleted("edp/alternate-external")
  }

  @Test
  fun `external WorkItem cannot scan the VID Labeler root`() = runBlocking {
    executeExternalWorkItem("vid-labeled-impressions/edp/edp_name")
    verifyBlocking(workItemsServiceMock) { failWorkItem(any()) }
    verifyBlocking(workItemAttemptsServiceMock, times(0)) { completeWorkItemAttempt(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(rawImpressionUploadModelLineServiceMock, times(0)) {
      markRawImpressionUploadModelLineAvailabilitySynchronized(any())
    }
  }

  @Test
  fun `enrolled external WorkItem cannot publish without a verifiable finalized snapshot`() =
    runBlocking {
      executeExternalWorkItem("edp/edp_name", enrolled = true)
      verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(any()) }
      verifyBlocking(workItemAttemptsServiceMock, times(0)) { completeWorkItemAttempt(any()) }
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    }

  private suspend fun executeExternalWorkItem(sourceRoot: String, enrolled: Boolean = false) {
    val configBuilder =
      fileSystemDataAvailabilitySyncConfig()
        .toBuilder()
        .setEdpImpressionPath("edp/edp_name/vid-labeler")
        .setExternalImpressionPath("edp/edp_name")
        .setDataAvailabilityStorage(
          storageParams {
            gcs =
              org.wfanet.measurement.config.edpaggregator.StorageParamsKt.gcsStorage {
                bucketName = "bucket"
              }
          }
        )
    if (enrolled) {
      configBuilder.setExternalLabeledValidation(
        DataAvailabilitySyncConfig.ExternalLabeledValidation.newBuilder()
          .setProofPrefixUri("gs://config/validation")
          .putModelBindings(
            MODEL_LINE,
            DataAvailabilitySyncConfig.ExternalLabeledValidation.ModelBinding.newBuilder()
              .setPopulationSpecUri("gs://models/population")
              .setEventDescriptorUri("gs://models/descriptor")
              .setEventType("test.Event")
              .build(),
          )
      )
    }
    if (sourceRoot != "edp/edp_name") {
      configBuilder.putModelLineDataSources(
        MODEL_LINE,
        DataAvailabilitySyncConfig.ModelLineDataSource.newBuilder()
          .setStorage(configBuilder.dataAvailabilityStorage)
          .setEdpImpressionPath(sourceRoot)
          .build(),
      )
    }
    val config = configBuilder.build()
    val configDir = File(tempFolder.root, "configbucket").apply { mkdirs() }
    File(configDir, "config.textproto")
      .writeText(
        TextFormat.printer().printToString(dataAvailabilitySyncConfigs { configs += config })
      )
    val folder = "$sourceRoot/model-line/some-model-line/2025-01-05"
    val outputKey = "$folder/external-output"
    val storage = FileSystemStorageClient(tempFolder.root)
    storage.writeBlob(outputKey, emptyFlow())
    storage.writeBlob(
      "$outputKey.metadata.binpb",
      flowOf(
        blobDetails {
            blobUri = "gs://bucket/$outputKey"
            eventGroupReferenceId = "external-reference"
            modelLine = MODEL_LINE
            interval = interval {
              startTime = timestamp { seconds = 1736035200 }
              endTime = timestamp { seconds = 1736121600 }
            }
          }
          .toByteString()
      ),
    )
    storage.writeBlob("$folder/done", emptyFlow())
    val port =
      functionProcess.start(
        mapOf(
          "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
          "KINGDOM_CERT_HOST" to "localhost",
          "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
          "IMPRESSION_METADATA_CERT_HOST" to "localhost",
          "SECURE_COMPUTATION_CONTROL_PLANE_TARGET" to "localhost:${grpcServer.port}",
          "SECURE_COMPUTATION_CERT_HOST" to "localhost",
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
        )
      )
    val task = workItem {
      name = WORK_ITEM_NAME
      generation = 1L
      workItemParams =
        Any.pack(
          workItemParams {
            appParams =
              Any.pack(externalDataAvailabilitySyncParams { dataProvider = DATA_PROVIDER })
            dataPathParams = dataPathParams {
              dataPath = "gs://bucket/$folder/done"
              generation = 123L
              createTime = timestamp { seconds = 1_800_000_000L }
            }
          }
        )
    }
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .header("Content-Type", "application/octet-stream")
        .POST(HttpRequest.BodyPublishers.ofByteArray(task.toByteArray()))
        .build()
    val response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString())
    if (enrolled) {
      assertThat(response.statusCode()).isAtLeast(500)
    } else {
      assertThat(response.statusCode()).isEqualTo(200)
    }
  }

  private fun assertExternalWorkItemCompleted(sourceRoot: String) {
    verifyBlocking(workItemAttemptsServiceMock) { completeWorkItemAttempt(any()) }
    verifyBlocking(rawImpressionUploadFileServiceMock, times(0)) {
      listRawImpressionUploadFiles(any())
    }
    verifyBlocking(rawImpressionUploadModelLineServiceMock, times(0)) {
      markRawImpressionUploadModelLineAvailabilitySynchronized(any())
    }
    val folder = "$sourceRoot/model-line/some-model-line/2025-01-05"
    val outputKey = "$folder/external-output"
    val metadata = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock) {
      batchCreateImpressionMetadata(metadata.capture())
    }
    assertThat(
        metadata.firstValue.requestsList.single().impressionMetadata.outputDoneBlobGeneration
      )
      .isEqualTo(123L)
    assertThat(metadata.firstValue.requestsList.single().impressionMetadata.blobUri)
      .isEqualTo("gs://bucket/$outputKey.metadata.binpb")
  }

  @Test
  fun `trigger data source is selected by configured bucket and path`() {
    val config =
      DataAvailabilitySyncConfig.newBuilder()
        .setEdpImpressionPath("edp/default")
        .setDataAvailabilityStorage(
          org.wfanet.measurement.config.edpaggregator.StorageParams.newBuilder()
            .setGcs(
              org.wfanet.measurement.config.edpaggregator.StorageParams.GcsStorage.newBuilder()
                .setBucketName("default-bucket")
            )
        )
        .putModelLineDataSources(
          MODEL_LINE,
          DataAvailabilitySyncConfig.ModelLineDataSource.newBuilder()
            .setStorage(
              org.wfanet.measurement.config.edpaggregator.StorageParams.newBuilder()
                .setGcs(
                  org.wfanet.measurement.config.edpaggregator.StorageParams.GcsStorage.newBuilder()
                    .setBucketName("legacy-bucket")
                )
            )
            .setEdpImpressionPath("edp/legacy")
            .build(),
        )
        .build()

    val selected =
      selectTriggerDataSource(
        config,
        "gs://legacy-bucket/edp/legacy/model-line/model-line-1/2026-10-05/done",
      )

    assertThat(selected.storage.gcs.bucketName).isEqualTo("legacy-bucket")
    assertThat(selected.edpImpressionPath).isEqualTo("edp/legacy")
  }

  @Test
  fun `Secure Computation connection is independent from metadata connection`() {
    val config =
      fileSystemDataAvailabilitySyncConfig()
        .toBuilder()
        .setSecureComputationControlPlaneConnection(
          transportLayerSecurityParams {
            certFilePath = "/control-plane/cert.pem"
            privateKeyFilePath = "/control-plane/key.pem"
            certCollectionFilePath = "/control-plane/root.pem"
          }
        )
        .build()

    assertThat(requireSecureComputationControlPlaneConnection(config))
      .isEqualTo(config.secureComputationControlPlaneConnection)
    assertThat(config.secureComputationControlPlaneConnection)
      .isNotEqualTo(config.impressionMetadataStorageConnection)
    assertFailsWith<IllegalArgumentException> {
      requireSecureComputationControlPlaneConnection(
        config.toBuilder().clearSecureComputationControlPlaneConnection().build()
      )
    }
  }

  @Test
  fun `raw upload file listing throttles every page and filters the event date`() = runBlocking {
    val stub = mock<RawImpressionUploadFileServiceCoroutineStub>()
    whenever(stub.listRawImpressionUploadFiles(any(), any<Metadata>())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRawImpressionUploadFilesRequest>(0)
      when (request.pageToken) {
        "" ->
          listRawImpressionUploadFilesResponse {
            rawImpressionUploadFiles += rawImpressionUploadFile {
              blobUri = RAW_INPUT_BLOB_URI
              eventDate = date {
                year = 2025
                month = 1
                day = 5
              }
            }
            rawImpressionUploadFiles += rawImpressionUploadFile {
              blobUri = OTHER_DATE_RAW_INPUT_BLOB_URI
              eventDate = date {
                year = 2025
                month = 1
                day = 6
              }
            }
            nextPageToken = "next"
          }
        "next" ->
          listRawImpressionUploadFilesResponse {
            rawImpressionUploadFiles += rawImpressionUploadFile {
              blobUri = RAW_INPUT_BLOB_URI
              eventDate = date {
                year = 2025
                month = 1
                day = 5
              }
            }
            rawImpressionUploadFiles += rawImpressionUploadFile {
              blobUri = "gs://raw-bucket/upload/input-2.parquet"
              eventDate = date {
                year = 2025
                month = 1
                day = 5
              }
            }
          }
        else -> error("Unexpected page token ${request.pageToken}")
      }
    }
    var throttledCalls = 0
    val throttler =
      object : Throttler {
        override suspend fun <T> onReady(block: suspend () -> T): T {
          throttledCalls++
          return block()
        }
      }
    val input =
      DataAvailabilitySyncWorkItem.parse(
        workItem {
          name = WORK_ITEM_NAME
          generation = 1L
          workItemParams =
            Any.pack(
              workItemParams {
                appParams =
                  Any.pack(
                    dataAvailabilitySyncParams {
                      dataProvider = DATA_PROVIDER
                      triggeringRawImpressionUpload = RAW_UPLOAD
                      modelLine = MODEL_LINE
                      rawImpressionUploadModelLine = RAW_MODEL_LINE
                      eventDate = date {
                        year = 2025
                        month = 1
                        day = 5
                      }
                    }
                  )
                dataPathParams = dataPathParams {
                  dataPath = "gs://output-bucket/done"
                  generation = DONE_BLOB_GENERATION
                  createTime = timestamp { seconds = 1_800_000_000L }
                }
              }
            )
        }
      )

    val blobUris = listRawImpressionBlobUris(stub, input, throttler)

    assertThat(blobUris)
      .containsExactly(RAW_INPUT_BLOB_URI, "gs://raw-bucket/upload/input-2.parquet")
      .inOrder()
    assertThat(throttledCalls).isEqualTo(2)
    val requests = argumentCaptor<ListRawImpressionUploadFilesRequest>()
    verifyBlocking(stub, times(2)) {
      listRawImpressionUploadFiles(requests.capture(), any<Metadata>())
    }
    assertThat(requests.allValues.map { it.pageToken }).containsExactly("", "next").inOrder()
  }

  private fun readyAvailabilityParent(name: String = RAW_MODEL_LINE): RawImpressionUploadModelLine =
    rawImpressionUploadModelLine {
      this.name = name
      cmmsModelLine = MODEL_LINE
      state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
      pendingAvailabilityDates += date {
        year = 2025
        month = 1
        day = 5
      }
      pendingAvailabilityDates += date {
        year = 2025
        month = 1
        day = 6
      }
    }

  private fun startAvailabilityWorkItemFunction(): Int = runBlocking {
    val configBucketDir = File(tempFolder.root, "configbucket").apply { mkdirs() }
    File(configBucketDir, "config.textproto")
      .writeText(
        TextFormat.printer()
          .printToString(
            dataAvailabilitySyncConfigs { configs += fileSystemDataAvailabilitySyncConfig() }
          )
      )
    val outputKey =
      "edp/edp_name/" +
        LabeledImpressionsBlobKeys.forInput(
          RAW_INPUT_BLOB_URI,
          MODEL_LINE,
          LocalDate.of(2025, 1, 5),
        )
    val storage = FileSystemStorageClient(tempFolder.root)
    storage.writeBlob(outputKey, emptyFlow())
    storage.writeBlob(
      "$outputKey.metadata.binpb",
      flowOf(
        blobDetails {
            blobUri = "file:////$outputKey"
            eventGroupReferenceId = "reference-id"
            modelLine = MODEL_LINE
            interval = interval {
              startTime = timestamp { seconds = 1736035200 }
              endTime = timestamp { seconds = 1736121600 }
            }
          }
          .toByteString()
      ),
    )
    storage.writeBlob(
      "edp/edp_name/" +
        LabeledImpressionsBlobKeys.forDone(RAW_UPLOAD, MODEL_LINE, LocalDate.of(2025, 1, 5)),
      emptyFlow(),
    )
    functionProcess.start(
      mapOf(
        "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
        "KINGDOM_CERT_HOST" to "localhost",
        "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
        "IMPRESSION_METADATA_CERT_HOST" to "localhost",
        "SECURE_COMPUTATION_CONTROL_PLANE_TARGET" to "localhost:${grpcServer.port}",
        "SECURE_COMPUTATION_CERT_HOST" to "localhost",
        "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
        "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
        "CONFIG_BLOB_KEY" to "config.textproto",
        "OTEL_METRICS_EXPORTER" to "none",
        "OTEL_TRACES_EXPORTER" to "none",
        "OTEL_LOGS_EXPORTER" to "none",
      )
    )
  }

  private fun sendAvailabilityWorkItem(
    port: Int,
    eventDate: LocalDate = LocalDate.of(2025, 1, 5),
    workItemGeneration: Long = 1L,
  ): java.net.http.HttpResponse<String> {
    val request =
      DataAvailabilitySyncWorkItems.createRequest(
        DATA_PROVIDER,
        RAW_UPLOAD,
        RAW_MODEL_LINE,
        MODEL_LINE,
        eventDate,
        LabeledImpressionsBlobKeys.forDoneUri(
          "file:////edp/edp_name",
          RAW_UPLOAD,
          MODEL_LINE,
          eventDate,
        ),
        123L,
        Instant.EPOCH,
        emptyMap(),
      )
    val item =
      request.workItem.copy {
        name = WORK_ITEM_NAME
        generation = workItemGeneration
      }
    return HttpClient.newHttpClient()
      .send(
        HttpRequest.newBuilder()
          .uri(URI.create("http://localhost:$port"))
          .header("Content-Type", "application/octet-stream")
          .POST(HttpRequest.BodyPublishers.ofByteArray(publishedWorkItemBytes(item)))
          .build(),
        HttpResponse.BodyHandlers.ofString(),
      )
  }

  @Test
  fun `WorkItem waits for the parent transition before publishing availability`() {
    val port = startAvailabilityWorkItemFunction()
    rawImpressionUploadModelLineServiceMock.stub {
      onBlocking { getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>()) }
        .thenReturn(
          readyAvailabilityParent().copy { state = RawImpressionUploadModelLine.State.LABELING }
        )
    }
    assertThat(sendAvailabilityWorkItem(port).statusCode()).isAtLeast(500)
    verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemsServiceMock, times(0)) { failWorkItem(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(workItemAttemptsServiceMock, times(0)) { completeWorkItemAttempt(any()) }

    rawImpressionUploadModelLineServiceMock.stub {
      onBlocking { getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>()) }
        .thenReturn(readyAvailabilityParent())
    }
    assertThat(sendAvailabilityWorkItem(port).statusCode()).isEqualTo(200)
    verifyBlocking(impressionMetadataServiceMock) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(workItemAttemptsServiceMock) { completeWorkItemAttempt(any()) }
  }

  @Test
  fun `WorkItem fails terminally when its source model line is missing`() {
    val port = startAvailabilityWorkItemFunction()
    rawImpressionUploadModelLineServiceMock.stub {
      onBlocking { getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>()) }
        .thenThrow(Status.NOT_FOUND.asRuntimeException())
    }

    assertThat(sendAvailabilityWorkItem(port, workItemGeneration = 7L).statusCode()).isEqualTo(200)
    val failure = argumentCaptor<FailWorkItemRequest>()
    verifyBlocking(workItemsServiceMock) { failWorkItem(failure.capture()) }
    assertThat(failure.firstValue.name).isEqualTo(WORK_ITEM_NAME)
    assertThat(failure.firstValue.expectedWorkItemGeneration).isEqualTo(7L)
    verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemAttemptsServiceMock, times(0)) { completeWorkItemAttempt(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(rawImpressionUploadModelLineServiceMock, times(0)) {
      markRawImpressionUploadModelLineAvailabilitySynchronized(any())
    }
  }

  @Test
  fun `WorkItem retries source model line lookup failures and completes after recovery`() {
    val port = startAvailabilityWorkItemFunction()
    for (status in listOf(Status.INTERNAL, Status.UNAVAILABLE)) {
      rawImpressionUploadModelLineServiceMock.stub {
        onBlocking {
            getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>())
          }
          .thenThrow(status.asRuntimeException())
      }
      assertThat(sendAvailabilityWorkItem(port).statusCode()).isAtLeast(500)
    }
    verifyBlocking(workItemAttemptsServiceMock, times(2)) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemsServiceMock, times(0)) { failWorkItem(any()) }
    verifyBlocking(workItemAttemptsServiceMock, times(0)) { completeWorkItemAttempt(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(rawImpressionUploadModelLineServiceMock, times(0)) {
      markRawImpressionUploadModelLineAvailabilitySynchronized(any())
    }

    rawImpressionUploadModelLineServiceMock.stub {
      onBlocking { getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>()) }
        .thenReturn(readyAvailabilityParent())
    }
    assertThat(sendAvailabilityWorkItem(port).statusCode()).isEqualTo(200)
    verifyBlocking(workItemAttemptsServiceMock) { completeWorkItemAttempt(any()) }
    verifyBlocking(impressionMetadataServiceMock) { batchCreateImpressionMetadata(any()) }
  }

  @Test
  fun `WorkItem accepts a previously synchronized date after parent completion`() {
    val port = startAvailabilityWorkItemFunction()
    rawImpressionUploadModelLineServiceMock.stub {
      onBlocking { getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>()) }
        .thenReturn(
          readyAvailabilityParent().copy {
            state = RawImpressionUploadModelLine.State.COMPLETED
            pendingAvailabilityDates.clear()
          }
        )
    }
    assertThat(sendAvailabilityWorkItem(port).statusCode()).isEqualTo(200)
    verifyBlocking(workItemAttemptsServiceMock) { completeWorkItemAttempt(any()) }
  }

  @Test
  fun `WorkItem rejects a parent with a different model line or source upload`() {
    val port = startAvailabilityWorkItemFunction()
    val parents =
      listOf(
        readyAvailabilityParent().copy { cmmsModelLine = "$MODEL_LINE-other" },
        readyAvailabilityParent().copy {
          name = "$DATA_PROVIDER/rawImpressionUploads/other/rawImpressionUploadModelLines/other"
        },
      )
    for (parent in parents) {
      rawImpressionUploadModelLineServiceMock.stub {
        onBlocking {
            getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>())
          }
          .thenReturn(parent)
      }
      assertThat(sendAvailabilityWorkItem(port).statusCode()).isEqualTo(200)
    }
    verifyBlocking(workItemsServiceMock, times(2)) { failWorkItem(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `WorkItem does not publish a date absent from its registered upload files`() {
    val port = startAvailabilityWorkItemFunction()
    assertThat(sendAvailabilityWorkItem(port, LocalDate.of(2025, 1, 7)).statusCode()).isAtLeast(500)
    verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `obsolete managed delivery completes without metadata publication or date acknowledgement`() {
    val port = startAvailabilityWorkItemFunction()
    rawImpressionUploadModelLineServiceMock.stub {
      onBlocking { getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>()) }
        .thenReturn(
          readyAvailabilityParent().copy {
            state = RawImpressionUploadModelLine.State.FAILED
            failureReason = RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT
          }
        )
    }

    assertThat(sendAvailabilityWorkItem(port).statusCode()).isEqualTo(200)
    verifyBlocking(workItemAttemptsServiceMock) { completeWorkItemAttempt(any()) }
    verifyBlocking(workItemAttemptsServiceMock, times(0)) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemsServiceMock, times(0)) { failWorkItem(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(rawImpressionUploadModelLineServiceMock, times(0)) {
      markRawImpressionUploadModelLineAvailabilitySynchronized(any())
    }
  }

  @Test
  fun `ordinary failed labeling owner preserves the original availability attempt for recovery`() {
    val port = startAvailabilityWorkItemFunction()
    rawImpressionUploadModelLineServiceMock.stub {
      onBlocking { getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>()) }
        .thenReturn(
          readyAvailabilityParent().copy {
            state = RawImpressionUploadModelLine.State.FAILED
            failureReason = RawImpressionUploadModelLine.FailureReason.PROCESSING_FAILURE
            pendingAvailabilityDates.clear()
          }
        )
    }
    assertThat(sendAvailabilityWorkItem(port).statusCode()).isAtLeast(500)
    verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemAttemptsServiceMock, times(0)) { completeWorkItemAttempt(any()) }
    verifyBlocking(workItemsServiceMock, times(0)) { failWorkItem(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(rawImpressionUploadModelLineServiceMock, times(0)) {
      markRawImpressionUploadModelLineAvailabilitySynchronized(any())
    }
  }

  @Test
  fun `recovering a processing failed owner completes the same original availability execution`() {
    val port = startAvailabilityWorkItemFunction()
    rawImpressionUploadModelLineServiceMock.stub {
      onBlocking { getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>()) }
        .thenReturn(
          readyAvailabilityParent().copy {
            state = RawImpressionUploadModelLine.State.FAILED
            failureReason = RawImpressionUploadModelLine.FailureReason.PROCESSING_FAILURE
            pendingAvailabilityDates.clear()
          }
        )
    }
    assertThat(sendAvailabilityWorkItem(port).statusCode()).isAtLeast(500)
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(workItemAttemptsServiceMock, times(0)) { completeWorkItemAttempt(any()) }
    rawImpressionUploadModelLineServiceMock.stub {
      onBlocking { getRawImpressionUploadModelLine(any<GetRawImpressionUploadModelLineRequest>()) }
        .thenReturn(readyAvailabilityParent())
    }
    assertThat(sendAvailabilityWorkItem(port).statusCode()).isEqualTo(200)
    val attempts = argumentCaptor<CreateWorkItemAttemptRequest>()
    verifyBlocking(workItemAttemptsServiceMock, times(2)) {
      createWorkItemAttempt(attempts.capture())
    }
    assertThat(attempts.allValues.map { it.parent }).containsExactly(WORK_ITEM_NAME, WORK_ITEM_NAME)
    assertThat(attempts.allValues.map { it.expectedWorkItemGeneration }).containsExactly(1L, 1L)
    verifyBlocking(workItemsServiceMock, times(0)) { failWorkItem(any()) }
    verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemAttemptsServiceMock) { completeWorkItemAttempt(any()) }
    val metadata = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock) {
      batchCreateImpressionMetadata(metadata.capture())
    }
    assertThat(
        metadata.firstValue.requestsList.single().impressionMetadata.outputDoneBlobGeneration
      )
      .isEqualTo(123L)
    verifyBlocking(rawImpressionUploadModelLineServiceMock) {
      markRawImpressionUploadModelLineAvailabilitySynchronized(any())
    }
  }

  @Test
  fun `managed completion marker deleted before persistence leaves the attempt retryable`() {
    val port = startAvailabilityWorkItemFunction()
    val done =
      File(
        tempFolder.root,
        "edp/edp_name/" +
          LabeledImpressionsBlobKeys.forDone(RAW_UPLOAD, MODEL_LINE, LocalDate.of(2025, 1, 5)),
      )
    assertThat(done.delete()).isTrue()
    assertThat(sendAvailabilityWorkItem(port).statusCode()).isAtLeast(500)
    verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemsServiceMock, times(0)) { failWorkItem(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `service does not publish external metadata with a missing referenced impressions object`() {
    assertThat(syncWithMetadataFailure(Status.INTERNAL, missingImpressions = true)).isAtLeast(500)
  }

  @Test
  fun `managed ownership lookup outage remains retryable before metadata writes`() {
    val port = startAvailabilityWorkItemFunction()
    rawImpressionUploadModelLineServiceMock.stub {
      onBlocking {
          listRawImpressionUploadModelLines(any<ListRawImpressionUploadModelLinesRequest>())
        }
        .thenThrow(Status.UNAVAILABLE.asRuntimeException())
    }

    assertThat(sendAvailabilityWorkItem(port).statusCode()).isAtLeast(500)
    verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemsServiceMock, times(0)) { failWorkItem(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(rawImpressionUploadModelLineServiceMock, times(0)) {
      markRawImpressionUploadModelLineAvailabilitySynchronized(any())
    }
  }

  @Test
  fun `WorkItem remains retryable while the healing fence prevents a lease`() {
    val port = startAvailabilityWorkItemFunction()
    dataAvailabilitySyncLeaseServiceMock.stub {
      onBlocking {
          acquireDataAvailabilitySyncLease(any<AcquireDataAvailabilitySyncLeaseRequest>())
        }
        .thenThrow(Status.ABORTED.asRuntimeException())
    }
    assertThat(sendAvailabilityWorkItem(port).statusCode()).isAtLeast(500)
    verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemsServiceMock, times(0)) { failWorkItem(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `WorkItem selects internal path and synchronizes only its raw upload outputs`() {
    runInternalPathWorkItem()
  }

  @Test
  fun `queued legacy WorkItem preserves a later generation`() {
    runInternalPathWorkItem(workItemGeneration = 7L, legacyMessage = true)
  }

  @Test
  fun `queued legacy WorkItem uses generation one`() {
    runInternalPathWorkItem(workItemGeneration = 0L, legacyMessage = true)
  }

  @Test
  fun `public WorkItem preserves a later generation`() {
    runInternalPathWorkItem(workItemGeneration = 7L)
  }

  @Test
  fun `WorkItem blocks a missing date across both impression paths`() {
    runInternalPathWorkItem(blockedByGaps = true)
  }

  @Test
  fun `WorkItem rejects a missing internal path before creating an attempt`() {
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    File(configBucketDir, "config.textproto")
      .writeText(
        TextFormat.printer()
          .printToString(
            dataAvailabilitySyncConfigs {
              configs +=
                fileSystemDataAvailabilitySyncConfig().copy { vidLabeledImpressionPath = "" }
            }
          )
      )
    val port = startFunction(configBucketDir)
    val workItem = availabilityWorkItem(RAW_UPLOAD, RAW_MODEL_LINE, LocalDate.of(2025, 1, 5), 123L)
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .header("Content-Type", "application/octet-stream")
        .POST(HttpRequest.BodyPublishers.ofByteArray(publishedWorkItemBytes(workItem)))
        .build()

    val response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString())

    assertThat(response.statusCode()).isEqualTo(500)
    verifyBlocking(workItemAttemptsServiceMock, times(0)) { createWorkItemAttempt(any()) }
    verifyBlocking(rawImpressionUploadFileServiceMock, times(0)) {
      listRawImpressionUploadFiles(any())
    }
  }

  private fun startFunction(configBucketDir: File): Int = runBlocking {
    functionProcess.start(
      mapOf(
        "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
        "KINGDOM_CERT_HOST" to "localhost",
        "CHANNEL_SHUTDOWN_DURATION_SECONDS" to "3",
        "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
        "IMPRESSION_METADATA_CERT_HOST" to "localhost",
        "SECURE_COMPUTATION_CONTROL_PLANE_TARGET" to "localhost:${grpcServer.port}",
        "SECURE_COMPUTATION_CERT_HOST" to "localhost",
        "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
        "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
        "CONFIG_BLOB_KEY" to "config.textproto",
        "OTEL_METRICS_EXPORTER" to "none",
        "OTEL_TRACES_EXPORTER" to "none",
        "OTEL_LOGS_EXPORTER" to "none",
        "OTEL_PROPAGATORS" to "tracecontext,baggage",
      )
    )
  }

  @Test
  fun `queued internal WorkItem on the old root tolerates an external override`() {
    runInternalPathWorkItem(legacyRoot = true, externalOverride = true)
  }

  @Test
  fun `internal WorkItem rejects another model line source root`() {
    runInternalPathWorkItem(
      outputRootOverride = "edp/historical-input",
      configuredModelRoot = "vid-labeled-impressions/edp/edp_name",
      expectSourceRejected = true,
    )
  }

  @Test
  fun `internal WorkItem accepts its configured model line source root`() {
    runInternalPathWorkItem(configuredModelRoot = "vid-labeled-impressions/edp/edp_name")
  }

  private fun runInternalPathWorkItem(
    blockedByGaps: Boolean = false,
    legacyRoot: Boolean = false,
    externalOverride: Boolean = false,
    workItemGeneration: Long = 1L,
    legacyMessage: Boolean = false,
    outputRootOverride: String? = null,
    configuredModelRoot: String? = null,
    expectSourceRejected: Boolean = false,
  ) {
    val outputRoot =
      outputRootOverride
        ?: if (legacyRoot) "edp/edp_name" else "vid-labeled-impressions/edp/edp_name"
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    File(configBucketDir, "config.textproto")
      .writeText(
        TextFormat.printer()
          .printToString(
            dataAvailabilitySyncConfigs {
              configs +=
                fileSystemDataAvailabilitySyncConfig().copy {
                  vidLabeledImpressionPath = "vid-labeled-impressions/edp/edp_name"
                  errorIfGapsExist = blockedByGaps
                  if (externalOverride) externalImpressionPath = "external/edp_name"
                  if (configuredModelRoot != null) {
                    modelLineDataSources[MODEL_LINE] =
                      DataAvailabilitySyncConfig.ModelLineDataSource.newBuilder()
                        .setStorage(dataAvailabilityStorage)
                        .setEdpImpressionPath(configuredModelRoot)
                        .build()
                  }
                  if (outputRootOverride != null) {
                    modelLineDataSources[
                      "modelProviders/mp1/modelSuites/ms1/modelLines/historical"] =
                      DataAvailabilitySyncConfig.ModelLineDataSource.newBuilder()
                        .setStorage(dataAvailabilityStorage)
                        .setEdpImpressionPath(outputRootOverride)
                        .build()
                  }
                }
            }
          )
      )
    val outputDirectory = "$outputRoot/model-line/some-model-line/2025-01-05"
    File(tempFolder.root, outputDirectory).mkdirs()
    val workItemEventDate = LocalDate.of(2025, 1, 5)
    val expectedOutputKey =
      "$outputRoot/" +
        LabeledImpressionsBlobKeys.forInput(RAW_INPUT_BLOB_URI, MODEL_LINE, workItemEventDate)
    val otherDateOutputKey =
      "$outputRoot/" +
        LabeledImpressionsBlobKeys.forInput(
          OTHER_DATE_RAW_INPUT_BLOB_URI,
          MODEL_LINE,
          workItemEventDate,
        )
    val unrelatedOutputKey = "$outputDirectory/unrelated"
    runBlocking {
      val storageClient = FileSystemStorageClient(tempFolder.root)
      storageClient.writeBlob(expectedOutputKey, emptyFlow())
      storageClient.writeBlob(
        "$expectedOutputKey.metadata.binpb",
        flowOf(
          blobDetails {
              blobUri = "file:////$expectedOutputKey"
              eventGroupReferenceId = "reference-id"
              modelLine = MODEL_LINE
              interval = interval {
                startTime = timestamp { seconds = 1736035200 }
                endTime = timestamp { seconds = 1736121600 }
              }
            }
            .toByteString()
        ),
      )
      // This row belongs to a different event date. If the WorkItem fails to filter the listed
      // RawImpressionUploadFiles by date, this output-without-sidecar makes synchronization fail.
      storageClient.writeBlob(otherDateOutputKey, emptyFlow())
      // This valid pair is in the cumulative folder but does not belong to the upload. Exact
      // discovery must ignore it.
      storageClient.writeBlob(unrelatedOutputKey, emptyFlow())
      storageClient.writeBlob(
        "$unrelatedOutputKey.metadata.binpb",
        flowOf(
          blobDetails {
              blobUri = "file:////$unrelatedOutputKey"
              eventGroupReferenceId = "other-reference-id"
              modelLine = MODEL_LINE
              interval = interval {
                startTime = timestamp { seconds = 1736035200 }
                endTime = timestamp { seconds = 1736121600 }
              }
            }
            .toByteString()
        ),
      )
    }
    if (blockedByGaps) {
      val externalDone =
        File(tempFolder.root, "edp/edp_name/model-line/some-model-line/2025-01-03/done")
      externalDone.parentFile.mkdirs()
      externalDone.writeBytes(byteArrayOf())
      File(tempFolder.root, "$outputDirectory/done").writeBytes(byteArrayOf())
    }
    val internalDoneKey =
      "$outputRoot/" + LabeledImpressionsBlobKeys.forDone(RAW_UPLOAD, MODEL_LINE, workItemEventDate)
    File(tempFolder.root, internalDoneKey).writeBytes(byteArrayOf())
    val port = startFunction(configBucketDir)
    val workItem = workItem {
      name = WORK_ITEM_NAME
      queue = "data-availability-sync-queue"
      generation = workItemGeneration
      workItemParams =
        Any.pack(
          workItemParams {
            appParams =
              Any.pack(
                dataAvailabilitySyncParams {
                  dataProvider = DATA_PROVIDER
                  triggeringRawImpressionUpload = RAW_UPLOAD
                  modelLine = MODEL_LINE
                  rawImpressionUploadModelLine = RAW_MODEL_LINE
                  eventDate = date {
                    year = 2025
                    month = 1
                    day = 5
                  }
                }
              )
            dataPathParams = dataPathParams {
              dataPath =
                LabeledImpressionsBlobKeys.forDoneUri(
                  "file:////$outputRoot",
                  RAW_UPLOAD,
                  MODEL_LINE,
                  LocalDate.of(2025, 1, 5),
                )
              generation = 123L
              createTime = timestamp { seconds = 1_800_000_000L }
            }
            traceContext["traceparent"] = "00-1af7651916cd43dd8448eb211c80319c-0123456789abcdef-01"
          }
        )
    }
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .header("Content-Type", "application/octet-stream")
        .POST(
          HttpRequest.BodyPublishers.ofByteArray(publishedWorkItemBytes(workItem, legacyMessage))
        )
        .build()

    val response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString())

    assertThat(response.statusCode()).isEqualTo(200)
    val propagatedTraceIds =
      synchronized(capturedTraceparentHeaders) {
        val w3cIds = capturedTraceparentHeaders.mapNotNull { parseTraceparentTraceId(it) }
        val grpcTraceIds = capturedGrpcTraceBinHeaders.mapNotNull { parseGrpcTraceBinTraceId(it) }
        (w3cIds + grpcTraceIds).toSet()
      }
    assertThat(propagatedTraceIds).contains("1af7651916cd43dd8448eb211c80319c")
    val createAttempt = argumentCaptor<CreateWorkItemAttemptRequest>()
    verifyBlocking(workItemAttemptsServiceMock) { createWorkItemAttempt(createAttempt.capture()) }
    assertThat(createAttempt.firstValue.parent).isEqualTo(WORK_ITEM_NAME)
    assertThat(createAttempt.firstValue.expectedWorkItemGeneration)
      .isEqualTo(workItemGeneration.takeUnless { it == 0L } ?: 1L)
    assertThat(createAttempt.firstValue.supportsAttemptLease).isTrue()
    if (expectSourceRejected) {
      verifyBlocking(workItemsServiceMock) { failWorkItem(any()) }
      verifyBlocking(workItemAttemptsServiceMock, times(0)) { completeWorkItemAttempt(any()) }
      verifyBlocking(rawImpressionUploadFileServiceMock, times(0)) {
        listRawImpressionUploadFiles(any())
      }
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(rawImpressionUploadModelLineServiceMock, times(0)) {
        markRawImpressionUploadModelLineAvailabilitySynchronized(any())
      }
      return
    }
    if (blockedByGaps) {
      verifyBlocking(impressionMetadataServiceMock) { batchCreateImpressionMetadata(any()) }
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
      verifyBlocking(workItemAttemptsServiceMock, times(0)) { completeWorkItemAttempt(any()) }
      val failedAttempt = argumentCaptor<FailWorkItemAttemptRequest>()
      verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(failedAttempt.capture()) }
      assertThat(failedAttempt.firstValue.errorMessage).contains("GAP_POLICY")
      verifyBlocking(workItemsServiceMock) { failWorkItem(any()) }
      verifyBlocking(rawImpressionUploadModelLineServiceMock, times(0)) {
        markRawImpressionUploadModelLineAvailabilitySynchronized(any())
      }
      return
    }
    verifyBlocking(workItemAttemptsServiceMock) { completeWorkItemAttempt(any()) }
    verifyBlocking(workItemAttemptsServiceMock, times(0)) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemsServiceMock, times(0)) { failWorkItem(any()) }
    val listFiles = argumentCaptor<ListRawImpressionUploadFilesRequest>()
    verifyBlocking(rawImpressionUploadFileServiceMock, atLeastOnce()) {
      listRawImpressionUploadFiles(listFiles.capture())
    }
    val sourceRequests = listFiles.allValues.filter { it.parent == RAW_UPLOAD }
    assertThat(sourceRequests.map { it.pageToken })
      .containsExactly("", "offset-1", "", "offset-1")
      .inOrder()
    val overlapRequests = listFiles.allValues.filter { it.parent.endsWith("/-") }
    assertThat(overlapRequests).isNotEmpty()
    assertThat(overlapRequests.all { it.filter.blobUriInList == listOf(RAW_INPUT_BLOB_URI) })
      .isTrue()
    val metadataRequest = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock) {
      batchCreateImpressionMetadata(metadataRequest.capture())
    }
    val metadata = metadataRequest.firstValue.requestsList.single().impressionMetadata
    assertThat(metadata.blobUri).isEqualTo("file:////$expectedOutputKey.metadata.binpb")
    assertThat(metadata.outputDoneBlobGeneration).isEqualTo(123L)
    assertThat(metadata.rawImpressionUpload).isEqualTo(RAW_UPLOAD)
    val markSynchronized =
      argumentCaptor<MarkRawImpressionUploadModelLineAvailabilitySynchronizedRequest>()
    verifyBlocking(rawImpressionUploadModelLineServiceMock) {
      markRawImpressionUploadModelLineAvailabilitySynchronized(markSynchronized.capture())
    }
    assertThat(markSynchronized.firstValue.name).isEqualTo(RAW_MODEL_LINE)
    assertThat(markSynchronized.firstValue.eventDate.day).isEqualTo(5)
  }

  @Test
  fun `WorkItems preserve delayed same-date main and advertiser handoffs`() {
    val mainRawUpload = "$DATA_PROVIDER/rawImpressionUploads/main"
    val mainRawModelLine = "$mainRawUpload/rawImpressionUploadModelLines/upload-model-line"
    val mainRawInputBlobUri = "gs://raw-bucket/main/input.parquet"
    listedModelLineNames += mainRawModelLine
    registeredFiles[mainRawUpload] =
      listOf(
        rawImpressionUploadFile {
          name = "$mainRawUpload/files/file-1"
          blobUri = mainRawInputBlobUri
          sizeBytes = 1L
          eventDate = date {
            year = 2025
            month = 1
            day = 5
          }
          blobGeneration = 1L
        }
      )
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    File(configBucketDir, "config.textproto")
      .writeText(
        TextFormat.printer()
          .printToString(
            dataAvailabilitySyncConfigs {
              configs +=
                fileSystemDataAvailabilitySyncConfig().copy {
                  vidLabeledImpressionPath = "vid-labeled-impressions/edp/edp_name"
                }
            }
          )
      )
    val eventDate = LocalDate.of(2025, 1, 5)
    val outputDirectory = "edp/edp_name/model-line/some-model-line/$eventDate"
    File(tempFolder.root, outputDirectory).mkdirs()
    val storageClient = FileSystemStorageClient(tempFolder.root)
    val expectedOutputs =
      listOf(mainRawInputBlobUri, RAW_INPUT_BLOB_URI).map { rawInputBlobUri ->
        "edp/edp_name/" +
          LabeledImpressionsBlobKeys.forInput(rawInputBlobUri, MODEL_LINE, eventDate)
      }
    runBlocking {
      for ((index, outputKey) in expectedOutputs.withIndex()) {
        storageClient.writeBlob(outputKey, emptyFlow())
        storageClient.writeBlob(
          "$outputKey.metadata.binpb",
          flowOf(
            blobDetails {
                blobUri = "file:////$outputKey"
                eventGroupReferenceId = "reference-id-$index"
                modelLine = MODEL_LINE
                interval = interval {
                  startTime = timestamp { seconds = 1736035200 }
                  endTime = timestamp { seconds = 1736121600 }
                }
              }
              .toByteString()
          ),
        )
      }
    }
    runBlocking {
      for (upload in listOf(mainRawUpload, RAW_UPLOAD)) {
        storageClient.writeBlob(
          "edp/edp_name/" + LabeledImpressionsBlobKeys.forDone(upload, MODEL_LINE, eventDate),
          emptyFlow(),
        )
      }
    }
    val port = runBlocking {
      functionProcess.start(
        mapOf(
          "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
          "KINGDOM_CERT_HOST" to "localhost",
          "CHANNEL_SHUTDOWN_DURATION_SECONDS" to "3",
          "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
          "IMPRESSION_METADATA_CERT_HOST" to "localhost",
          "SECURE_COMPUTATION_CONTROL_PLANE_TARGET" to "localhost:${grpcServer.port}",
          "SECURE_COMPUTATION_CERT_HOST" to "localhost",
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
          "OTEL_PROPAGATORS" to "tracecontext,baggage",
        )
      )
    }
    val mainWorkItem = availabilityWorkItem(mainRawUpload, mainRawModelLine, eventDate, 321L)
    val advertiserWorkItem = availabilityWorkItem(RAW_UPLOAD, RAW_MODEL_LINE, eventDate, 322L)
    assertThat(advertiserWorkItem.name).isNotEqualTo(mainWorkItem.name)
    assertThat(DataAvailabilitySyncWorkItem.parse(advertiserWorkItem).doneBlobUri)
      .isNotEqualTo(DataAvailabilitySyncWorkItem.parse(mainWorkItem).doneBlobUri)
    val client = HttpClient.newHttpClient()

    // Both handoffs exist before either is delivered, modeling the healing fence delaying the
    // serialized queue until every replacement has produced labeled output.
    // Main registers metadata first and waits for its peer; the next execution retains its
    // immutable source after advertiser metadata is ready.
    for (workItem in
      listOf(mainWorkItem, advertiserWorkItem, mainWorkItem.copy { generation = 2L })) {
      val request =
        HttpRequest.newBuilder()
          .uri(URI.create("http://localhost:$port"))
          .header("Content-Type", "application/octet-stream")
          .POST(HttpRequest.BodyPublishers.ofByteArray(publishedWorkItemBytes(workItem)))
          .build()
      val response = client.send(request, HttpResponse.BodyHandlers.ofString())
      assertThat(response.statusCode()).isEqualTo(200)
    }

    val metadataRequests = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(2)) {
      batchCreateImpressionMetadata(metadataRequests.capture())
    }
    val persistedMetadata =
      metadataRequests.allValues.map { it.requestsList.single().impressionMetadata }
    assertThat(persistedMetadata.map { it.rawImpressionUpload })
      .containsExactly(mainRawUpload, RAW_UPLOAD)
      .inOrder()
    assertThat(persistedMetadata.map { it.outputDoneBlobGeneration })
      .containsExactly(321L, 322L)
      .inOrder()
    assertThat(persistedMetadata.map { it.blobUri })
      .containsExactlyElementsIn(expectedOutputs.map { "file:////$it.metadata.binpb" })
      .inOrder()
    val synchronizedRequests =
      argumentCaptor<MarkRawImpressionUploadModelLineAvailabilitySynchronizedRequest>()
    verifyBlocking(rawImpressionUploadModelLineServiceMock, times(2)) {
      markRawImpressionUploadModelLineAvailabilitySynchronized(synchronizedRequests.capture())
    }
    assertThat(synchronizedRequests.allValues.map { it.name })
      .containsExactly(RAW_MODEL_LINE, mainRawModelLine)
      .inOrder()
    verifyBlocking(workItemAttemptsServiceMock) { failWorkItemAttempt(any()) }
    verifyBlocking(workItemsServiceMock) { failWorkItem(any()) }
    verifyBlocking(workItemAttemptsServiceMock, times(2)) { completeWorkItemAttempt(any()) }
  }

  @Test
  fun `sync registersUnregisteredImpressionMetadata with legacy config sent over the wire as params`() {

    val localImpressionBlobKey = "edp/edp_name/timestamp/impressions"
    val localImpressionBlobUri = "file:////edp/edp_name/timestamp/impressions"
    val localMetadataBlobKey = "edp/edp_name/timestamp/metadata.binpb"
    val localDoneBlobUri = "file:////edp/edp_name/timestamp/done"

    val blobDetails = blobDetails {
      blobUri = localImpressionBlobUri
      eventGroupReferenceId = "reference-id"
      modelLine = "modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line"
      interval = interval {
        startTime = timestamp { seconds = 1735689600 }
        endTime = timestamp { seconds = 1736467200 }
      }
    }

    val dataAvailabilitySyncConfig = fileSystemDataAvailabilitySyncConfig()

    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = dataAvailabilitySyncConfigs { configs += dataAvailabilitySyncConfig }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/edp/edp_name/timestamp").mkdirs()
    val port = runBlocking {
      functionProcess.start(
        mapOf(
          "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
          "KINGDOM_CERT_HOST" to "localhost",
          "CHANNEL_SHUTDOWN_DURATION_SECONDS" to "3",
          "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
          "OTEL_PROPAGATORS" to "tracecontext,baggage",
        )
      )
    }

    val url = "http://localhost:$port"
    logger.info("Testing Cloud Function at: $url")

    // Set up model-line date paths for gap monitor (single date = no gaps)
    val modelLineDatePath = "edp/edp_name/model-line/some-model-line/2025-01-05"
    File(tempFolder.root, "$modelLineDatePath/").mkdirs()
    runBlocking {
      val fsClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      fsClient.writeBlob("$modelLineDatePath/done", emptyFlow())
      fsClient.writeBlob("$modelLineDatePath/data_file", emptyFlow())
    }

    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    runBlocking {
      storageClient.writeBlob(localImpressionBlobKey, emptyFlow())
      storageClient.writeBlob(localMetadataBlobKey, flowOf(blobDetails.toByteString()))
    }
    // In practice, the DataWatcher makes this HTTP call
    runBlocking {
      FileSystemStorageClient(tempFolder.root)
        .writeBlob(SelectedStorageClient.parseBlobUri(localDoneBlobUri).key, emptyFlow())
    }
    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .header("X-DataWatcher-Path", localDoneBlobUri)
        .header("X-DataWatcher-Generation", DONE_BLOB_GENERATION.toString())
        .POST(HttpRequest.BodyPublishers.ofString(dataAvailabilitySyncConfig.toJson()))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())
    logger.info("Response status: ${getResponse.statusCode()}")
    logger.info("Response body: ${getResponse.body()}")

    val requestCaptor = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
    verifyBlocking(dataProvidersServiceMock, times(1)) {
      replaceDataAvailabilityIntervals(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.name).isEqualTo("dataProviders/edp123")
    assertThat(requestCaptor.firstValue.dataAvailabilityIntervalsList.map { it.key })
      .contains("modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line-mapped")
    val metadataRequest = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      batchCreateImpressionMetadata(metadataRequest.capture())
    }
    assertThat(
        metadataRequest.firstValue.requestsList.single().impressionMetadata.outputDoneBlobGeneration
      )
      .isEqualTo(DONE_BLOB_GENERATION)
    verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }
    verifyBlocking(dataAvailabilitySyncLeaseServiceMock, times(1)) {
      acquireDataAvailabilitySyncLease(any())
    }
    verifyBlocking(dataAvailabilitySyncLeaseServiceMock, times(1)) {
      releaseDataAvailabilitySyncLease(any())
    }
  }

  @Test
  fun `service returns service unavailable for DEADLINE_EXCEEDED metadata failure`() {
    assertThat(syncWithMetadataFailure(Status.DEADLINE_EXCEEDED)).isEqualTo(503)
  }

  @Test
  fun `service returns service unavailable for UNAVAILABLE metadata failure`() {
    assertThat(syncWithMetadataFailure(Status.UNAVAILABLE)).isEqualTo(503)
  }

  @Test
  fun `service returns service unavailable for ABORTED metadata failure`() {
    assertThat(syncWithMetadataFailure(Status.ABORTED)).isEqualTo(503)
  }

  @Test
  fun `service returns service unavailable for RESOURCE_EXHAUSTED metadata failure`() {
    assertThat(syncWithMetadataFailure(Status.RESOURCE_EXHAUSTED)).isEqualTo(503)
  }

  @Test
  fun `service returns internal server error for PERMISSION_DENIED metadata failure`() {
    assertThat(syncWithMetadataFailure(Status.PERMISSION_DENIED)).isEqualTo(500)
  }

  @Test
  fun `service returns internal server error for INTERNAL metadata failure`() {
    assertThat(syncWithMetadataFailure(Status.INTERNAL)).isEqualTo(500)
  }

  @Test
  fun `service returns internal server error for UNKNOWN metadata failure`() {
    assertThat(syncWithMetadataFailure(Status.UNKNOWN)).isEqualTo(500)
  }

  @Test
  fun `sync propagates traceparent header to outgoing grpc calls`() {
    val localImpressionBlobKey = "edp/edp_name/timestamp/impressions"
    val localImpressionBlobUri = "file:////edp/edp_name/timestamp/impressions"
    val localMetadataBlobKey = "edp/edp_name/timestamp/metadata.binpb"
    val localDoneBlobUri = "file:////edp/edp_name/timestamp/done"

    val blobDetails = blobDetails {
      blobUri = localImpressionBlobUri
      eventGroupReferenceId = "reference-id"
      modelLine = "modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line"
      interval = interval {
        startTime = timestamp { seconds = 1735689600 }
        endTime = timestamp { seconds = 1736467200 }
      }
    }

    val dataAvailabilitySyncConfig = fileSystemDataAvailabilitySyncConfig()

    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = dataAvailabilitySyncConfigs { configs += dataAvailabilitySyncConfig }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/edp/edp_name/timestamp").mkdirs()
    val port = runBlocking {
      functionProcess.start(
        mapOf(
          "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
          "KINGDOM_CERT_HOST" to "localhost",
          "CHANNEL_SHUTDOWN_DURATION_SECONDS" to "3",
          "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
          "OTEL_PROPAGATORS" to "tracecontext,baggage",
        )
      )
    }

    // Set up model-line date paths for gap monitor (single date = no gaps)
    val modelLineDatePath = "edp/edp_name/model-line/some-model-line/2025-01-05"
    File(tempFolder.root, "$modelLineDatePath/").mkdirs()
    runBlocking {
      val fsClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      fsClient.writeBlob("$modelLineDatePath/done", emptyFlow())
      fsClient.writeBlob("$modelLineDatePath/data_file", emptyFlow())
    }

    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    runBlocking {
      storageClient.writeBlob(localImpressionBlobKey, emptyFlow())
      storageClient.writeBlob(localMetadataBlobKey, flowOf(blobDetails.toByteString()))
    }

    val traceId = "1af7651916cd43dd8448eb211c80319c"
    val traceParentHeader = "00-$traceId-0123456789abcdef-01"

    runBlocking {
      FileSystemStorageClient(tempFolder.root)
        .writeBlob(SelectedStorageClient.parseBlobUri(localDoneBlobUri).key, emptyFlow())
    }
    val client = HttpClient.newHttpClient()
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .header("X-DataWatcher-Path", localDoneBlobUri)
        .header("X-DataWatcher-Generation", DONE_BLOB_GENERATION.toString())
        .header("traceparent", traceParentHeader)
        .POST(HttpRequest.BodyPublishers.ofString(dataAvailabilitySyncConfig.toJson()))
        .build()

    val response = client.send(request, HttpResponse.BodyHandlers.ofString())
    logger.info("Trace propagation response status: ${response.statusCode()}")
    logger.info("Trace propagation response body: ${response.body()}")

    val requestCaptor = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
    verifyBlocking(dataProvidersServiceMock, times(1)) {
      replaceDataAvailabilityIntervals(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.name).isEqualTo("dataProviders/edp123")
    assertThat(requestCaptor.firstValue.dataAvailabilityIntervalsList.map { it.key })
      .contains("modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line-mapped")
    verifyBlocking(impressionMetadataServiceMock, times(1)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }

    logger.info("Captured traceparent headers: $capturedTraceparentHeaders")
    logger.info(
      "Captured grpc-trace-bin headers: ${capturedGrpcTraceBinHeaders.map { it.toHexString() }}"
    )

    val recordedTraceIds =
      synchronized(capturedTraceparentHeaders) {
        val w3cIds = capturedTraceparentHeaders.mapNotNull { parseTraceparentTraceId(it) }
        val grpcTraceIds = capturedGrpcTraceBinHeaders.mapNotNull { parseGrpcTraceBinTraceId(it) }
        (w3cIds + grpcTraceIds).toSet()
      }
    assertThat(recordedTraceIds).isNotEmpty()
    assertThat(recordedTraceIds).contains(traceId)
  }

  @Test
  fun `sync registersUnregisteredImpressionMetadata with Any-wrapped v1alpha params`() {

    val localImpressionBlobKey = "edp/edp_name/timestamp/impressions"
    val localImpressionBlobUri = "file:////edp/edp_name/timestamp/impressions"
    val localMetadataBlobKey = "edp/edp_name/timestamp/metadata.binpb"
    val localDoneBlobUri = "file:////edp/edp_name/timestamp/done"

    val blobDetails = blobDetails {
      blobUri = localImpressionBlobUri
      eventGroupReferenceId = "reference-id"
      modelLine = "modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line"
      interval = interval {
        startTime = timestamp { seconds = 1735689600 }
        endTime = timestamp { seconds = 1736467200 }
      }
    }

    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = dataAvailabilitySyncConfigs {
      configs +=
        fileSystemDataAvailabilitySyncConfig().copy {
          vidLabeledImpressionPath = "vid-labeled-impressions/edp/edp_name"
        }
    }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    // Build the Any-wrapped params JSON
    val params = dataAvailabilitySyncParams { dataProvider = "dataProviders/edp123" }
    val any = Any.pack(params)
    val anyTypeRegistry =
      TypeRegistry.newBuilder().add(DataAvailabilitySyncParams.getDescriptor()).build()
    val anyJson = JsonFormat.printer().usingTypeRegistry(anyTypeRegistry).print(any)

    File("${tempFolder.root}/edp/edp_name/timestamp").mkdirs()
    val port = runBlocking {
      functionProcess.start(
        mapOf(
          "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
          "KINGDOM_CERT_HOST" to "localhost",
          "CHANNEL_SHUTDOWN_DURATION_SECONDS" to "3",
          "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
          "OTEL_PROPAGATORS" to "tracecontext,baggage",
        )
      )
    }

    val url = "http://localhost:$port"
    logger.info("Testing Cloud Function at: $url")

    // Set up model-line date paths for gap monitor (single date = no gaps)
    val modelLineDatePath = "edp/edp_name/model-line/some-model-line/2025-01-05"
    File(tempFolder.root, "$modelLineDatePath/").mkdirs()
    runBlocking {
      val fsClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      fsClient.writeBlob("$modelLineDatePath/done", emptyFlow())
      fsClient.writeBlob("$modelLineDatePath/data_file", emptyFlow())
    }

    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    runBlocking {
      storageClient.writeBlob(localImpressionBlobKey, emptyFlow())
      storageClient.writeBlob(localMetadataBlobKey, flowOf(blobDetails.toByteString()))
    }
    runBlocking {
      FileSystemStorageClient(tempFolder.root)
        .writeBlob(SelectedStorageClient.parseBlobUri(localDoneBlobUri).key, emptyFlow())
    }
    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .header("X-DataWatcher-Path", localDoneBlobUri)
        .header("X-DataWatcher-Generation", DONE_BLOB_GENERATION.toString())
        .POST(HttpRequest.BodyPublishers.ofString(anyJson))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())
    logger.info("Response status: ${getResponse.statusCode()}")
    logger.info("Response body: ${getResponse.body()}")

    val requestCaptor = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
    verifyBlocking(dataProvidersServiceMock, times(1)) {
      replaceDataAvailabilityIntervals(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.name).isEqualTo("dataProviders/edp123")
    assertThat(requestCaptor.firstValue.dataAvailabilityIntervalsList.map { it.key })
      .contains("modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line-mapped")
    verifyBlocking(impressionMetadataServiceMock, times(1)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }
  }

  @Test
  fun `legacy HTTP request cannot bypass enrolled provider marker checks with stale config`() {
    val staleConfig = fileSystemDataAvailabilitySyncConfig()
    val deployed =
      staleConfig
        .toBuilder()
        .setExternalLabeledValidation(
          DataAvailabilitySyncConfig.ExternalLabeledValidation.newBuilder()
            .setProofPrefixUri("gs://private/validation")
            .setModelBindingsBlobUri("gs://private/model-bindings.json")
        )
        .build()
    val configDir = tempFolder.newFolder("configbucket")
    File(configDir, "config.textproto")
      .writeText(
        TextFormat.printer().printToString(dataAvailabilitySyncConfigs { configs += deployed })
      )
    val port = runBlocking {
      functionProcess.start(
        mapOf(
          "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
          "KINGDOM_CERT_HOST" to "localhost",
          "CHANNEL_SHUTDOWN_DURATION_SECONDS" to "3",
          "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
          "OTEL_PROPAGATORS" to "tracecontext,baggage",
        )
      )
    }

    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .header(
          "X-DataWatcher-Path",
          "file:////edp/edp_name/model-line/line/2026-12-22/metadata.binpb",
        )
        .header("X-DataWatcher-Generation", DONE_BLOB_GENERATION.toString())
        .POST(HttpRequest.BodyPublishers.ofString(staleConfig.toJson()))
        .build()
    val response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString())
    assertThat(response.statusCode()).isEqualTo(400)
    assertThat(response.body()).isEqualTo("External availability requires a finalized done object")
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `sync returns error for Any-wrapped params with invalid data provider`() {
    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = dataAvailabilitySyncConfigs {
      configs += fileSystemDataAvailabilitySyncConfig()
    }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    // Build Any-wrapped params with a data provider that doesn't match any config
    val params = dataAvailabilitySyncParams { dataProvider = "dataProviders/nonexistent" }
    val any = Any.pack(params)
    val anyTypeRegistry =
      TypeRegistry.newBuilder().add(DataAvailabilitySyncParams.getDescriptor()).build()
    val anyJson = JsonFormat.printer().usingTypeRegistry(anyTypeRegistry).print(any)

    val port = runBlocking {
      functionProcess.start(
        mapOf(
          "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
          "KINGDOM_CERT_HOST" to "localhost",
          "CHANNEL_SHUTDOWN_DURATION_SECONDS" to "3",
          "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
          "OTEL_PROPAGATORS" to "tracecontext,baggage",
        )
      )
    }

    val client = HttpClient.newHttpClient()
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .POST(HttpRequest.BodyPublishers.ofString(anyJson))
        .build()
    val response = client.send(request, HttpResponse.BodyHandlers.ofString())

    assertThat(response.statusCode()).isEqualTo(500)
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `sync returns error for Any-wrapped params with unsupported type`() {
    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = dataAvailabilitySyncConfigs {
      configs += fileSystemDataAvailabilitySyncConfig()
    }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    // Build Any-wrapped params with a type that is not DataAvailabilitySyncParams
    val params = eventGroupSyncParams { dataProvider = "dataProviders/edp123" }
    val any = Any.pack(params)
    val anyTypeRegistry =
      TypeRegistry.newBuilder().add(EventGroupSyncParams.getDescriptor()).build()
    val invalidAnyJson = JsonFormat.printer().usingTypeRegistry(anyTypeRegistry).print(any)

    val port = runBlocking {
      functionProcess.start(
        mapOf(
          "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
          "KINGDOM_CERT_HOST" to "localhost",
          "CHANNEL_SHUTDOWN_DURATION_SECONDS" to "3",
          "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
          "OTEL_PROPAGATORS" to "tracecontext,baggage",
        )
      )
    }

    val client = HttpClient.newHttpClient()
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .POST(HttpRequest.BodyPublishers.ofString(invalidAnyJson))
        .build()
    val response = client.send(request, HttpResponse.BodyHandlers.ofString())

    assertThat(response.statusCode()).isEqualTo(500)
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `sync blocks a gap between external and internal output roots`() {
    val modelLineResourceName = "modelProviders/mp1/modelSuites/ms1/modelLines/modelLine1"
    val modelLineId = "modelLine1"
    val localImpressionBlobKey = "edp/edp_name/timestamp/impressions"
    val localImpressionBlobUri = "file:////edp/edp_name/timestamp/impressions"
    val localMetadataBlobKey = "edp/edp_name/timestamp/metadata.binpb"
    val localDoneBlobUri = "file:////edp/edp_name/timestamp/done"

    val blobDetails = blobDetails {
      blobUri = localImpressionBlobUri
      eventGroupReferenceId = "reference-id"
      modelLine = modelLineResourceName
      interval = interval {
        startTime = timestamp { seconds = 1735689600 }
        endTime = timestamp { seconds = 1736467200 }
      }
    }

    val dataAvailabilitySyncConfig = dataAvailabilitySyncConfig {
      dataProvider = "dataProviders/edp123"
      cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      impressionMetadataStorageConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      secureComputationControlPlaneConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      dataAvailabilityStorage = storageParams { fileSystem = fileSystemStorage {} }
      edpImpressionPath = "edp/edp_name"
      vidLabeledImpressionPath = "edp/edp_name/vid-labeler"
      modelLineMap[modelLineResourceName] = modelLineList {
        modelLines += "modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line-mapped"
      }
      errorIfGapsExist = true
    }

    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = dataAvailabilitySyncConfigs { configs += dataAvailabilitySyncConfig }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    // Set up model-line date paths with a gap (missing 2026-03-14)
    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    for (date in listOf("2026-03-13", "2026-03-15")) {
      val outputPath = if (date == "2026-03-13") "edp/edp_name" else "edp/edp_name/vid-labeler"
      val donePath = "$outputPath/model-line/$modelLineId/$date/done"
      File(tempFolder.root, donePath).parentFile.mkdirs()
      runBlocking {
        storageClient.writeBlob(donePath, emptyFlow())
        storageClient.writeBlob(
          "$outputPath/model-line/$modelLineId/$date/data_campaign_1",
          emptyFlow(),
        )
      }
    }

    File("${tempFolder.root}/edp/edp_name/timestamp").mkdirs()
    val port = runBlocking {
      functionProcess.start(
        mapOf(
          "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
          "KINGDOM_CERT_HOST" to "localhost",
          "CHANNEL_SHUTDOWN_DURATION_SECONDS" to "3",
          "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
          "OTEL_PROPAGATORS" to "tracecontext,baggage",
        )
      )
    }

    runBlocking {
      storageClient.writeBlob(localImpressionBlobKey, emptyFlow())
      storageClient.writeBlob(localMetadataBlobKey, flowOf(blobDetails.toByteString()))
    }

    runBlocking {
      FileSystemStorageClient(tempFolder.root)
        .writeBlob(SelectedStorageClient.parseBlobUri(localDoneBlobUri).key, emptyFlow())
    }
    val client = HttpClient.newHttpClient()
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .header("X-DataWatcher-Path", localDoneBlobUri)
        .header("X-DataWatcher-Generation", DONE_BLOB_GENERATION.toString())
        .POST(HttpRequest.BodyPublishers.ofString(dataAvailabilitySyncConfig.toJson()))
        .build()
    val response = client.send(request, HttpResponse.BodyHandlers.ofString())
    logger.info("Gap detection response status: ${response.statusCode()}")
    logger.info("Gap detection response body: ${response.body()}")

    assertThat(response.statusCode()).isEqualTo(200)
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  private fun syncWithMetadataFailure(status: Status, missingImpressions: Boolean = false): Int {
    batchCreateStatus = status
    val localImpressionBlobKey = "edp/edp_name/timestamp/impressions"
    val localImpressionBlobUri = "file:////edp/edp_name/timestamp/impressions"
    val localMetadataBlobKey = "edp/edp_name/timestamp/metadata.binpb"
    val localDoneBlobUri = "file:////edp/edp_name/timestamp/done"
    val blobDetails = blobDetails {
      blobUri = localImpressionBlobUri
      eventGroupReferenceId = "reference-id"
      modelLine = "modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line"
      interval = interval {
        startTime = timestamp { seconds = 1735689600 }
        endTime = timestamp { seconds = 1736467200 }
      }
    }
    val dataAvailabilitySyncConfig = fileSystemDataAvailabilitySyncConfig()
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = dataAvailabilitySyncConfigs { configs += dataAvailabilitySyncConfig }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))
    File("${tempFolder.root}/edp/edp_name/timestamp").mkdirs()
    val port = runBlocking {
      functionProcess.start(
        mapOf(
          "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
          "KINGDOM_CERT_HOST" to "localhost",
          "CHANNEL_SHUTDOWN_DURATION_SECONDS" to "3",
          "IMPRESSION_METADATA_TARGET" to "localhost:${grpcServer.port}",
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
          "OTEL_PROPAGATORS" to "tracecontext,baggage",
        )
      )
    }
    val modelLineDatePath = "edp/edp_name/model-line/some-model-line/2025-01-05"
    File(tempFolder.root, "$modelLineDatePath/").mkdirs()
    runBlocking {
      val fsClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      fsClient.writeBlob("$modelLineDatePath/done", emptyFlow())
      fsClient.writeBlob("$modelLineDatePath/data_file", emptyFlow())
    }
    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    runBlocking {
      if (!missingImpressions) storageClient.writeBlob(localImpressionBlobKey, emptyFlow())
      storageClient.writeBlob(localMetadataBlobKey, flowOf(blobDetails.toByteString()))
      storageClient.writeBlob(SelectedStorageClient.parseBlobUri(localDoneBlobUri).key, emptyFlow())
    }
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .header("X-DataWatcher-Path", localDoneBlobUri)
        .header("X-DataWatcher-Generation", DONE_BLOB_GENERATION.toString())
        .POST(HttpRequest.BodyPublishers.ofString(dataAvailabilitySyncConfig.toJson()))
        .build()

    val response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString())

    if (missingImpressions) {
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
    } else {
      verifyBlocking(impressionMetadataServiceMock, atLeastOnce()) {
        batchCreateImpressionMetadata(any())
      }
    }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    return response.statusCode()
  }

  private fun fileSystemDataAvailabilitySyncConfig(): DataAvailabilitySyncConfig =
    dataAvailabilitySyncConfig {
      dataProvider = "dataProviders/edp123"
      cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      impressionMetadataStorageConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        // TODO(@marcopremier): Replace with ImpressionMetadata cert when available
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      secureComputationControlPlaneConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      dataAvailabilityStorage = storageParams { fileSystem = fileSystemStorage {} }
      edpImpressionPath = "edp/edp_name"
      vidLabeledImpressionPath = "vid-labeled-impressions/edp/edp_name"
      modelLineMap["modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line"] =
        modelLineList {
          modelLines += "modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line-mapped"
        }
    }

  /** Serializes current public messages, or the internal format used by older publishers. */
  private fun publishedWorkItemBytes(
    workItem: WorkItem,
    legacyMessage: Boolean = false,
  ): ByteArray {
    if (!legacyMessage) return workItem.toByteArray()
    return InternalWorkItem.newBuilder()
      .setWorkItemResourceId(workItem.name.removePrefix("workItems/"))
      .setQueueResourceId(workItem.queue)
      .setState(InternalWorkItem.State.QUEUED)
      .setWorkItemParams(workItem.workItemParams)
      .setGeneration(workItem.generation)
      .setSerializationKey(workItem.serializationKey)
      .build()
      .toByteArray()
  }

  private fun availabilityWorkItem(
    rawImpressionUpload: String,
    rawImpressionUploadModelLine: String,
    eventDate: LocalDate,
    doneGeneration: Long,
  ): WorkItem {
    val doneBlobUri =
      LabeledImpressionsBlobKeys.forDoneUri(
        "file:////edp/edp_name",
        rawImpressionUpload,
        MODEL_LINE,
        eventDate,
      )
    val createRequest =
      DataAvailabilitySyncWorkItems.createRequest(
        DATA_PROVIDER,
        rawImpressionUpload,
        rawImpressionUploadModelLine,
        MODEL_LINE,
        eventDate,
        doneBlobUri,
        doneGeneration,
        Instant.parse("2026-06-30T00:00:00Z"),
        emptyMap(),
      )
    return createRequest.workItem
      .toBuilder()
      .setName("workItems/${createRequest.workItemId}")
      .setGeneration(1L)
      .build()
  }

  private fun parseTraceparentTraceId(header: String?): String? {
    header ?: return null
    val parts = header.split('-')
    return if (parts.size >= 2) parts[1].lowercase() else null
  }

  private fun parseGrpcTraceBinTraceId(bytes: ByteArray?): String? {
    bytes ?: return null
    if (bytes.size < 18) {
      return null
    }
    if (bytes[0] != 0.toByte()) {
      return null
    }
    val traceIdBytes = bytes.copyOfRange(1, 17)
    return traceIdBytes.joinToString(separator = "") { "%02x".format(it) }
  }

  private fun ByteArray.toHexString(): String = joinToString(separator = "") { "%02x".format(it) }

  companion object {

    private const val DONE_BLOB_GENERATION = 77L
    private const val DATA_PROVIDER = "dataProviders/edp123"
    private const val RAW_UPLOAD = "$DATA_PROVIDER/rawImpressionUploads/upload"
    private const val RAW_MODEL_LINE = "$RAW_UPLOAD/rawImpressionUploadModelLines/upload-model-line"
    private const val RAW_INPUT_BLOB_URI = "gs://raw-bucket/upload/input.parquet"
    private const val OTHER_DATE_RAW_INPUT_BLOB_URI = "gs://raw-bucket/upload/other-date.parquet"
    private const val MODEL_LINE = "modelProviders/mp1/modelSuites/ms1/modelLines/some-model-line"
    private const val WORK_ITEM_NAME = "workItems/das-123"

    private val SECRETS_DIR: Path =
      getRuntimePath(
        Paths.get("wfa_measurement_system", "src", "main", "k8s", "testing", "secretfiles")
      )!!
    private val serverCerts =
      SigningCerts.fromPemFiles(
        certificateFile = SECRETS_DIR.resolve("kingdom_tls.pem").toFile(),
        privateKeyFile = SECRETS_DIR.resolve("kingdom_tls.key").toFile(),
        trustedCertCollectionFile = SECRETS_DIR.resolve("edp7_root.pem").toFile(),
      )
    private val logger: Logger = Logger.getLogger(this::class.java.name)

    private val FUNCTION_BINARY_PATH =
      Paths.get(
        "wfa_measurement_system",
        "src",
        "main",
        "kotlin",
        "org",
        "wfanet",
        "measurement",
        "edpaggregator",
        "deploy",
        "gcloud",
        "dataavailability",
        "testing",
        "InvokeDataAvailabilitySyncFunction",
      )
    private const val GCG_TARGET =
      "org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability.DataAvailabilitySyncFunction"
  }
}
