// Copyright 2025 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.duchy.mill.trustee

import com.google.api.client.http.HttpHeaders
import com.google.api.client.http.HttpResponseException
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.BinaryKeysetWriter
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.StreamingAead
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.ByteString
import com.google.protobuf.InvalidProtocolBufferException
import com.google.protobuf.Message
import com.google.protobuf.Parser
import com.google.protobuf.kotlin.toByteString
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import java.io.ByteArrayOutputStream
import java.security.GeneralSecurityException
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicReference
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlin.io.path.Path
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.spy
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.reportingMetadata
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.crypto.readCertificate
import org.wfanet.measurement.common.crypto.readPrivateKey
import org.wfanet.measurement.common.crypto.testing.TestData
import org.wfanet.measurement.common.crypto.tink.ConfidentialSpaceToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.GCloudToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.GCloudWifCredentials
import org.wfanet.measurement.common.crypto.tink.KmsClientFactory
import org.wfanet.measurement.common.crypto.tink.TinkPrivateKeyHandle
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.identity.DuchyInfo
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.common.testing.verifyProtoArgument
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.consent.client.common.toEncryptionPublicKey
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients
import org.wfanet.measurement.duchy.db.computation.testing.FakeComputationsDatabase
import org.wfanet.measurement.duchy.mill.Certificate
import org.wfanet.measurement.duchy.mill.MillBase
import org.wfanet.measurement.duchy.mill.trustee.processor.TrusTeeProcessor
import org.wfanet.measurement.duchy.service.internal.computations.ComputationsService
import org.wfanet.measurement.duchy.storage.ComputationStore
import org.wfanet.measurement.duchy.storage.RequisitionBlobContext
import org.wfanet.measurement.duchy.storage.RequisitionStore
import org.wfanet.measurement.duchy.testing.TestRequisition
import org.wfanet.measurement.duchy.toProtocolStage
import org.wfanet.measurement.duchy.utils.ReachAndFrequencyResult
import org.wfanet.measurement.duchy.utils.toDuchyEncryptionPublicKey
import org.wfanet.measurement.internal.duchy.ComputationDetails
import org.wfanet.measurement.internal.duchy.ComputationDetailsKt
import org.wfanet.measurement.internal.duchy.ComputationStatsGrpcKt.ComputationStatsCoroutineImplBase
import org.wfanet.measurement.internal.duchy.ComputationStatsGrpcKt.ComputationStatsCoroutineStub
import org.wfanet.measurement.internal.duchy.ComputationsGrpcKt.ComputationsCoroutineStub
import org.wfanet.measurement.internal.duchy.NoiseMechanism
import org.wfanet.measurement.internal.duchy.RequisitionDetails.RequisitionProtocol.TrusTee.AwsKmsParams
import org.wfanet.measurement.internal.duchy.RequisitionDetails.RequisitionProtocol.TrusTee.DataFormat
import org.wfanet.measurement.internal.duchy.RequisitionDetailsKt
import org.wfanet.measurement.internal.duchy.RequisitionDetailsKt.RequisitionProtocolKt.TrusTeeKt.awsKmsParams as requisitionAwsKmsParams
import org.wfanet.measurement.internal.duchy.RequisitionDetailsKt.RequisitionProtocolKt.trusTee as requisitionTrusTee
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams.Stage as WorkStage
import org.wfanet.measurement.internal.duchy.claimWorkResponse
import org.wfanet.measurement.internal.duchy.computationDetails
import org.wfanet.measurement.internal.duchy.computationToken
import org.wfanet.measurement.internal.duchy.config.RoleInComputation
import org.wfanet.measurement.internal.duchy.copy
import org.wfanet.measurement.internal.duchy.differentialPrivacyParams
import org.wfanet.measurement.internal.duchy.enqueueComputationRequest
import org.wfanet.measurement.internal.duchy.getComputationTokenResponse
import org.wfanet.measurement.internal.duchy.protocol.TrusTee.ComputationDetails as TrusTeeDetails
import org.wfanet.measurement.internal.duchy.protocol.TrusTee.Stage
import org.wfanet.measurement.internal.duchy.protocol.TrusTeeKt
import org.wfanet.measurement.internal.duchy.recordRequisitionFulfillmentRequest
import org.wfanet.measurement.internal.duchy.trusTeeStageWorkItemParams
import org.wfanet.measurement.measurementconsumer.stats.DeterministicMethodology
import org.wfanet.measurement.queue.MessageConsumer
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.FailWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineImplBase
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineImplBase
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItemAttempt
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient
import org.wfanet.measurement.system.v1alpha.Computation
import org.wfanet.measurement.system.v1alpha.ComputationControlGrpcKt.ComputationControlCoroutineImplBase
import org.wfanet.measurement.system.v1alpha.ComputationKt
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineImplBase
import org.wfanet.measurement.system.v1alpha.ComputationParticipant
import org.wfanet.measurement.system.v1alpha.ComputationParticipantKey
import org.wfanet.measurement.system.v1alpha.ComputationParticipantKt
import org.wfanet.measurement.system.v1alpha.ComputationParticipantsGrpcKt.ComputationParticipantsCoroutineImplBase
import org.wfanet.measurement.system.v1alpha.ComputationParticipantsGrpcKt.ComputationParticipantsCoroutineStub as SystemComputationParticipantsCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationsGrpcKt
import org.wfanet.measurement.system.v1alpha.ComputationsGrpcKt.ComputationsCoroutineImplBase as SystemComputationsCoroutineImplBase
import org.wfanet.measurement.system.v1alpha.Requisition
import org.wfanet.measurement.system.v1alpha.computation
import org.wfanet.measurement.system.v1alpha.computationParticipant
import org.wfanet.measurement.system.v1alpha.copy
import org.wfanet.measurement.system.v1alpha.setComputationResultRequest
import org.wfanet.measurement.system.v1alpha.setParticipantRequisitionParamsRequest

@RunWith(JUnit4::class)
class TrusTeeMillTest {
  private val mockProcessor: TrusTeeProcessor = mock()
  private val mockProcessorFactory: TrusTeeProcessor.Factory = mock {
    on { create(any()) }.thenReturn(mockProcessor)
  }

  private val fakeKmsClient = FakeKmsClient()
  private val mockGcloudKmsClientFactory: KmsClientFactory<GCloudWifCredentials> = mock {
    on { getKmsClient(any()) }.thenReturn(fakeKmsClient)
  }
  private val mockGcloudToAwsKmsClientFactory: KmsClientFactory<GCloudToAwsWifCredentials> = mock {
    on { getKmsClient(any()) }.thenReturn(fakeKmsClient)
  }
  private val mockConfidentialSpaceToAwsKmsClientFactory:
    KmsClientFactory<ConfidentialSpaceToAwsWifCredentials> =
    mock {
      on { getKmsClient(any()) }.thenReturn(fakeKmsClient)
    }

  private val mockComputationControl: ComputationControlCoroutineImplBase = mockService()
  private val mockSystemComputations: SystemComputationsCoroutineImplBase = mockService()
  private val mockComputationParticipants: ComputationParticipantsCoroutineImplBase = mockService()
  private val mockComputationLogEntries: ComputationLogEntriesCoroutineImplBase = mockService()
  private val mockComputationStats: ComputationStatsCoroutineImplBase = mockService()

  private val fakeComputationDb = spy(FakeComputationsDatabase())
  private val workItems: WorkItemsCoroutineImplBase = mockService()
  private val workItemAttempts: WorkItemAttemptsCoroutineImplBase = mockService()

  private lateinit var duchyComputationsService: ComputationsService
  private lateinit var computationDataClients: ComputationDataClients
  private lateinit var requisitionStore: RequisitionStore
  private lateinit var computationStore: ComputationStore

  private val tempDirectory = TemporaryFolder()

  private val grpcTestServerRule =
    GrpcTestServerRule(defaultServiceConfig = MillBase.SERVICE_CONFIG) {
      DuchyInfo.setForTest(setOf(DUCHY_ID))

      val storageClient = FileSystemStorageClient(tempDirectory.root)
      requisitionStore = RequisitionStore(storageClient)
      computationStore = ComputationStore(storageClient)
      computationDataClients =
        ComputationDataClients.forTesting(
          ComputationsCoroutineStub(channel),
          computationStore,
          requisitionStore,
        )
      addService(workItems)
      addService(workItemAttempts)
      addService(mockComputationControl)
      addService(mockSystemComputations)
      addService(mockComputationLogEntries)
      addService(mockComputationParticipants)
      addService(mockComputationStats)
      duchyComputationsService =
        spy(
          ComputationsService(
            fakeComputationDb,
            systemComputationLogEntriesStub,
            computationStore,
            requisitionStore,
            DUCHY_ID,
            clock = Clock.systemUTC(),
          )
        )
      addService(duchyComputationsService)
    }

  @get:Rule val ruleChain = chainRulesSequentially(tempDirectory, grpcTestServerRule)

  @Before
  fun setUp() {
    // For test only, EDPs share the same fakeKmsClient.
    fakeKmsClient.setAead(KEK_URI_1, KEK_AEAD_1)
    fakeKmsClient.setAead(KEK_URI_2, KEK_AEAD_2)
    runBlocking {
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_COMPUTATION))
    }
  }

  private val systemComputationStub: ComputationsGrpcKt.ComputationsCoroutineStub by lazy {
    ComputationsGrpcKt.ComputationsCoroutineStub(grpcTestServerRule.channel)
  }

  private val systemComputationLogEntriesStub:
    ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub by lazy {
    ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub(grpcTestServerRule.channel)
  }

  private val systemComputationParticipantsStub:
    SystemComputationParticipantsCoroutineStub by lazy {
    SystemComputationParticipantsCoroutineStub(grpcTestServerRule.channel)
  }

  private val computationStatsStub: ComputationStatsCoroutineStub by lazy {
    ComputationStatsCoroutineStub(grpcTestServerRule.channel)
  }

  private fun createMill(clock: Clock = Clock.systemUTC(), maximumAttempts: Int = 10): TrusTeeMill {
    val csCertificate = Certificate(DUCHY_CERT_NAME, DUCHY_SIGNING_CERT)

    return TrusTeeMill(
      millId = MILL_ID,
      duchyId = DUCHY_ID,
      signingKey = DUCHY_SIGNING_KEY,
      consentSignalCert = csCertificate,
      dataClients = computationDataClients,
      systemComputationParticipantsClient = systemComputationParticipantsStub,
      systemComputationsClient = systemComputationStub,
      systemComputationLogEntriesClient = systemComputationLogEntriesStub,
      computationStatsClient = computationStatsStub,
      workLockDuration = Duration.ofMinutes(5),
      trusTeeProcessorFactory = mockProcessorFactory,
      gcloudKmsClientFactory = mockGcloudKmsClientFactory,
      gcloudToAwsKmsClientFactory = mockGcloudToAwsKmsClientFactory,
      confidentialSpaceToAwsKmsClientFactory = mockConfidentialSpaceToAwsKmsClientFactory,
      attestationTokenPath = ATTESTATION_TOKEN_PATH,
      clock = clock,
      maximumAttempts = maximumAttempts,
    )
  }

  private fun KeysetHandle.toEncryptedByteString(kekAead: Aead): ByteString {
    val outputStream = ByteArrayOutputStream()
    this.write(BinaryKeysetWriter.withOutputStream(outputStream), kekAead)
    return outputStream.toByteArray().toByteString()
  }

  private fun encryptWithStreamingAead(streamingAead: StreamingAead, data: ByteArray): ByteString {
    val outputStream = ByteArrayOutputStream()
    streamingAead.newEncryptingStream(outputStream, byteArrayOf()).use { encryptingStream ->
      encryptingStream.write(data)
    }
    return outputStream.toByteArray().toByteString()
  }

  private suspend fun writeRequisitionData() {
    val requisitionBlobContext1 =
      RequisitionBlobContext(GLOBAL_ID, REQUISITION_1.externalKey.externalRequisitionId)
    val requisitionBlobContext2 =
      RequisitionBlobContext(GLOBAL_ID, REQUISITION_2.externalKey.externalRequisitionId)
    val requisitionBlobContext3 =
      RequisitionBlobContext(GLOBAL_ID, REQUISITION_3.externalKey.externalRequisitionId)

    val encryptedData1 = encryptWithStreamingAead(DEK_STREAMING_AEAD_1, RAW_DATA_1)
    requisitionStore.write(requisitionBlobContext1, encryptedData1)

    val encryptedData2 = encryptWithStreamingAead(DEK_STREAMING_AEAD_2, RAW_DATA_2)
    requisitionStore.write(requisitionBlobContext2, encryptedData2)

    requisitionStore.write(requisitionBlobContext3, RAW_DATA_3.toByteString())
  }

  private suspend fun captureReportTraceLifecycleFields(
    block: suspend () -> Unit
  ): List<Map<String, String>> =
    captureLogMessages(block)
      .filter { it.contains("xmm.lifecycle.stage=duchy_stage_attempt") }
      .map { message ->
        message.split(' ').associate { field ->
          field.substringBefore('=') to field.substringAfter('=')
        }
      }

  private suspend fun captureLogMessages(block: suspend () -> Unit): List<String> {
    val messages = CopyOnWriteArrayList<String>()
    val handler =
      object : Handler() {
        override fun publish(record: LogRecord) {
          messages += record.message
        }

        override fun flush() {}

        override fun close() {}
      }
    val rootLogger = Logger.getLogger("")
    rootLogger.addHandler(handler)
    try {
      block()
    } finally {
      rootLogger.removeHandler(handler)
    }
    return messages.toList()
  }

  private fun expectedReportTraceLifecycleFields(
    outcome: String,
    errorType: String?,
    errorCode: String?,
    errorRetryable: Boolean?,
  ): Map<String, String> = buildMap {
    put("event", "duchy.mill.process_computation")
    put(ReportTraceAttributes.BASIC_REPORT_NAME_STRING, BASIC_REPORT_NAME)
    put(ReportTraceAttributes.COMPUTATION_NAME_STRING, "computations/$GLOBAL_ID")
    put(ReportTraceAttributes.COMPUTATION_STAGE_STRING, Stage.COMPUTING.name)
    put(ReportTraceAttributes.COMPUTATION_STAGE_ATTEMPT_STRING, "1")
    put(ReportTraceAttributes.DUCHY_ID_STRING, DUCHY_ID)
    put(ReportTraceAttributes.LIFECYCLE_STAGE_STRING, "duchy_stage_attempt")
    put(ReportTraceAttributes.MEASUREMENT_NAME_STRING, MEASUREMENT_NAME)
    put(ReportTraceAttributes.METRIC_NAME_STRING, METRIC_NAME)
    put(ReportTraceAttributes.OUTCOME_STRING, outcome)
    put(ReportTraceAttributes.REPORT_NAME_STRING, REPORT_NAME)
    if (errorType != null) {
      put(ReportTraceAttributes.ERROR_TYPE_STRING, errorType)
    }
    if (errorCode != null) {
      put(ReportTraceAttributes.ERROR_CODE_STRING, errorCode)
    }
    if (errorRetryable != null) {
      put(ReportTraceAttributes.ERROR_RETRYABLE_STRING, errorRetryable.toString())
    }
  }

  @Test
  fun `initialized phase has higher priority to be claimed`() = runBlocking {
    fakeComputationDb.addComputation(
      1L,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )

    fakeComputationDb.addComputation(
      2L,
      Stage.INITIALIZED.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )
    val mill = createMill()
    mill.claimAndProcessWork()

    assertThat(fakeComputationDb[2]!!.computationStage)
      .isEqualTo(Stage.WAIT_TO_START.toProtocolStage())
    assertThat(fakeComputationDb[1]!!.computationStage).isEqualTo(Stage.COMPUTING.toProtocolStage())
  }

  @Test
  fun `claimAndProcessWork initializes all queued work before ready computation`() = runBlocking {
    writeRequisitionData()
    whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )
    for (localId in 1L..6L) {
      fakeComputationDb.addComputation(
        localId,
        Stage.INITIALIZED.toProtocolStage(),
        computationDetails = COMPUTATION_DETAILS,
        requisitions = REQUISITIONS,
      )
    }
    val mill = createMill()

    repeat(6) {
      assertThat(mill.claimAndProcessWork()).isTrue()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())
    }
    for (localId in 1L..6L) {
      assertThat(fakeComputationDb[localId]!!.computationStage)
        .isEqualTo(Stage.WAIT_TO_START.toProtocolStage())
    }

    assertThat(mill.claimAndProcessWork()).isTrue()
    assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
      .isEqualTo(Stage.COMPLETE.toProtocolStage())
    assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)
  }

  @Test
  fun `initialization delivery reconciles fulfillment observed before local initialization`() =
    runBlocking<Unit> {
      var state = Computation.State.PENDING_REQUISITION_PARAMS
      whenever(mockSystemComputations.getComputation(any())).thenAnswer { kingdomState(state) }
      whenever(mockComputationParticipants.getComputationParticipant(any()))
        .thenReturn(
          computationParticipant {
            name = ComputationParticipantKey(GLOBAL_ID, DUCHY_ID).toName()
            this.state = ComputationParticipant.State.CREATED
          }
        )
      whenever(mockComputationParticipants.setParticipantRequisitionParams(any())).thenAnswer {
        runBlocking { recordReadyRequisition(0) }
        state = Computation.State.PENDING_COMPUTATION
        ComputationParticipant.getDefaultInstance()
      }
      doAnswer { invocation ->
          // A second fulfillment races the first local version-checked advance.
          runBlocking { recordReadyRequisition(1) }
          invocation.callRealMethod()
        }
        .doCallRealMethod()
        .whenever(duchyComputationsService)
        .advanceComputationStage(any())
      addQueuedComputation(Stage.INITIALIZED)

      assertThat(deliverStage(WorkStage.INITIALIZED, mill = createMill(maximumAttempts = 1)))
        .isTrue()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())

      assertThat(deliverStage(WorkStage.INITIALIZED)).isTrue()
      verify(mockComputationParticipants).setParticipantRequisitionParams(any())
      verify(mockProcessor, never()).computeResult()
      verify(workItemAttempts, times(2)).completeWorkItemAttempt(any())
    }

  private suspend fun recordReadyRequisition(index: Int) {
    duchyComputationsService.recordRequisitionFulfillment(
      recordRequisitionFulfillmentRequest {
        token = fakeComputationDb[LOCAL_ID]!!
        key = token.requisitionsList[index].externalKey
        blobPath = "early-$index"
        publicApiVersion = "v2alpha"
      }
    )
  }

  @Test
  fun `cancelled initialization can acknowledge prior params without an execution receipt`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.INITIALIZED)
      val baseClock = Clock.systemUTC()
      val readTime = AtomicReference(baseClock.instant())
      val workerClock =
        object : Clock() {
          override fun getZone(): ZoneId = baseClock.zone

          override fun withZone(zone: ZoneId): Clock = Clock.fixed(readTime.get(), zone)

          override fun instant(): Instant = readTime.get()
        }
      var cancelled = false
      val participant = computationParticipant {
        name = ComputationParticipantKey(GLOBAL_ID, DUCHY_ID).toName()
        requisitionParams =
          ComputationParticipantKt.requisitionParams {
            trusTee = ComputationParticipant.RequisitionParams.TrusTee.getDefaultInstance()
          }
      }
      whenever(mockSystemComputations.getComputation(any())).thenAnswer {
        kingdomState(
            if (cancelled) Computation.State.CANCELLED
            else Computation.State.PENDING_REQUISITION_FULFILLMENT
          )
          .toBuilder()
          .addComputationParticipants(participant)
          .build()
      }
      whenever(mockComputationParticipants.getComputationParticipant(any())).thenAnswer {
        cancelled = true
        readTime.set(baseClock.instant().plusSeconds(600))
        participant
      }

      val messages = captureLogMessages {
        assertThat(deliverStage(WorkStage.INITIALIZED, mill = createMill(workerClock))).isTrue()
      }
      assertThat(messages.filter { it.startsWith("TrusTEE WorkItem applied:") }).isEmpty()
      verify(mockComputationParticipants, never()).setParticipantRequisitionParams(any())
      verify(duchyComputationsService, never()).advanceComputationStage(any())
      verify(workItemAttempts).completeWorkItemAttempt(any())
    }

  @Test
  fun `initialization timeout before the Duchy commit can be retried`() = runBlocking {
    assertInitializationTimeoutRecovery(commitBeforeTimeout = false)
  }

  @Test
  fun `initialization timeout after the Duchy commit can be replayed`() = runBlocking {
    assertInitializationTimeoutRecovery(commitBeforeTimeout = true)
  }

  private suspend fun assertInitializationTimeoutRecovery(commitBeforeTimeout: Boolean) {
    addQueuedComputation(Stage.INITIALIZED)
    var paramsSet = false
    whenever(mockSystemComputations.getComputation(any())).thenAnswer {
      kingdomState(
        if (paramsSet) Computation.State.PENDING_REQUISITION_FULFILLMENT
        else Computation.State.PENDING_REQUISITION_PARAMS
      )
    }
    whenever(mockComputationParticipants.getComputationParticipant(any())).thenAnswer {
      computationParticipant {
        name = ComputationParticipantKey(GLOBAL_ID, DUCHY_ID).toName()
        if (paramsSet)
          requisitionParams = ComputationParticipant.RequisitionParams.getDefaultInstance()
      }
    }
    whenever(mockComputationParticipants.setParticipantRequisitionParams(any())).thenAnswer {
      paramsSet = true
      ComputationParticipant.getDefaultInstance()
    }
    doAnswer { invocation ->
        if (commitBeforeTimeout) invocation.callRealMethod()
        throw Status.DEADLINE_EXCEEDED.asRuntimeException()
      }
      .doCallRealMethod()
      .whenever(duchyComputationsService)
      .advanceComputationStage(any())

    val firstDelivery = captureLogMessages {
      assertThat(deliverStage(WorkStage.INITIALIZED)).isEqualTo(commitBeforeTimeout)
    }
    val stageAfterTimeout = if (commitBeforeTimeout) Stage.WAIT_TO_START else Stage.INITIALIZED
    assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
      .isEqualTo(stageAfterTimeout.toProtocolStage())
    val replay = captureLogMessages { assertThat(deliverStage(WorkStage.INITIALIZED)).isTrue() }
    assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
      .isEqualTo(Stage.WAIT_TO_START.toProtocolStage())
    val marker = "TrusTEE WorkItem applied:"
    assertThat(firstDelivery.count { it.startsWith(marker) })
      .isEqualTo(if (commitBeforeTimeout) 1 else 0)
    assertThat(replay.count { it.startsWith(marker) }).isEqualTo(if (commitBeforeTimeout) 0 else 1)
    verify(mockComputationParticipants).setParticipantRequisitionParams(any())
    verify(mockComputationParticipants, never()).failComputationParticipant(any())
    verify(workItemAttempts, times(if (commitBeforeTimeout) 0 else 1)).failWorkItemAttempt(any())
    verify(workItemAttempts, times(if (commitBeforeTimeout) 2 else 1))
      .completeWorkItemAttempt(any())
  }

  @Test
  fun `an initialized delivery stops at waiting while requisitions are outstanding`() =
    runBlocking<Unit> {
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_REQUISITION_FULFILLMENT))
      whenever(mockComputationParticipants.getComputationParticipant(any()))
        .thenReturn(
          computationParticipant {
            name = ComputationParticipantKey(GLOBAL_ID, DUCHY_ID).toName()
            requisitionParams = ComputationParticipant.RequisitionParams.getDefaultInstance()
          }
        )
      addQueuedComputation(Stage.INITIALIZED)

      assertThat(deliverStage(WorkStage.INITIALIZED)).isTrue()
      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()

      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.WAIT_TO_START.toProtocolStage())
      verify(mockProcessor, never()).computeResult()
      verify(workItemAttempts).completeWorkItemAttempt(any())
      verify(workItemAttempts).failWorkItemAttempt(any())
    }

  @Test
  fun `a busy or expired claim never sends results to Kingdom`() =
    runBlocking<Unit> {
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_COMPUTATION))
      addQueuedComputation(Stage.COMPUTING)
      val expiredWorker = createMill(Clock.offset(Clock.systemUTC(), Duration.ofHours(1)))

      assertThat(deliverStage(WorkStage.COMPUTING, mill = expiredWorker)).isFalse()
      val attempt = fakeComputationDb[LOCAL_ID]!!.attempt

      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      assertThat(fakeComputationDb[LOCAL_ID]!!.attempt).isEqualTo(attempt)
      verify(mockProcessor, never()).computeResult()
      verify(mockSystemComputations, never()).setComputationResult(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `a worker that loses the Duchy lock during computation cannot write a result`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_COMPUTATION))
      val baseClock = Clock.systemUTC()
      val elapsed = AtomicReference(Duration.ZERO)
      val workerClock =
        object : Clock() {
          override fun getZone(): ZoneId = baseClock.zone

          override fun withZone(zone: ZoneId): Clock =
            Clock.offset(baseClock.withZone(zone), elapsed.get())

          override fun instant(): Instant = baseClock.instant().plus(elapsed.get())
        }
      whenever(mockProcessor.computeResult()).thenAnswer {
        elapsed.set(Duration.ofMinutes(6))
        MEASUREMENT_RESULT
      }
      writeRequisitionData()

      assertThat(deliverStage(WorkStage.COMPUTING, mill = createMill(workerClock))).isFalse()

      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())
      verify(mockSystemComputations, never()).setComputationResult(any())
      verify(mockComputationParticipants, never()).failComputationParticipant(any())
      verify(workItemAttempts).failWorkItemAttempt(any())
    }

  @Test
  fun `a definitive result write rejection does not retry the computation`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_COMPUTATION))
      whenever(mockSystemComputations.setComputationResult(any()))
        .thenThrow(Status.PERMISSION_DENIED.asRuntimeException())
      whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
      writeRequisitionData()

      repeat(2) { assertThat(deliverStage(WorkStage.COMPUTING)).isFalse() }

      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.FAILED)
      verify(mockComputationParticipants).failComputationParticipant(any())
      verify(mockProcessor).computeResult()
      verify(mockSystemComputations).setComputationResult(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `an exhausted stage fails without running the TrusTEE processor`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_COMPUTATION))

      assertThat(deliverStage(WorkStage.COMPUTING, mill = createMill(maximumAttempts = 0)))
        .isFalse()

      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.FAILED)
      verify(mockProcessor, never()).computeResult()
      verify(mockComputationParticipants).failComputationParticipant(any())
    }

  @Test
  fun `a timed out Duchy finish does not fail an already accepted Kingdom result`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      var state = Computation.State.PENDING_COMPUTATION
      whenever(mockSystemComputations.getComputation(any())).thenAnswer { kingdomState(state) }
      whenever(mockSystemComputations.setComputationResult(any())).thenAnswer {
        state = Computation.State.SUCCEEDED
        kingdomState(state)
      }
      doThrow(Status.DEADLINE_EXCEEDED.asRuntimeException())
        .doCallRealMethod()
        .whenever(fakeComputationDb)
        .endComputation(any(), any(), any(), any())
      whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
      writeRequisitionData()

      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      val messages = captureLogMessages { assertThat(deliverStage(WorkStage.COMPUTING)).isTrue() }
      val id = TrusTeeStageWorkItems.id(DUCHY_ID, GLOBAL_ID, WorkStage.COMPUTING)
      val attempt = "workItems/$id/workItemAttempts/attempt"
      assertThat(messages.filter { it.startsWith("TrusTEE WorkItem applied:") })
        .containsExactly(
          "TrusTEE WorkItem applied: measurement=measurementConsumers/consumer/measurements/measurement stage=COMPUTING attempt=$attempt"
        )
      verify(workItemAttempts).completeWorkItemAttempt(any())

      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)
      verify(mockComputationParticipants, never()).failComputationParticipant(any())
      verify(mockSystemComputations).setComputationResult(any())
      verify(mockProcessor).computeResult()
    }

  @Test
  fun `polling after rollback recovers an accepted result before the attempt limit`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      var state = Computation.State.PENDING_COMPUTATION
      whenever(mockSystemComputations.getComputation(any())).thenAnswer { kingdomState(state) }
      whenever(mockSystemComputations.setComputationResult(any())).thenAnswer {
        state = Computation.State.SUCCEEDED
        throw Status.DEADLINE_EXCEEDED.asRuntimeException()
      }
      whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
      writeRequisitionData()
      val mill = createMill(maximumAttempts = 1)
      assertThat(mill.claimAndProcessWork()).isTrue()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())

      assertThat(mill.claimAndProcessWork()).isTrue()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)
      verify(mockProcessor).computeResult()
      verify(mockSystemComputations).setComputationResult(any())
      verify(mockComputationParticipants, never()).failComputationParticipant(any())
    }

  @Test
  fun `polling preserves a result that wins after an exhausted attempt checks Kingdom`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      var state = Computation.State.PENDING_COMPUTATION
      whenever(mockSystemComputations.getComputation(any())).thenAnswer { kingdomState(state) }
      whenever(mockSystemComputations.setComputationResult(any()))
        .thenThrow(Status.DEADLINE_EXCEEDED.asRuntimeException())
      whenever(mockComputationParticipants.failComputationParticipant(any())).thenAnswer {
        state = Computation.State.SUCCEEDED
        throw Status.FAILED_PRECONDITION.asRuntimeException()
      }
      whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
      writeRequisitionData()
      val mill = createMill(maximumAttempts = 1)
      assertThat(mill.claimAndProcessWork()).isTrue()

      assertThat(mill.claimAndProcessWork()).isTrue()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)
      verify(mockProcessor).computeResult()
      verify(mockSystemComputations).setComputationResult(any())
      verify(mockComputationParticipants).failComputationParticipant(any())
    }

  @Test
  fun `polling reconciles a result accepted before its write reaches Kingdom`() = runBlocking {
    assertPollingReconcilesAcceptedResult(Status.FAILED_PRECONDITION)
  }

  @Test
  fun `polling recovers a result when the response is unknown after commit`() = runBlocking {
    assertPollingReconcilesAcceptedResult(Status.UNKNOWN)
  }

  private suspend fun assertPollingReconcilesAcceptedResult(status: Status) {
    addQueuedComputation(Stage.COMPUTING)
    whenever(mockSystemComputations.getComputation(any()))
      .thenReturn(kingdomState(Computation.State.SUCCEEDED))
    whenever(mockSystemComputations.setComputationResult(any()))
      .thenThrow(status.asRuntimeException())
    whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
    writeRequisitionData()

    assertThat(createMill().claimAndProcessWork()).isTrue()
    assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)
    verify(mockSystemComputations).setComputationResult(any())
    verify(mockComputationParticipants, never()).failComputationParticipant(any())
  }

  @Test
  fun `a committed Duchy finish still emits a receipt when its response times out`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      var state = Computation.State.PENDING_COMPUTATION
      whenever(mockSystemComputations.getComputation(any())).thenAnswer { kingdomState(state) }
      whenever(mockSystemComputations.setComputationResult(any())).thenAnswer {
        state = Computation.State.SUCCEEDED
        kingdomState(state)
      }
      doAnswer { invocation ->
          invocation.callRealMethod()
          throw Status.DEADLINE_EXCEEDED.asRuntimeException()
        }
        .whenever(fakeComputationDb)
        .endComputation(any(), any(), any(), any())
      whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
      writeRequisitionData()

      val messages = captureLogMessages { assertThat(deliverStage(WorkStage.COMPUTING)).isTrue() }
      assertThat(messages.filter { it.startsWith("TrusTEE WorkItem applied:") }).hasSize(1)
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)
      verify(workItemAttempts).completeWorkItemAttempt(any())
      verify(mockComputationParticipants, never()).failComputationParticipant(any())
    }

  @Test
  fun `a failed Kingdom write cannot confirm a terminal stage`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_COMPUTATION))
      whenever(mockComputationParticipants.failComputationParticipant(any()))
        .thenThrow(Status.PERMISSION_DENIED.asRuntimeException())

      assertThat(deliverStage(WorkStage.COMPUTING, mill = createMill(maximumAttempts = 0)))
        .isFalse()

      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())
      verify(mockProcessor, never()).computeResult()
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `accepted result is recovered without computing or submitting it again`() =
    runBlocking<Unit> {
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.SUCCEEDED))
      addQueuedComputation(Stage.COMPUTING)

      assertThat(deliverStage(WorkStage.COMPUTING)).isTrue()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)

      assertThat(deliverStage(WorkStage.COMPUTING)).isTrue()
      verify(mockProcessor, never()).computeResult()
      verify(mockSystemComputations, never()).setComputationResult(any())
      verify(workItemAttempts, times(2)).completeWorkItemAttempt(any())
    }

  @Test
  fun `a lost result response is acknowledged only after the accepted outcome is read`() =
    runBlocking<Unit> {
      var state = Computation.State.PENDING_COMPUTATION
      whenever(mockSystemComputations.getComputation(any())).thenAnswer { kingdomState(state) }
      whenever(mockSystemComputations.setComputationResult(any())).thenAnswer {
        state = Computation.State.SUCCEEDED
        throw Status.UNKNOWN.asException()
      }
      whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
      writeRequisitionData()
      addQueuedComputation(Stage.COMPUTING)

      assertThat(deliverStage(WorkStage.COMPUTING)).isTrue()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)

      verify(mockProcessor).computeResult()
      verify(mockSystemComputations).setComputationResult(any())
      verify(workItemAttempts).completeWorkItemAttempt(any())
    }

  @Test
  fun `changed Duchy claim identities cannot write a result`() =
    runBlocking<Unit> {
      val claimed = computationToken {
        globalComputationId = GLOBAL_ID
        localComputationId = LOCAL_ID
        computationStage = Stage.COMPUTING.toProtocolStage()
        computationDetails = COMPUTATION_DETAILS
        version = 1
        attempt = 1
        lockOwner = MILL_ID
        lockExpirationTime = Instant.now().plusSeconds(300).toProtoTime()
      }
      doReturn(claimWorkResponse { token = claimed })
        .whenever(duchyComputationsService)
        .claimTrusTeeStage(any())
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_COMPUTATION))
      val staleClaims =
        listOf(
          claimed.copy { localComputationId++ },
          claimed.copy { computationStage = Stage.COMPLETE.toProtocolStage() },
          claimed.copy { version++ },
          claimed.copy { attempt++ },
          claimed.copy { lockOwner = "other" },
        )
      for (stale in staleClaims) {
        doReturn(getComputationTokenResponse { token = stale })
          .whenever(duchyComputationsService)
          .getComputationToken(any())
        assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      }
      verify(mockProcessor, never()).computeResult()
      verify(mockSystemComputations, never()).setComputationResult(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `initialization redelivery that repairs fulfillment emits a receipt`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.WAIT_TO_START)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_COMPUTATION))

      val messages = captureLogMessages {
        assertThat(deliverStage(WorkStage.INITIALIZED)).isTrue()
        assertThat(deliverStage(WorkStage.INITIALIZED)).isTrue()
      }
      val id = TrusTeeStageWorkItems.id(DUCHY_ID, GLOBAL_ID, WorkStage.INITIALIZED)
      assertThat(messages.filter { it.startsWith("TrusTEE WorkItem applied:") })
        .containsExactly(
          "TrusTEE WorkItem applied: measurement=measurementConsumers/consumer/measurements/measurement stage=INITIALIZED attempt=workItems/$id/workItemAttempts/attempt"
        )
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())
      verify(mockComputationParticipants, never()).setParticipantRequisitionParams(any())
    }

  @Test
  fun `an initialization permission error remains permanent`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.INITIALIZED)
      var state = Computation.State.PENDING_REQUISITION_FULFILLMENT
      whenever(mockSystemComputations.getComputation(any())).thenAnswer { kingdomState(state) }
      whenever(mockComputationParticipants.getComputationParticipant(any()))
        .thenReturn(
          computationParticipant {
            name = ComputationParticipantKey(GLOBAL_ID, DUCHY_ID).toName()
            requisitionParams = ComputationParticipant.RequisitionParams.getDefaultInstance()
          }
        )
      whenever(mockComputationParticipants.failComputationParticipant(any())).thenAnswer {
        state = Computation.State.FAILED
        ComputationParticipant.getDefaultInstance()
      }
      doThrow(Status.PERMISSION_DENIED.asRuntimeException())
        .whenever(duchyComputationsService)
        .advanceComputationStage(any())

      assertThat(deliverStage(WorkStage.INITIALIZED)).isFalse()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.FAILED)
      verify(mockComputationParticipants).failComputationParticipant(any())
      verify(workItemAttempts).failWorkItemAttempt(any())
      verify(workItems, never()).failWorkItem(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `a claim for a different computation or protocol cannot enter the processor`() =
    runBlocking<Unit> {
      val validToken = computationToken {
        globalComputationId = GLOBAL_ID
        computationStage = Stage.COMPUTING.toProtocolStage()
        computationDetails = COMPUTATION_DETAILS
      }
      val wrongTokens =
        listOf(
          validToken.copy { globalComputationId = "other" },
          validToken.copy { computationStage = Stage.INITIALIZED.toProtocolStage() },
          validToken.copy { clearComputationDetails() },
        )
      for (wrong in wrongTokens) {
        doReturn(claimWorkResponse { token = wrong })
          .whenever(duchyComputationsService)
          .claimTrusTeeStage(any())
        assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      }

      verify(mockSystemComputations, never()).getComputation(any())
      verify(mockProcessor, never()).computeResult()
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `an unavailable Duchy read cannot confirm an already claimed or purged stage`() =
    runBlocking<Unit> {
      doThrow(Status.UNAVAILABLE.asRuntimeException())
        .whenever(fakeComputationDb)
        .readComputationToken(GLOBAL_ID)

      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      verify(mockSystemComputations, never()).getComputation(any())
      verify(workItemAttempts).failWorkItemAttempt(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `a malformed work envelope cannot acquire a local attempt`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.INITIALIZED)

      assertThat(deliverStage(WorkStage.INITIALIZED, params = ProtoAny.getDefaultInstance()))
        .isFalse()

      assertThat(fakeComputationDb[LOCAL_ID]!!.attempt).isEqualTo(0)
      verify(workItemAttempts).failWorkItemAttempt(any())
      verify(workItems, never()).failWorkItem(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `queued compute retries while Kingdom has not made it ready`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_REQUISITION_FULFILLMENT))

      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())
      verify(mockProcessor, never()).computeResult()
      verify(mockSystemComputations, never()).setComputationResult(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `terminal compute fails only the delivered attempt`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.CANCELLED))
      whenever(workItemAttempts.failWorkItemAttempt(any()))
        .thenThrow(Status.FAILED_PRECONDITION.asRuntimeException())

      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())
      verify(mockProcessor, never()).computeResult()
      verify(mockComputationParticipants, never()).failComputationParticipant(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
      val requests = argumentCaptor<FailWorkItemAttemptRequest>()
      verify(workItemAttempts).failWorkItemAttempt(requests.capture())
      assertThat(requests.firstValue.name)
        .isEqualTo(
          "workItems/${TrusTeeStageWorkItems.id(DUCHY_ID, GLOBAL_ID, WorkStage.COMPUTING)}/workItemAttempts/attempt"
        )
      verify(workItems, never()).failWorkItem(any())
    }

  @Test
  fun `initialization replay is settled while the winning result awaits local finish`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.SUCCEEDED))

      assertThat(deliverStage(WorkStage.INITIALIZED)).isTrue()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())
      verify(mockComputationParticipants, never()).setParticipantRequisitionParams(any())
      verify(mockSystemComputations, never()).setComputationResult(any())
      verify(workItemAttempts).completeWorkItemAttempt(any())
    }

  @Test
  fun `a result that wins during exhausted attempt failure stays successful`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      var state = Computation.State.PENDING_COMPUTATION
      whenever(mockSystemComputations.getComputation(any())).thenAnswer { kingdomState(state) }
      whenever(mockComputationParticipants.failComputationParticipant(any())).thenAnswer {
        state = Computation.State.SUCCEEDED
        throw Status.FAILED_PRECONDITION.asRuntimeException()
      }

      assertThat(deliverStage(WorkStage.COMPUTING, mill = createMill(maximumAttempts = 0))).isTrue()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)
      verify(mockProcessor, never()).computeResult()
      verify(mockSystemComputations, never()).setComputationResult(any())
      verify(workItemAttempts).completeWorkItemAttempt(any())
    }

  @Test
  fun `a rejected Kingdom failure is retried while the result is still pending`() = runBlocking {
    assertRejectedFailure(Computation.State.PENDING_COMPUTATION, Stage.COMPUTING)
  }

  @Test
  fun `a rejected Kingdom failure does not finish a cancelled computation`() = runBlocking {
    assertRejectedFailure(Computation.State.CANCELLED, Stage.COMPUTING)
  }

  @Test
  fun `a rejected Kingdom failure can finish a computation Kingdom confirms failed`() =
    runBlocking {
      assertRejectedFailure(Computation.State.FAILED, Stage.COMPLETE)
    }

  private suspend fun assertRejectedFailure(outcome: Computation.State, expectedLocalStage: Stage) {
    addQueuedComputation(Stage.COMPUTING)
    var state = Computation.State.PENDING_COMPUTATION
    whenever(mockSystemComputations.getComputation(any())).thenAnswer { kingdomState(state) }
    whenever(mockComputationParticipants.failComputationParticipant(any())).thenAnswer {
      state = outcome
      throw Status.FAILED_PRECONDITION.asRuntimeException()
    }

    assertThat(deliverStage(WorkStage.COMPUTING, mill = createMill(maximumAttempts = 0))).isFalse()
    assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
      .isEqualTo(expectedLocalStage.toProtocolStage())
    if (outcome == Computation.State.FAILED) {
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.FAILED)
    }
    verify(mockProcessor, never()).computeResult()
    verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    verify(workItems, never()).failWorkItem(any())
  }

  @Test
  fun `work item identity is stable and distinguishes each route component`() {
    val id = TrusTeeStageWorkItems.id(DUCHY_ID, GLOBAL_ID, WorkStage.INITIALIZED)

    assertThat(TrusTeeStageWorkItems.id(DUCHY_ID, GLOBAL_ID, WorkStage.INITIALIZED)).isEqualTo(id)
    assertThat(
        listOf(
          id,
          TrusTeeStageWorkItems.id("another-duchy", GLOBAL_ID, WorkStage.INITIALIZED),
          TrusTeeStageWorkItems.id(DUCHY_ID, "another-computation", WorkStage.INITIALIZED),
          TrusTeeStageWorkItems.id(DUCHY_ID, GLOBAL_ID, WorkStage.COMPUTING),
        )
      )
      .containsNoDuplicates()
  }

  @Test
  fun `initialization replay on cancellation requires durable parameters for this participant`() =
    runBlocking<Unit> {
      // Both deliveries have the same route and no local row. Kingdom preserves the participant
      // parameters only when the initialization effect happened before the terminal transition.
      val cancelled = kingdomState(Computation.State.CANCELLED)
      val otherParticipant = computationParticipant {
        name = ComputationParticipantKey(GLOBAL_ID, "other").toName()
        requisitionParams =
          ComputationParticipantKt.requisitionParams {
            trusTee = ComputationParticipant.RequisitionParams.TrusTee.getDefaultInstance()
          }
      }
      val initialized =
        cancelled.copy {
          computationParticipants +=
            otherParticipant.copy { name = ComputationParticipantKey(GLOBAL_ID, DUCHY_ID).toName() }
        }
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(cancelled.copy { computationParticipants += otherParticipant })
        .thenReturn(
          cancelled.copy {
            computationParticipants += computationParticipant {
              name = ComputationParticipantKey(GLOBAL_ID, DUCHY_ID).toName()
            }
          }
        )
        .thenReturn(initialized)

      repeat(2) { assertThat(deliverStage(WorkStage.INITIALIZED)).isFalse() }
      verify(workItemAttempts, times(2)).failWorkItemAttempt(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
      assertThat(deliverStage(WorkStage.INITIALIZED)).isTrue()
      verify(workItems, never()).failWorkItem(any())
      verify(workItemAttempts).completeWorkItemAttempt(any())
      verify(mockComputationParticipants, never()).setParticipantRequisitionParams(any())
      addQueuedComputation(Stage.INITIALIZED)
      assertThat(deliverStage(WorkStage.INITIALIZED)).isTrue()
      verify(workItemAttempts, times(2)).completeWorkItemAttempt(any())
      verify(workItems, never()).failWorkItem(any())
    }

  @Test
  fun `no local claim cannot acknowledge a successful computation of another identity or protocol`() =
    runBlocking<Unit> {
      val succeeded = kingdomState(Computation.State.SUCCEEDED)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(succeeded.copy { name = "computations/other" })
        .thenReturn(
          succeeded.copy {
            mpcProtocolConfig =
              ComputationKt.mpcProtocolConfig {
                trusTeeV2 = Computation.MpcProtocolConfig.TrusTeeV2.getDefaultInstance()
              }
          }
        )
        .thenReturn(succeeded)

      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
      assertThat(deliverStage(WorkStage.COMPUTING)).isTrue()
      verify(mockProcessor, never()).computeResult()
      verify(workItemAttempts).completeWorkItemAttempt(any())
    }

  @Test
  fun `cancellation during result submission does not run computation failure handling`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      var state = Computation.State.PENDING_COMPUTATION
      whenever(mockSystemComputations.getComputation(any())).thenAnswer { kingdomState(state) }
      whenever(mockSystemComputations.setComputationResult(any())).thenAnswer {
        state = Computation.State.CANCELLED
        throw Status.FAILED_PRECONDITION.asRuntimeException()
      }
      whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
      writeRequisitionData()

      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      verify(workItemAttempts).failWorkItemAttempt(any())
      verify(workItems, never()).failWorkItem(any())
      verify(mockComputationParticipants, never()).failComputationParticipant(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())
    }

  @Test
  fun `an unavailable Kingdom cannot confirm work for a purged computation`() =
    runBlocking<Unit> {
      whenever(mockSystemComputations.getComputation(any()))
        .thenThrow(Status.UNAVAILABLE.asRuntimeException())
        .thenReturn(kingdomState(Computation.State.SUCCEEDED))

      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      assertThat(deliverStage(WorkStage.COMPUTING)).isTrue()
      verify(mockProcessor, never()).computeResult()
      verify(workItemAttempts).completeWorkItemAttempt(any())
    }

  @Test
  fun `a result RPC timeout retries when Kingdom has not committed`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.COMPUTING)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_COMPUTATION))
      whenever(mockSystemComputations.setComputationResult(any()))
        .thenThrow(Status.DEADLINE_EXCEEDED.asRuntimeException())
      whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
      writeRequisitionData()

      assertThat(deliverStage(WorkStage.COMPUTING)).isFalse()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.COMPUTING.toProtocolStage())
      verify(mockSystemComputations).setComputationResult(any())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `queue will not acknowledge initialization if Kingdom still expects parameters`() =
    runBlocking<Unit> {
      addQueuedComputation(Stage.WAIT_TO_START)
      whenever(mockSystemComputations.getComputation(any()))
        .thenReturn(kingdomState(Computation.State.PENDING_REQUISITION_PARAMS))

      assertThat(deliverStage(WorkStage.INITIALIZED)).isFalse()
      assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
        .isEqualTo(Stage.WAIT_TO_START.toProtocolStage())
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  @Test
  fun `queue stage routing rejects either a blank ID or an unsupported stage`() {
    for ((id, stage) in
      listOf("" to WorkStage.INITIALIZED, GLOBAL_ID to WorkStage.STAGE_UNSPECIFIED)) {
      assertFailsWith<IllegalArgumentException> { TrusTeeStageWorkItems.params(id, stage) }
      val wire =
        ProtoAny.pack(
          workItemParams {
            appParams =
              ProtoAny.pack(
                trusTeeStageWorkItemParams {
                  globalComputationId = id
                  this.stage = stage
                }
              )
          }
        )
      assertFailsWith<InvalidProtocolBufferException> { TrusTeeStageWorkItems.unpack(wire) }
    }
  }

  @Test
  fun `queue worker rejects a lease outside the allowed watchdog window`() =
    runBlocking<Unit> {
      assertFailsWith<IllegalArgumentException> {
        deliverStage(WorkStage.COMPUTING, lockDuration = Duration.ofHours(2))
      }
      assertFailsWith<IllegalArgumentException> {
        deliverStage(WorkStage.COMPUTING, lockDuration = Duration.ofMinutes(3))
      }
      verify(workItemAttempts, never()).completeWorkItemAttempt(any())
    }

  private fun kingdomState(state: Computation.State) = computation {
    name = "computations/$GLOBAL_ID"
    this.state = state
    measurement = "measurementConsumers/consumer/measurements/measurement"
    mpcProtocolConfig =
      ComputationKt.mpcProtocolConfig {
        trusTee = Computation.MpcProtocolConfig.TrusTee.getDefaultInstance()
      }
  }

  private fun addQueuedComputation(stage: Stage) {
    fakeComputationDb.addComputation(
      LOCAL_ID,
      stage.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )
  }

  private suspend fun deliverStage(
    stage: WorkStage,
    mill: TrusTeeMill = createMill(),
    params: ProtoAny = TrusTeeStageWorkItems.params(GLOBAL_ID, stage),
    lockDuration: Duration = Duration.ofMinutes(5),
  ): Boolean {
    val workItemName = "workItems/${TrusTeeStageWorkItems.id(DUCHY_ID, GLOBAL_ID, stage)}"
    whenever(workItemAttempts.createWorkItemAttempt(any()))
      .thenReturn(
        workItemAttempt {
          name = "$workItemName/workItemAttempts/attempt"
          leaseExpirationTime = Instant.now().plusSeconds(600).toProtoTime()
        }
      )
    var acknowledged: Boolean? = null
    val queue = Channel<QueueSubscriber.QueueMessage<WorkItem>>(1)
    queue.send(
      QueueSubscriber.QueueMessage(
        body =
          workItem {
            name = workItemName
            generation = 1
            workItemParams = params
          },
        ackId = "ack",
        consumer =
          object : MessageConsumer {
            override fun ack() {
              acknowledged = true
            }

            override fun nack() {
              acknowledged = false
            }
          },
      )
    )
    queue.close()
    val subscriber =
      object : QueueSubscriber {
        @Suppress("UNCHECKED_CAST")
        override fun <T : Message> subscribe(
          subscriptionId: String,
          parser: Parser<T>,
        ): ReceiveChannel<QueueSubscriber.QueueMessage<T>> =
          queue as ReceiveChannel<QueueSubscriber.QueueMessage<T>>

        override fun close() {
          queue.cancel()
        }
      }
    TrusTeeWorkItemApplication(
        "test-subscription",
        subscriber,
        WorkItemsCoroutineStub(grpcTestServerRule.channel),
        WorkItemAttemptsCoroutineStub(grpcTestServerRule.channel),
        mill,
        lockDuration = lockDuration,
        maxAttemptRuntime = Duration.ofMinutes(3),
        attemptStopGracePeriod = Duration.ofSeconds(5),
      )
      .use { app -> withTimeout(15_000) { app.run() } }
    return checkNotNull(acknowledged)
  }

  @Test
  fun `initializationPhase sends params to Kingdom and advance stage`() = runBlocking {
    val computationParticipant = computationParticipant {
      name = ComputationParticipantKey(GLOBAL_ID, DUCHY_ID).toName()
      etag = "entity tag"
      state = ComputationParticipant.State.CREATED
    }
    whenever(mockComputationParticipants.getComputationParticipant(any()))
      .thenReturn(computationParticipant)

    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.INITIALIZED.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )

    val mill = createMill()
    mill.claimAndProcessWork()

    assertThat(fakeComputationDb[LOCAL_ID])
      .isEqualTo(
        computationToken {
          globalComputationId = GLOBAL_ID
          localComputationId = LOCAL_ID
          computationStage = Stage.WAIT_TO_START.toProtocolStage()
          attempt = 1
          version = 2
          this.computationDetails = COMPUTATION_DETAILS
          requisitions += REQUISITIONS
        }
      )

    verifyProtoArgument(
        mockComputationParticipants,
        ComputationParticipantsCoroutineImplBase::setParticipantRequisitionParams,
      )
      .isEqualTo(
        setParticipantRequisitionParamsRequest {
          name = computationParticipant.name
          etag = computationParticipant.etag
          requisitionParams =
            ComputationParticipantKt.requisitionParams {
              duchyCertificate = DUCHY_CERT_NAME
              trusTee = ComputationParticipant.RequisitionParams.TrusTee.getDefaultInstance()
            }
        }
      )
  }

  @Test
  fun `initializationPhase skips sending params to Kingdom when already set`(): Unit = runBlocking {
    val computationParticipant = computationParticipant {
      name = ComputationParticipantKey(GLOBAL_ID, DUCHY_ID).toName()
      etag = "entity tag"
      state = ComputationParticipant.State.READY
      requisitionParams = ComputationParticipant.RequisitionParams.getDefaultInstance()
    }
    whenever(mockComputationParticipants.getComputationParticipant(any()))
      .thenReturn(computationParticipant)

    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.INITIALIZED.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )

    val mill = createMill()
    mill.claimAndProcessWork()

    assertThat(fakeComputationDb[LOCAL_ID])
      .isEqualTo(
        computationToken {
          globalComputationId = GLOBAL_ID
          localComputationId = LOCAL_ID
          computationStage = Stage.WAIT_TO_START.toProtocolStage()
          attempt = 1
          version = 2
          this.computationDetails = COMPUTATION_DETAILS
          requisitions += REQUISITIONS
        }
      )
    verify(mockComputationParticipants, never()).setParticipantRequisitionParams(any())
  }

  @Test
  fun `computingPhase succeeds`() = runBlocking {
    writeRequisitionData()
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )

    whenever(mockProcessor.addFrequencyVector(any())).thenAnswer {}
    whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)

    val spanExporter = InMemorySpanExporter.create()
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    val openTelemetry =
      OpenTelemetrySdk.builder()
        .setTracerProvider(
          SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        )
        .buildAndRegisterGlobal()
    try {
      val mill = createMill()
      val lifecycleFields = captureReportTraceLifecycleFields { mill.claimAndProcessWork() }

      val finalToken = fakeComputationDb[LOCAL_ID]!!
      assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
      assertThat(finalToken.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)

      val vectorCaptor = argumentCaptor<ByteArray>()
      verify(mockProcessor, times(3)).addFrequencyVector(vectorCaptor.capture())
      verify(mockProcessor, times(1)).computeResult()
      val capturedVectors = vectorCaptor.allValues
      assertThat(capturedVectors).hasSize(3)
      assertThat(capturedVectors[0]).isEqualTo(RAW_DATA_1)
      assertThat(capturedVectors[1]).isEqualTo(RAW_DATA_2)
      assertThat(capturedVectors[2]).isEqualTo(RAW_DATA_3)

      verifyProtoArgument(
          mockSystemComputations,
          SystemComputationsCoroutineImplBase::setComputationResult,
        )
        .comparingExpectedFieldsOnly()
        .isEqualTo(
          setComputationResultRequest {
            name = "computations/${GLOBAL_ID}"
            aggregatorCertificate = DUCHY_CERT_NAME
            resultPublicKey = MEASUREMENT_ENCRYPTION_PUBLIC_KEY.toByteString()
          }
        )
      assertThat(lifecycleFields)
        .containsExactly(
          expectedReportTraceLifecycleFields(
            outcome = "started",
            errorType = null,
            errorCode = null,
            errorRetryable = null,
          ),
          expectedReportTraceLifecycleFields(
            outcome = "succeeded",
            errorType = null,
            errorCode = null,
            errorRetryable = null,
          ),
        )
        .inOrder()

      val span =
        spanExporter.finishedSpanItems.single { it.name == "duchy.mill.process_computation" }
      val succeededLog =
        lifecycleFields.single { it[ReportTraceAttributes.OUTCOME_STRING] == "succeeded" }
      assertThat(succeededLog[ReportTraceAttributes.BASIC_REPORT_NAME_STRING])
        .isEqualTo(span.attributes.get(ReportTraceAttributes.BASIC_REPORT_NAME))
      assertThat(succeededLog[ReportTraceAttributes.REPORT_NAME_STRING])
        .isEqualTo(span.attributes.get(ReportTraceAttributes.REPORT_NAME))
      assertThat(succeededLog[ReportTraceAttributes.METRIC_NAME_STRING])
        .isEqualTo(span.attributes.get(ReportTraceAttributes.METRIC_NAME))
      assertThat(succeededLog[ReportTraceAttributes.MEASUREMENT_NAME_STRING])
        .isEqualTo(span.attributes.get(ReportTraceAttributes.MEASUREMENT_NAME))
      assertThat(succeededLog[ReportTraceAttributes.COMPUTATION_NAME_STRING])
        .isEqualTo(span.attributes.get(ReportTraceAttributes.COMPUTATION_NAME))
      assertThat(succeededLog[ReportTraceAttributes.DUCHY_ID_STRING])
        .isEqualTo(span.attributes.get(ReportTraceAttributes.DUCHY_ID))
    } finally {
      openTelemetry.close()
      GlobalOpenTelemetry.resetForTest()
      Instrumentation.resetForTest()
    }
  }

  @Test
  fun `computingPhase uses Confidential Space KMS client for CONFIDENTIAL_SPACE awsKmsParams`():
    Unit = runBlocking {
    writeRequisitionData()
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = listOf(REQUISITION_CONFIDENTIAL_SPACE),
    )

    whenever(mockProcessor.addFrequencyVector(any())).thenAnswer {}
    whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)

    val mill = createMill()
    mill.claimAndProcessWork()

    val finalToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
    verify(mockConfidentialSpaceToAwsKmsClientFactory).getKmsClient(any())
    verify(mockGcloudToAwsKmsClientFactory, never()).getKmsClient(any())
  }

  @Test
  fun `computingPhase reuses refreshable Confidential Space credentials across computations`():
    Unit = runBlocking {
    writeRequisitionData()
    whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
    val mill = createMill()

    for (localId in listOf(LOCAL_ID, LOCAL_ID + 1)) {
      fakeComputationDb.addComputation(
        localId,
        Stage.COMPUTING.toProtocolStage(),
        computationDetails = COMPUTATION_DETAILS,
        requisitions = listOf(REQUISITION_CONFIDENTIAL_SPACE),
      )

      mill.claimAndProcessWork()

      assertThat(fakeComputationDb[localId]!!.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)
      fakeComputationDb.deleteComputation(localId)
    }

    verify(mockConfidentialSpaceToAwsKmsClientFactory, times(1)).getKmsClient(any())
    verify(mockSystemComputations, times(2)).setComputationResult(any())
  }

  @Test
  fun `computingPhase keeps different Confidential Space audiences separate`(): Unit = runBlocking {
    writeRequisitionData()
    val otherAudienceRequisition =
      REQUISITION_2.copy {
        details =
          REQUISITION_CONFIDENTIAL_SPACE.details.copy {
            protocol =
              protocol.copy {
                trusTee =
                  trusTee.copy {
                    encryptedDekCiphertext = DEK_KEYSET_HANDLE_2.toEncryptedByteString(KEK_AEAD_2)
                    kmsKekUri = KEK_URI_2
                    awsKmsParams = awsKmsParams.copy { audience = "https://other.example.com" }
                  }
              }
          }
      }
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = listOf(REQUISITION_CONFIDENTIAL_SPACE, otherAudienceRequisition),
    )
    whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)

    createMill().claimAndProcessWork()

    assertThat(fakeComputationDb[LOCAL_ID]!!.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)
    val credentials = argumentCaptor<ConfidentialSpaceToAwsWifCredentials>()
    verify(mockConfidentialSpaceToAwsKmsClientFactory, times(2)).getKmsClient(credentials.capture())
    assertThat(credentials.allValues.map { it.audience })
      .containsExactly("https://example.com", "https://other.example.com")
  }

  @Test
  fun `computingPhase fails when requisition data is missing`(): Unit = runBlocking {
    // Data for REQUISITION_2 is deliberately omitted.
    requisitionStore.write(
      RequisitionBlobContext(GLOBAL_ID, REQUISITION_1.externalKey.externalRequisitionId),
      encryptWithStreamingAead(DEK_STREAMING_AEAD_1, RAW_DATA_1),
    )
    requisitionStore.write(
      RequisitionBlobContext(GLOBAL_ID, REQUISITION_3.externalKey.externalRequisitionId),
      RAW_DATA_3.toByteString(),
    )

    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS, // Includes the one with missing data
    )

    val mill = createMill()
    mill.claimAndProcessWork()

    val finalToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
    assertThat(finalToken.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.FAILED)

    verify(mockProcessor, times(1)).addFrequencyVector(any())
    verify(mockProcessor, never()).computeResult()
    verify(mockSystemComputations, never()).setComputationResult(any())
  }

  @Test
  fun `computingPhase fails when kmsClient creation fails`(): Unit = runBlocking {
    writeRequisitionData()
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )

    whenever(mockGcloudKmsClientFactory.getKmsClient(any<GCloudWifCredentials>())).thenAnswer {
      throw GeneralSecurityException("KMS client creation failed for test")
    }

    val mill = createMill()
    mill.claimAndProcessWork()

    val finalToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
    assertThat(finalToken.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.FAILED)

    verify(mockProcessor, never()).addFrequencyVector(any())
    verify(mockProcessor, never()).computeResult()
    verify(mockSystemComputations, never()).setComputationResult(any())
  }

  @Test
  fun `computingPhase fails when kek not found`(): Unit = runBlocking {
    writeRequisitionData()
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )

    val incompleteKmsClient = FakeKmsClient()
    incompleteKmsClient.setAead(KEK_URI_2, KEK_AEAD_2)
    whenever(mockGcloudKmsClientFactory.getKmsClient(any<GCloudWifCredentials>()))
      .thenReturn(incompleteKmsClient)

    val mill = createMill()
    mill.claimAndProcessWork()

    // The attempt fails and the computation is enqueued
    val finalToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
    assertThat(finalToken.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.FAILED)

    verify(mockProcessor, never()).addFrequencyVector(any())
    verify(mockProcessor, never()).computeResult()
    verify(mockSystemComputations, never()).setComputationResult(any())
  }

  @Test
  fun `computingPhase fails when kek not accessible`(): Unit = runBlocking {
    writeRequisitionData()
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )

    val inaccessibleKmsClient: KmsClient = mock()
    whenever(inaccessibleKmsClient.getAead(KEK_URI_1))
      .thenThrow(GeneralSecurityException("KMS permission denied"))
    whenever(mockGcloudKmsClientFactory.getKmsClient(any<GCloudWifCredentials>()))
      .thenReturn(inaccessibleKmsClient)

    val mill = createMill()
    mill.claimAndProcessWork()

    val finalToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
    assertThat(finalToken.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.FAILED)

    verify(mockProcessor, never()).addFrequencyVector(any())
    verify(mockProcessor, never()).computeResult()
    verify(mockSystemComputations, never()).setComputationResult(any())
  }

  @Test
  fun `computingPhase fails when Confidential Space KMS AEAD initialization fails`(): Unit =
    runBlocking {
      writeRequisitionData()
      fakeComputationDb.addComputation(
        LOCAL_ID,
        Stage.COMPUTING.toProtocolStage(),
        computationDetails = COMPUTATION_DETAILS,
        requisitions = listOf(REQUISITION_CONFIDENTIAL_SPACE),
      )
      val unavailableClient: KmsClient = mock()
      whenever(unavailableClient.getAead(KEK_URI_1))
        .thenThrow(GeneralSecurityException("Failed to initialize KMS AEAD"))
      whenever(mockConfidentialSpaceToAwsKmsClientFactory.getKmsClient(any()))
        .thenReturn(unavailableClient)

      createMill().claimAndProcessWork()

      val token = fakeComputationDb[LOCAL_ID]!!
      assertThat(token.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
      assertThat(token.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.FAILED)
      verify(mockComputationParticipants).failComputationParticipant(any())
      verify(mockProcessor, never()).addFrequencyVector(any())
      verify(mockProcessor, never()).computeResult()
      verify(mockSystemComputations, never()).setComputationResult(any())
    }

  @Test
  fun `computingPhase fails when encrypted_dek decryption fails`(): Unit = runBlocking {
    writeRequisitionData()
    val corruptedRequisition1 =
      REQUISITION_1.copy {
        details =
          details.copy {
            protocol =
              protocol.copy {
                trusTee =
                  trusTee.copy {
                    encryptedDekCiphertext = DEK_KEYSET_HANDLE_1.toEncryptedByteString(KEK_AEAD_2)
                  }
              }
          }
      }

    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = listOf(corruptedRequisition1, REQUISITION_2, REQUISITION_3),
    )

    val mill = createMill()
    mill.claimAndProcessWork()

    val finalToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
    assertThat(finalToken.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.FAILED)

    verify(mockProcessor, never()).addFrequencyVector(any())
    verify(mockProcessor, never()).computeResult()
    verify(mockSystemComputations, never()).setComputationResult(any())
  }

  @Test
  fun `computingPhase retries KMS HTTP 503 and completes`(): Unit = runBlocking {
    writeRequisitionData()
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )
    fakeKmsClient.setAead(
      KEK_URI_1,
      object : Aead by KEK_AEAD_1 {
        override fun decrypt(ciphertext: ByteArray, associatedData: ByteArray): ByteArray {
          throw GeneralSecurityException(
            "decryption failed",
            HttpResponseException.Builder(503, "Service Unavailable", HttpHeaders()).build(),
          )
        }
      },
    )
    val mill = createMill()

    mill.claimAndProcessWork()

    val retryToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(retryToken.computationStage).isEqualTo(Stage.COMPUTING.toProtocolStage())
    verify(mockComputationParticipants, never()).failComputationParticipant(any())
    verify(mockSystemComputations, never()).setComputationResult(any())

    fakeKmsClient.setAead(KEK_URI_1, KEK_AEAD_1)
    whenever(mockProcessor.computeResult()).thenReturn(MEASUREMENT_RESULT)
    // Make the enqueued retry immediately eligible without waiting for the backoff clock.
    computationDataClients.computationsClient.enqueueComputation(
      enqueueComputationRequest {
        token = retryToken
        delaySecond = 0
      }
    )
    mill.claimAndProcessWork()

    val completedToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(completedToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
    assertThat(completedToken.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.SUCCEEDED)
    verify(mockComputationParticipants, never()).failComputationParticipant(any())
    verify(mockSystemComputations).setComputationResult(any())
  }

  @Test
  fun `computingPhase retries temporary KMS client initialization failure`(): Unit = runBlocking {
    writeRequisitionData()
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )
    whenever(mockGcloudKmsClientFactory.getKmsClient(any())).thenAnswer {
      throw GeneralSecurityException(
        "Failed to create KMS client",
        HttpResponseException.Builder(503, "Service Unavailable", HttpHeaders()).build(),
      )
    }

    createMill().claimAndProcessWork()

    assertThat(fakeComputationDb[LOCAL_ID]!!.computationStage)
      .isEqualTo(Stage.COMPUTING.toProtocolStage())
    verify(mockComputationParticipants, never()).failComputationParticipant(any())
    verify(mockProcessor, never()).computeResult()
    verify(mockSystemComputations, never()).setComputationResult(any())
  }

  @Test
  fun `computingPhase fails for KMS errors without a retryable HTTP cause`(): Unit = runBlocking {
    writeRequisitionData()
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )

    val transientErrorKmsClient: KmsClient = mock()
    whenever(transientErrorKmsClient.getAead(KEK_URI_1))
      .thenThrow(GeneralSecurityException("KMS is temporarily unavailable"))
    whenever(mockGcloudKmsClientFactory.getKmsClient(any<GCloudWifCredentials>()))
      .thenReturn(transientErrorKmsClient)

    val mill = createMill()
    mill.claimAndProcessWork()

    val finalToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
    assertThat(finalToken.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.FAILED)

    verify(mockProcessor, never()).addFrequencyVector(any())
    verify(mockProcessor, never()).computeResult()
    verify(mockSystemComputations, never()).setComputationResult(any())
  }

  @Test
  fun `computingPhase fails when data decryption fails`(): Unit = runBlocking {
    writeRequisitionData()

    val incorrectlyEncryptedData = encryptWithStreamingAead(DEK_STREAMING_AEAD_2, RAW_DATA_1)
    requisitionStore.write(
      RequisitionBlobContext(GLOBAL_ID, REQUISITION_1.externalKey.externalRequisitionId),
      incorrectlyEncryptedData,
    )

    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )

    val mill = createMill()
    mill.claimAndProcessWork()

    val finalToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
    assertThat(finalToken.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.FAILED)

    verify(mockProcessor, never()).addFrequencyVector(any())
    verify(mockProcessor, never()).computeResult()
    verify(mockSystemComputations, never()).setComputationResult(any())
  }

  @Test
  fun `computingPhase fails when cryptor fails`(): Unit = runBlocking {
    writeRequisitionData()
    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = COMPUTATION_DETAILS,
      requisitions = REQUISITIONS,
    )

    whenever(mockProcessor.addFrequencyVector(any())).thenAnswer {}
    val spanExporter = InMemorySpanExporter.create()
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    val openTelemetry =
      OpenTelemetrySdk.builder()
        .setTracerProvider(
          SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        )
        .buildAndRegisterGlobal()
    whenever(mockProcessor.computeResult())
      .thenThrow(
        IllegalArgumentException(
          "Test cryptor failure during result computation",
          StatusException(Status.UNAVAILABLE),
        )
      )

    try {
      val mill = createMill()
      val lifecycleFields = captureReportTraceLifecycleFields { mill.claimAndProcessWork() }

      val finalToken = fakeComputationDb[LOCAL_ID]!!
      assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
      assertThat(finalToken.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.FAILED)

      verify(mockProcessor, times(REQUISITIONS.size)).addFrequencyVector(any())
      verify(mockProcessor, times(1)).computeResult()
      verify(mockSystemComputations, never()).setComputationResult(any())
      val span =
        spanExporter.finishedSpanItems.single { it.name == "duchy.mill.process_computation" }
      assertThat(span.attributes.get(ReportTraceAttributes.ERROR_TYPE))
        .isEqualTo("IllegalArgumentException")
      assertThat(span.attributes.get(ReportTraceAttributes.ERROR_CODE))
        .isEqualTo("grpc.UNAVAILABLE")
      assertThat(lifecycleFields)
        .containsExactly(
          expectedReportTraceLifecycleFields(
            outcome = "started",
            errorType = null,
            errorCode = null,
            errorRetryable = null,
          ),
          expectedReportTraceLifecycleFields(
            outcome = "failed",
            errorType = "IllegalArgumentException",
            errorCode = "grpc.UNAVAILABLE",
            errorRetryable = null,
          ),
          expectedReportTraceLifecycleFields(
            outcome = "permanent_failure",
            errorType = "IllegalArgumentException",
            errorCode = "grpc.UNAVAILABLE",
            errorRetryable = false,
          ),
        )
        .inOrder()
    } finally {
      openTelemetry.close()
      GlobalOpenTelemetry.resetForTest()
      Instrumentation.resetForTest()
    }
  }

  @Test
  fun `computingPhase cancellation does not fail computation or emit failure evidence`(): Unit =
    runBlocking {
      writeRequisitionData()
      fakeComputationDb.addComputation(
        LOCAL_ID,
        Stage.COMPUTING.toProtocolStage(),
        computationDetails = COMPUTATION_DETAILS,
        requisitions = REQUISITIONS,
      )
      whenever(mockProcessor.addFrequencyVector(any())).thenAnswer {}
      whenever(mockProcessor.computeResult()).thenThrow(CancellationException("mill is stopping"))
      val spanExporter = InMemorySpanExporter.create()
      GlobalOpenTelemetry.resetForTest()
      Instrumentation.resetForTest()
      val openTelemetry =
        OpenTelemetrySdk.builder()
          .setTracerProvider(
            SdkTracerProvider.builder()
              .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
              .build()
          )
          .buildAndRegisterGlobal()
      try {
        val mill = createMill()

        val lifecycleFields = captureReportTraceLifecycleFields {
          assertFailsWith<CancellationException> { mill.claimAndProcessWork() }
        }

        val finalToken = fakeComputationDb[LOCAL_ID]!!
        assertThat(finalToken.computationStage).isEqualTo(Stage.COMPUTING.toProtocolStage())
        assertThat(finalToken.computationDetails.endingState)
          .isNotEqualTo(ComputationDetails.CompletedReason.FAILED)
        verify(mockSystemComputations, never()).setComputationResult(any())
        val span =
          spanExporter.finishedSpanItems.single { it.name == "duchy.mill.process_computation" }
        assertThat(span.attributes.get(ReportTraceAttributes.OUTCOME)).isNull()
        assertThat(span.attributes.get(ReportTraceAttributes.ERROR_TYPE)).isNull()
        assertThat(span.attributes.get(ReportTraceAttributes.ERROR_CODE)).isNull()
        assertThat(lifecycleFields)
          .containsExactly(
            expectedReportTraceLifecycleFields(
              outcome = "started",
              errorType = null,
              errorCode = null,
              errorRetryable = null,
            )
          )
      } finally {
        openTelemetry.close()
        GlobalOpenTelemetry.resetForTest()
        Instrumentation.resetForTest()
      }
    }

  @Test
  fun `computingPhase fails when resultMinimumThresholds has zero minUsers`(): Unit = runBlocking {
    writeRequisitionData()
    val invalidParameters =
      TrusTeeKt.ComputationDetailsKt.parameters {
        maximumFrequency = 5
        reachDpParams = differentialPrivacyParams {
          epsilon = 1.1
          delta = 0.1
        }
        frequencyDpParams = differentialPrivacyParams {
          epsilon = 2.1
          delta = 0.1
        }
        noiseMechanism = NoiseMechanism.CONTINUOUS_GAUSSIAN
        resultMinimumThresholds =
          TrusTeeKt.ComputationDetailsKt.resultMinimumThresholds {
            minUsers = 0
            minImpressions = 1
          }
      }
    val invalidDetails = computationDetails {
      kingdomComputation =
        ComputationDetailsKt.kingdomComputationDetails {
          publicApiVersion = PUBLIC_API_VERSION
          measurementPublicKey = MEASUREMENT_ENCRYPTION_PUBLIC_KEY.toDuchyEncryptionPublicKey()
          measurementSpec = SERIALIZED_MEASUREMENT_SPEC
          participantCount = 1
        }
      trusTee =
        TrusTeeKt.computationDetails {
          role = RoleInComputation.AGGREGATOR
          type = TrusTeeDetails.Type.REACH_AND_FREQUENCY
          parameters = invalidParameters
        }
    }

    fakeComputationDb.addComputation(
      LOCAL_ID,
      Stage.COMPUTING.toProtocolStage(),
      computationDetails = invalidDetails,
      requisitions = REQUISITIONS,
    )

    val mill = createMill()
    mill.claimAndProcessWork()

    val finalToken = fakeComputationDb[LOCAL_ID]!!
    assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
    assertThat(finalToken.computationDetails.endingState)
      .isEqualTo(ComputationDetails.CompletedReason.FAILED)

    verify(mockProcessor, never()).addFrequencyVector(any())
    verify(mockProcessor, never()).computeResult()
    verify(mockSystemComputations, never()).setComputationResult(any())
  }

  @Test
  fun `computingPhase fails when resultMinimumThresholds has zero minImpressions`(): Unit =
    runBlocking {
      writeRequisitionData()
      val invalidParameters =
        TrusTeeKt.ComputationDetailsKt.parameters {
          maximumFrequency = 5
          reachDpParams = differentialPrivacyParams {
            epsilon = 1.1
            delta = 0.1
          }
          frequencyDpParams = differentialPrivacyParams {
            epsilon = 2.1
            delta = 0.1
          }
          noiseMechanism = NoiseMechanism.CONTINUOUS_GAUSSIAN
          resultMinimumThresholds =
            TrusTeeKt.ComputationDetailsKt.resultMinimumThresholds {
              minUsers = 1
              minImpressions = 0
            }
        }
      val invalidDetails = computationDetails {
        kingdomComputation =
          ComputationDetailsKt.kingdomComputationDetails {
            publicApiVersion = PUBLIC_API_VERSION
            measurementPublicKey = MEASUREMENT_ENCRYPTION_PUBLIC_KEY.toDuchyEncryptionPublicKey()
            measurementSpec = SERIALIZED_MEASUREMENT_SPEC
            participantCount = 1
          }
        trusTee =
          TrusTeeKt.computationDetails {
            role = RoleInComputation.AGGREGATOR
            type = TrusTeeDetails.Type.REACH_AND_FREQUENCY
            parameters = invalidParameters
          }
      }

      fakeComputationDb.addComputation(
        LOCAL_ID,
        Stage.COMPUTING.toProtocolStage(),
        computationDetails = invalidDetails,
        requisitions = REQUISITIONS,
      )

      val mill = createMill()
      mill.claimAndProcessWork()

      val finalToken = fakeComputationDb[LOCAL_ID]!!
      assertThat(finalToken.computationStage).isEqualTo(Stage.COMPLETE.toProtocolStage())
      assertThat(finalToken.computationDetails.endingState)
        .isEqualTo(ComputationDetails.CompletedReason.FAILED)

      verify(mockProcessor, never()).addFrequencyVector(any())
      verify(mockProcessor, never()).computeResult()
      verify(mockSystemComputations, never()).setComputationResult(any())
    }

  companion object {
    init {
      AeadConfig.register()
      StreamingAeadConfig.register()
    }

    private const val PUBLIC_API_VERSION = "v2alpha"
    private const val MILL_ID = "test-trustee-mill"
    private const val DUCHY_ID = "aggregator"
    private val ATTESTATION_TOKEN_PATH = Path("attestation/token/path")

    private const val LOCAL_ID = 1234L
    private const val GLOBAL_ID = LOCAL_ID.toString()
    private const val BASIC_REPORT_NAME = "measurementConsumers/123/basicReports/456"
    private const val REPORT_NAME = "measurementConsumers/123/reports/789"
    private const val METRIC_NAME = "measurementConsumers/123/metrics/012"
    private const val MEASUREMENT_NAME = "measurementConsumers/123/measurements/$GLOBAL_ID"

    private const val DUCHY_CERT_NAME = "cert 1"
    private val DUCHY_CERT_DER = TestData.FIXED_SERVER_CERT_DER_FILE.readBytes().toByteString()
    private val DUCHY_PRIVATE_KEY_DER =
      TestData.FIXED_SERVER_KEY_DER_FILE.readBytes().toByteString()
    private val MEASUREMENT_ENCRYPTION_PRIVATE_KEY = TinkPrivateKeyHandle.generateEcies()
    private val MEASUREMENT_ENCRYPTION_PUBLIC_KEY =
      MEASUREMENT_ENCRYPTION_PRIVATE_KEY.publicKey.toEncryptionPublicKey()
    private val DUCHY_SIGNING_CERT = readCertificate(DUCHY_CERT_DER)
    private val DUCHY_SIGNING_KEY =
      SigningKeyHandle(
        DUCHY_SIGNING_CERT,
        readPrivateKey(DUCHY_PRIVATE_KEY_DER, DUCHY_SIGNING_CERT.publicKey.algorithm),
      )

    private val TEST_REQUISITION_1 = TestRequisition("111") { SERIALIZED_MEASUREMENT_SPEC }
    private val TEST_REQUISITION_2 = TestRequisition("222") { SERIALIZED_MEASUREMENT_SPEC }
    private val TEST_REQUISITION_3 = TestRequisition("333") { SERIALIZED_MEASUREMENT_SPEC }

    private val MEASUREMENT_SPEC = measurementSpec {
      nonceHashes += TEST_REQUISITION_1.nonceHash
      nonceHashes += TEST_REQUISITION_2.nonceHash
      nonceHashes += TEST_REQUISITION_3.nonceHash
      reachAndFrequency = MeasurementSpec.ReachAndFrequency.getDefaultInstance()
      vidSamplingInterval = MeasurementSpecKt.vidSamplingInterval { width = 0.5f }
      reportingMetadata = reportingMetadata {
        basicReport = BASIC_REPORT_NAME
        report = REPORT_NAME
        metric = METRIC_NAME
      }
    }

    private val SERIALIZED_MEASUREMENT_SPEC: ByteString = MEASUREMENT_SPEC.toByteString()

    private val DEK_KEYSET_HANDLE_1 =
      KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM_HKDF_4KB"))
    private val DEK_KEYSET_HANDLE_2 =
      KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM_HKDF_4KB"))

    private val DEK_STREAMING_AEAD_1: StreamingAead =
      DEK_KEYSET_HANDLE_1.getPrimitive(StreamingAead::class.java)
    private val DEK_STREAMING_AEAD_2: StreamingAead =
      DEK_KEYSET_HANDLE_2.getPrimitive(StreamingAead::class.java)

    private val RAW_DATA_1 = byteArrayOf(1, 0, 1, 0, 1)
    private val RAW_DATA_2 = byteArrayOf(0, 1, 2, 0, 0)
    private val RAW_DATA_3 = byteArrayOf(2, 1, 0, 0, 0)

    private val MEASUREMENT_RESULT =
      ReachAndFrequencyResult(
        reach = 4,
        frequency = mapOf(0L to 0.2, 1L to 0.2, 2L to 0.2, 3L to 0.4, 4L to 0.2, 5L to 0.0),
        methodology = DeterministicMethodology,
      )

    private const val KEK_URI_1 = "fake-kms://kek_uri_1"
    private const val KEK_URI_2 = "fake-kms://kek_uri_2"
    private val KEK_KEYSET_HANDLE_1 = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    private val KEK_KEYSET_HANDLE_2 = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    private val KEK_AEAD_1: Aead = KEK_KEYSET_HANDLE_1.getPrimitive(Aead::class.java)
    private val KEK_AEAD_2: Aead = KEK_KEYSET_HANDLE_2.getPrimitive(Aead::class.java)

    /** Encrypt a dek KeysetHandle and convert into bytes. */
    private fun KeysetHandle.toEncryptedByteString(kekAead: Aead): ByteString {
      val outputStream = ByteArrayOutputStream()
      this.write(BinaryKeysetWriter.withOutputStream(outputStream), kekAead)
      return outputStream.toByteArray().toByteString()
    }

    private val REQUISITION_1 =
      TEST_REQUISITION_1.toRequisitionMetadata(Requisition.State.FULFILLED).copy {
        details =
          details.copy {
            protocol =
              RequisitionDetailsKt.requisitionProtocol {
                trusTee = requisitionTrusTee {
                  dataFormat = DataFormat.ENCRYPTED_FREQUENCY_VECTOR
                  encryptedDekCiphertext = DEK_KEYSET_HANDLE_1.toEncryptedByteString(KEK_AEAD_1)
                  kmsKekUri = KEK_URI_1
                  workloadIdentityProvider = "WIP_1"
                  impersonatedServiceAccount = "SA_1"
                }
              }
          }
        path = RequisitionBlobContext(GLOBAL_ID, externalKey.externalRequisitionId).blobKey
      }

    private val REQUISITION_2 =
      TEST_REQUISITION_2.toRequisitionMetadata(Requisition.State.FULFILLED).copy {
        details =
          details.copy {
            protocol =
              RequisitionDetailsKt.requisitionProtocol {
                trusTee = requisitionTrusTee {
                  dataFormat = DataFormat.ENCRYPTED_FREQUENCY_VECTOR
                  encryptedDekCiphertext = DEK_KEYSET_HANDLE_2.toEncryptedByteString(KEK_AEAD_2)
                  kmsKekUri = KEK_URI_2
                  workloadIdentityProvider = "WIP_2"
                  impersonatedServiceAccount = "SA_2"
                }
              }
          }
        path = RequisitionBlobContext(GLOBAL_ID, externalKey.externalRequisitionId).blobKey
      }

    private val REQUISITION_3 =
      TEST_REQUISITION_3.toRequisitionMetadata(Requisition.State.FULFILLED).copy {
        details =
          details.copy {
            protocol =
              RequisitionDetailsKt.requisitionProtocol {
                trusTee = requisitionTrusTee { dataFormat = DataFormat.FREQUENCY_VECTOR }
              }
          }
        path = RequisitionBlobContext(GLOBAL_ID, externalKey.externalRequisitionId).blobKey
      }

    private val REQUISITION_CONFIDENTIAL_SPACE =
      TEST_REQUISITION_1.toRequisitionMetadata(Requisition.State.FULFILLED).copy {
        details =
          details.copy {
            protocol =
              RequisitionDetailsKt.requisitionProtocol {
                trusTee = requisitionTrusTee {
                  dataFormat = DataFormat.ENCRYPTED_FREQUENCY_VECTOR
                  encryptedDekCiphertext = DEK_KEYSET_HANDLE_1.toEncryptedByteString(KEK_AEAD_1)
                  kmsKekUri = KEK_URI_1
                  awsKmsParams = requisitionAwsKmsParams {
                    roleArn = "arn:aws:iam::123456789012:role/my-role"
                    roleSession = "my-session"
                    region = "us-east-1"
                    audience = "https://example.com"
                    credentialSource = AwsKmsParams.CredentialSource.CONFIDENTIAL_SPACE
                  }
                }
              }
          }
        path = RequisitionBlobContext(GLOBAL_ID, externalKey.externalRequisitionId).blobKey
      }

    private val REQUISITIONS = listOf(REQUISITION_1, REQUISITION_2, REQUISITION_3)

    private val TRUSTEE_PARAMETERS =
      TrusTeeKt.ComputationDetailsKt.parameters {
        maximumFrequency = 5
        reachDpParams = differentialPrivacyParams {
          epsilon = 1.1
          delta = 0.1
        }
        frequencyDpParams = differentialPrivacyParams {
          epsilon = 2.1
          delta = 0.1
        }
        noiseMechanism = NoiseMechanism.CONTINUOUS_GAUSSIAN
        resultMinimumThresholds =
          TrusTeeKt.ComputationDetailsKt.resultMinimumThresholds {
            minUsers = 1
            minImpressions = 1
          }
      }

    private val COMPUTATION_DETAILS = computationDetails {
      kingdomComputation =
        ComputationDetailsKt.kingdomComputationDetails {
          publicApiVersion = PUBLIC_API_VERSION
          measurementPublicKey = MEASUREMENT_ENCRYPTION_PUBLIC_KEY.toDuchyEncryptionPublicKey()
          measurement = MEASUREMENT_NAME
          measurementSpec = SERIALIZED_MEASUREMENT_SPEC
          participantCount = 1
        }
      trusTee =
        TrusTeeKt.computationDetails {
          role = RoleInComputation.AGGREGATOR
          type = TrusTeeDetails.Type.REACH_AND_FREQUENCY
          parameters = TRUSTEE_PARAMETERS
        }
    }
  }
}
