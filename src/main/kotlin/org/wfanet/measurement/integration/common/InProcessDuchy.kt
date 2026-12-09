// Copyright 2021 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.integration.common

import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.KmsClient
import com.google.protobuf.ByteString
import io.grpc.CallOptions
import io.grpc.Channel
import io.grpc.ClientInterceptor
import io.grpc.MethodDescriptor
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.testing.GrpcCleanupRule
import java.nio.file.Paths
import java.security.cert.X509Certificate
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel as CoroutineChannel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import org.junit.rules.TestRule
import org.junit.runner.Description
import org.junit.runners.model.Statement
import org.wfanet.measurement.api.v2alpha.CertificatesGrpcKt
import org.wfanet.measurement.api.v2alpha.DuchyKey
import org.wfanet.measurement.api.v2alpha.testing.withMetadataPrincipalIdentities
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.crypto.readCertificate
import org.wfanet.measurement.common.crypto.readPrivateKey
import org.wfanet.measurement.common.crypto.tink.ConfidentialSpaceToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.GCloudToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.GCloudWifCredentials
import org.wfanet.measurement.common.crypto.tink.KmsClientFactory
import org.wfanet.measurement.common.crypto.tink.TinkKeyStorageProvider
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.withVerboseLogging
import org.wfanet.measurement.common.identity.testing.withMetadataDuchyIdentities
import org.wfanet.measurement.common.identity.withDuchyId
import org.wfanet.measurement.common.identity.withPrincipalName
import org.wfanet.measurement.common.testing.ProviderRule
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.common.throttler.MinimumIntervalThrottler
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients
import org.wfanet.measurement.duchy.deploy.common.service.DuchyDataServices
import org.wfanet.measurement.duchy.deploy.gcloud.server.TrusTeeStageWorkItemPublisher
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation.GcpSpannerComputationsDatabaseReader.ReadyTrusTeeStage
import org.wfanet.measurement.duchy.herald.ContinuationTokenManager
import org.wfanet.measurement.duchy.herald.Herald
import org.wfanet.measurement.duchy.mill.Certificate
import org.wfanet.measurement.duchy.mill.liquidlegionsv2.ReachFrequencyLiquidLegionsV2Mill
import org.wfanet.measurement.duchy.mill.liquidlegionsv2.ReachOnlyLiquidLegionsV2Mill
import org.wfanet.measurement.duchy.mill.liquidlegionsv2.crypto.JniLiquidLegionsV2Encryption
import org.wfanet.measurement.duchy.mill.liquidlegionsv2.crypto.JniReachOnlyLiquidLegionsV2Encryption
import org.wfanet.measurement.duchy.mill.shareshuffle.HonestMajorityShareShuffleMill
import org.wfanet.measurement.duchy.mill.shareshuffle.crypto.JniHonestMajorityShareShuffleCryptor
import org.wfanet.measurement.duchy.mill.trustee.TrusTeeMill
import org.wfanet.measurement.duchy.mill.trustee.TrusTeeWorkItemApplication
import org.wfanet.measurement.duchy.mill.trustee.processor.TrusTeeProcessorImpl
import org.wfanet.measurement.duchy.service.api.v2alpha.RequisitionFulfillmentService
import org.wfanet.measurement.duchy.service.internal.computationcontrol.AsyncComputationControlService
import org.wfanet.measurement.duchy.service.system.v1alpha.ComputationControlService
import org.wfanet.measurement.duchy.storage.RequisitionStore
import org.wfanet.measurement.duchy.storage.TinkKeyStore
import org.wfanet.measurement.internal.duchy.AsyncComputationControlGrpcKt.AsyncComputationControlCoroutineStub
import org.wfanet.measurement.internal.duchy.ComputationStatsGrpcKt.ComputationStatsCoroutineStub
import org.wfanet.measurement.internal.duchy.ComputationToken
import org.wfanet.measurement.internal.duchy.ComputationsGrpc
import org.wfanet.measurement.internal.duchy.ComputationsGrpcKt.ComputationsCoroutineStub
import org.wfanet.measurement.internal.duchy.ContinuationTokensGrpcKt.ContinuationTokensCoroutineStub
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams.Stage as WorkStage
import org.wfanet.measurement.internal.duchy.computationStage
import org.wfanet.measurement.internal.duchy.getComputationIdsRequest
import org.wfanet.measurement.internal.duchy.getComputationTokenRequest
import org.wfanet.measurement.internal.duchy.protocol.TrusTee
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.testing.InMemoryStorageClient
import org.wfanet.measurement.system.v1alpha.ComputationControlGrpcKt.ComputationControlCoroutineStub as SystemComputationControlCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub as SystemComputationLogEntriesCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationParticipantsGrpcKt.ComputationParticipantsCoroutineStub as SystemComputationParticipantsCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationsGrpcKt.ComputationsCoroutineStub as SystemComputationsCoroutineStub
import org.wfanet.measurement.system.v1alpha.RequisitionsGrpcKt.RequisitionsCoroutineStub as SystemRequisitionsCoroutineStub

/**
 * TestRule that starts and stops all Duchy gRPC services and daemons.
 *
 * @param externalDuchyId the external ID of this duchy
 * @param kingdomSystemApiChannel a gRPC channel to the Kingdom
 * @param duchyDependenciesRule provides the data services and storage client
 * @param verboseGrpcLogging whether to do verboseGrpcLogging
 */
class InProcessDuchy(
  val externalDuchyId: String,
  val kingdomSystemApiChannel: Channel,
  val kingdomPublicApiChannel: Channel,
  val duchyDependenciesRule:
    ProviderRule<(String, SystemComputationLogEntriesCoroutineStub) -> DuchyDependencies>,
  private val trustedCertificates: Map<ByteString, X509Certificate>,
  private val trusTeeKmsClient: KmsClient,
  val verboseGrpcLogging: Boolean = true,
  daemonContext: CoroutineContext = Dispatchers.Default,
  private val trusTeeQueue: (() -> TrusTeeQueue)? = null,
) : TestRule {
  data class DuchyDependencies(
    val duchyDataServices: DuchyDataServices,
    val storageClient: StorageClient,
  )

  private val daemonScope = CoroutineScope(daemonContext)
  private lateinit var heraldJob: Job
  private lateinit var millJob: Job

  private val duchyDependencies by lazy {
    duchyDependenciesRule.value(externalDuchyId, systemComputationLogEntriesClient)
  }

  private val systemComputationsClient by lazy {
    SystemComputationsCoroutineStub(kingdomSystemApiChannel).withDuchyId(externalDuchyId)
  }
  private val systemComputationLogEntriesClient by lazy {
    SystemComputationLogEntriesCoroutineStub(kingdomSystemApiChannel).withDuchyId(externalDuchyId)
  }
  private val systemComputationParticipantsClient by lazy {
    SystemComputationParticipantsCoroutineStub(kingdomSystemApiChannel).withDuchyId(externalDuchyId)
  }
  private val systemRequisitionsClient by lazy {
    SystemRequisitionsCoroutineStub(kingdomSystemApiChannel).withDuchyId(externalDuchyId)
  }
  private val certificateStub: CertificatesGrpcKt.CertificatesCoroutineStub by lazy {
    CertificatesGrpcKt.CertificatesCoroutineStub(kingdomPublicApiChannel)
      .withPrincipalName(DuchyKey(externalDuchyId).toName())
  }
  private val computationsClient by lazy { ComputationsCoroutineStub(computationsServer.channel) }
  private val computationStatsClient by lazy {
    ComputationStatsCoroutineStub(computationsServer.channel)
  }
  private val asyncComputationControlClient by lazy {
    AsyncComputationControlCoroutineStub(asyncComputationControlServer.channel)
  }
  private val continuationTokensClient by lazy {
    ContinuationTokensCoroutineStub(computationsServer.channel)
  }

  // TODO(@renjiez): Use real PrivateKeyStore when enabling HMSS.
  private val privateKeyStore by lazy {
    val keyUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val privateKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    val aead = privateKeyHandle.getPrimitive(Aead::class.java)
    val fakeKmsClient = FakeKmsClient().also { it.setAead(keyUri, aead) }
    TinkKeyStorageProvider(fakeKmsClient)
      .makeKmsPrivateKeyStore(TinkKeyStore(InMemoryStorageClient()), keyUri)
  }

  private val serviceDispatcher = Dispatchers.Default

  private val computationsServer =
    GrpcTestServerRule(logAllRequests = verboseGrpcLogging) {
      addService(duchyDependencies.duchyDataServices.computationsService)
      addService(duchyDependencies.duchyDataServices.computationStatsService)
      addService(duchyDependencies.duchyDataServices.continuationTokensService)
    }
  private val requisitionFulfillmentServer =
    GrpcTestServerRule(logAllRequests = verboseGrpcLogging) {
      addService(
        RequisitionFulfillmentService(
            externalDuchyId,
            systemRequisitionsClient,
            computationsClient,
            RequisitionStore(duchyDependencies.storageClient),
            serviceDispatcher,
          )
          .withMetadataPrincipalIdentities()
      )
    }
  private val asyncComputationControlServer =
    GrpcTestServerRule(logAllRequests = verboseGrpcLogging) {
      addService(
        AsyncComputationControlService(
          computationsClient,
          maxAdvanceAttempts = Int.MAX_VALUE,
          coroutineContext = serviceDispatcher,
        )
      )
    }

  private val computationControlServer =
    GrpcTestServerRule(
      computationControlChannelName(externalDuchyId),
      logAllRequests = verboseGrpcLogging,
    ) {
      addService(
        ComputationControlService(
            externalDuchyId,
            computationsClient,
            asyncComputationControlClient,
            duchyDependencies.storageClient,
            serviceDispatcher,
          )
          .withMetadataDuchyIdentities()
      )
    }

  private val computationDataClients by lazy {
    ComputationDataClients(
      ComputationsCoroutineStub(computationsServer.channel),
      duchyDependencies.storageClient,
    )
  }

  private val observedTrusTeePolls = AtomicInteger()
  val trusTeePollingClaims: Int
    get() = observedTrusTeePolls.get()

  private val trusTeeComputationDataClients by lazy {
    val claimed =
      computationsClient.withInterceptors(
        object : ClientInterceptor {
          override fun <RequestT, ResponseT> interceptCall(
            method: MethodDescriptor<RequestT, ResponseT>,
            callOptions: CallOptions,
            next: Channel,
          ): io.grpc.ClientCall<RequestT, ResponseT> {
            if (method.fullMethodName == ComputationsGrpc.getClaimWorkMethod().fullMethodName) {
              observedTrusTeePolls.incrementAndGet()
            }
            return next.newCall(method, callOptions)
          }
        }
      )
    ComputationDataClients(claimed, duchyDependencies.storageClient)
  }

  fun startHerald() {
    heraldJob =
      daemonScope.launch(
        CoroutineName("$externalDuchyId Herald") +
          CoroutineExceptionHandler { _, e ->
            logger.log(Level.SEVERE, e) { "Error in $externalDuchyId Herald" }
          }
      ) {
        val protocolsSetupConfig =
          when (externalDuchyId) {
            AGGREGATOR_NAME -> AGGREGATOR_PROTOCOLS_SETUP_CONFIG
            WORKER1_NAME -> WORKER1_PROTOCOLS_SETUP_CONFIG
            WORKER2_NAME -> WORKER2_PROTOCOLS_SETUP_CONFIG
            else -> error("Protocol setup config for duchy $externalDuchyId not found.")
          }
        val herald =
          Herald(
            heraldId = "$externalDuchyId Herald",
            duchyId = externalDuchyId,
            internalComputationsClient = computationsClient,
            systemComputationsClient = systemComputationsClient,
            systemComputationParticipantClient = systemComputationParticipantsClient,
            privateKeyStore = privateKeyStore,
            continuationTokenManager = ContinuationTokenManager(continuationTokensClient),
            protocolsSetupConfig = protocolsSetupConfig,
            clock = Clock.systemUTC(),
          )
        herald.continuallySyncStatuses()
      }
  }

  suspend fun stopHerald() {
    if (this::heraldJob.isInitialized) {
      heraldJob.cancel("Stopping Herald")
      heraldJob.join()
    }
  }

  fun startMill(duchyCertMap: Map<String, String>) {
    val consentSignal509Cert =
      readCertificate(loadTestCertDerFile("${externalDuchyId}_cs_cert.der"))
    val signingPrivateKey =
      readPrivateKey(
        loadTestCertDerFile("${externalDuchyId}_cs_private.der"),
        consentSignal509Cert.publicKey.algorithm,
      )
    millJob =
      daemonScope.launch(CoroutineName("$externalDuchyId Mill")) {
        val signingKey = SigningKeyHandle(consentSignal509Cert, signingPrivateKey)
        val workerStubs =
          ALL_DUCHY_NAMES.minus(externalDuchyId).associateWith {
            val channel = computationControlChannel(it)
            SystemComputationControlCoroutineStub(channel).withDuchyId(externalDuchyId)
          }
        val protocolsSetupConfig =
          when (externalDuchyId) {
            AGGREGATOR_NAME -> AGGREGATOR_PROTOCOLS_SETUP_CONFIG
            WORKER1_NAME -> WORKER1_PROTOCOLS_SETUP_CONFIG
            WORKER2_NAME -> WORKER2_PROTOCOLS_SETUP_CONFIG
            else -> error("Protocol setup config for duchy $externalDuchyId not found.")
          }
        val reachFrequencyLiquidLegionsV2Mill =
          ReachFrequencyLiquidLegionsV2Mill(
            millId = "$externalDuchyId liquidLegionsV2 Mill",
            duchyId = externalDuchyId,
            signingKey = signingKey,
            consentSignalCert =
              Certificate(duchyCertMap.getValue(externalDuchyId), consentSignal509Cert),
            trustedCertificates = trustedCertificates,
            dataClients = computationDataClients,
            systemComputationParticipantsClient = systemComputationParticipantsClient,
            systemComputationsClient = systemComputationsClient,
            systemComputationLogEntriesClient = systemComputationLogEntriesClient,
            computationStatsClient = computationStatsClient,
            workerStubs = workerStubs,
            cryptoWorker = JniLiquidLegionsV2Encryption(),
            workLockDuration = Duration.ofSeconds(1),
            parallelism = DUCHY_MILL_PARALLELISM,
          )
        val reachOnlyLiquidLegionsV2Mill =
          ReachOnlyLiquidLegionsV2Mill(
            millId = "$externalDuchyId liquidLegionsV2 Mill",
            duchyId = externalDuchyId,
            signingKey = signingKey,
            consentSignalCert =
              Certificate(duchyCertMap.getValue(externalDuchyId), consentSignal509Cert),
            trustedCertificates = trustedCertificates,
            dataClients = computationDataClients,
            systemComputationParticipantsClient = systemComputationParticipantsClient,
            systemComputationsClient = systemComputationsClient,
            systemComputationLogEntriesClient = systemComputationLogEntriesClient,
            computationStatsClient = computationStatsClient,
            workerStubs = workerStubs,
            cryptoWorker = JniReachOnlyLiquidLegionsV2Encryption(),
            workLockDuration = Duration.ofSeconds(1),
            parallelism = DUCHY_MILL_PARALLELISM,
          )
        val honestMajorityShareShuffleMill =
          HonestMajorityShareShuffleMill(
            millId = "$externalDuchyId honestMajorityShareShuffle Mill",
            duchyId = externalDuchyId,
            signingKey = signingKey,
            consentSignalCert =
              Certificate(duchyCertMap.getValue(externalDuchyId), consentSignal509Cert),
            trustedCertificates = trustedCertificates,
            dataClients = computationDataClients,
            systemComputationParticipantsClient = systemComputationParticipantsClient,
            systemComputationsClient = systemComputationsClient,
            systemComputationLogEntriesClient = systemComputationLogEntriesClient,
            computationStatsClient = computationStatsClient,
            certificateClient = certificateStub,
            workerStubs = workerStubs,
            cryptoWorker = JniHonestMajorityShareShuffleCryptor(),
            protocolSetupConfig = protocolsSetupConfig.honestMajorityShareShuffle,
            workLockDuration = Duration.ofSeconds(1),
            privateKeyStore = privateKeyStore,
          )
        val gcloudKmsClientFactory =
          object : KmsClientFactory<GCloudWifCredentials> {
            override fun getKmsClient(config: GCloudWifCredentials): KmsClient = trusTeeKmsClient
          }
        val gcloudToAwsKmsClientFactory =
          object : KmsClientFactory<GCloudToAwsWifCredentials> {
            override fun getKmsClient(config: GCloudToAwsWifCredentials): KmsClient =
              trusTeeKmsClient
          }
        val confidentialSpaceToAwsKmsClientFactory =
          object : KmsClientFactory<ConfidentialSpaceToAwsWifCredentials> {
            override fun getKmsClient(config: ConfidentialSpaceToAwsWifCredentials): KmsClient =
              trusTeeKmsClient
          }
        val trusTeeMill =
          TrusTeeMill(
            millId = "$externalDuchyId trusTeeMill",
            duchyId = externalDuchyId,
            signingKey = signingKey,
            consentSignalCert =
              Certificate(duchyCertMap.getValue(externalDuchyId), consentSignal509Cert),
            dataClients =
              if (trusTeeQueue == null) computationDataClients else trusTeeComputationDataClients,
            systemComputationParticipantsClient = systemComputationParticipantsClient,
            systemComputationsClient = systemComputationsClient,
            systemComputationLogEntriesClient = systemComputationLogEntriesClient,
            computationStatsClient = computationStatsClient,
            workLockDuration = Duration.ofMinutes(5),
            trusTeeProcessorFactory = TrusTeeProcessorImpl,
            gcloudKmsClientFactory = gcloudKmsClientFactory,
            gcloudToAwsKmsClientFactory = gcloudToAwsKmsClientFactory,
            confidentialSpaceToAwsKmsClientFactory = confidentialSpaceToAwsKmsClientFactory,
            attestationTokenPath = Paths.get("/dev/null"),
          )
        val queue = trusTeeQueue?.invoke()
        if (queue != null) {
          launch {
            val publisher =
              TrusTeeStageWorkItemPublisher(
                readReadyPage = ::readyTrusTeeStages,
                readRunnableStage = { id -> readTrusTeeToken(id)?.let(::workStage) },
                workItems = queue.workItems,
                duchyId = externalDuchyId,
                queue = queue.topic,
              )
            while (true) {
              publisher.reconcilePage()
              trusTeePublisherTicks.trySend(Unit)
              delay(1_000)
            }
          }
          launch {
            TrusTeeWorkItemApplication(
                subscriptionId = queue.subscription,
                queueSubscriber = queue.subscriber,
                workItems = queue.workItems,
                workItemAttempts = queue.attempts,
                mill = trusTeeMill,
                lockDuration = Duration.ofMinutes(10),
                maxAttemptRuntime = Duration.ofMinutes(3),
                attemptStopGracePeriod = Duration.ofSeconds(15),
              )
              .use { it.run() }
          }
        }
        val throttler = MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofSeconds(1))
        throttler.loopOnReady {
          reachFrequencyLiquidLegionsV2Mill.claimAndProcessWork()
          reachOnlyLiquidLegionsV2Mill.claimAndProcessWork()
          honestMajorityShareShuffleMill.claimAndProcessWork()
          if (queue == null) trusTeeMill.claimAndProcessWork()
        }
      }
  }

  // The integration fixture reuses GetComputationIds. The production index and cursor are tested
  // directly by GcpSpannerComputationsDatabaseReaderTest.
  private suspend fun readyTrusTeeStages(
    cutoff: Instant,
    after: ReadyTrusTeeStage?,
    limit: Int,
  ): List<ReadyTrusTeeStage> {
    val ids =
      computationsClient
        .getComputationIds(
          getComputationIdsRequest {
            stages += computationStage { trusTee = TrusTee.Stage.INITIALIZED }
            stages += computationStage { trusTee = TrusTee.Stage.COMPUTING }
          }
        )
        .globalIdsList
    return ids
      .filter { after == null || it > after.globalComputationId }
      .sorted()
      .mapNotNull { id ->
        val token = readTrusTeeToken(id) ?: return@mapNotNull null
        val workStage = workStage(token) ?: return@mapNotNull null
        val lock = token.lockExpirationTime
        if (
          !token.hasLockExpirationTime() ||
            Instant.ofEpochSecond(lock.seconds, lock.nanos.toLong()) > cutoff
        ) {
          return@mapNotNull null
        }
        // This fixture's order is by global ID; equal timestamp keys keep its cursor consistent.
        ReadyTrusTeeStage(id, workStage, Instant.EPOCH, Instant.EPOCH, token.localComputationId)
      }
      .take(limit)
  }

  private val trusTeePublisherTicks = CoroutineChannel<Unit>(CoroutineChannel.CONFLATED)

  suspend fun awaitTrusTeeReconciliation() {
    withTimeout(30_000) {
      trusTeePublisherTicks.tryReceive()
      repeat(2) { trusTeePublisherTicks.receive() }
    }
  }

  suspend fun awaitPartialTrusTeeFulfillment(id: String) =
    withTimeout(30_000) {
      fun hasPartialFulfillment(token: ComputationToken?): Boolean =
        token != null &&
          token.computationStage.trusTee == TrusTee.Stage.WAIT_TO_START &&
          token.requisitionsList.any { it.path.isNotEmpty() } &&
          token.requisitionsList.count { it.path.isEmpty() } == 1

      var token = readTrusTeeToken(id)
      while (!hasPartialFulfillment(token)) {
        delay(100)
        token = readTrusTeeToken(id)
      }
    }

  private suspend fun readTrusTeeToken(id: String): ComputationToken? {
    return try {
      computationsClient
        .getComputationToken(getComputationTokenRequest { globalComputationId = id })
        .token
    } catch (e: StatusException) {
      if (e.status.code != Status.Code.NOT_FOUND) throw e
      null
    }
  }

  private fun workStage(token: ComputationToken): WorkStage? =
    when (token.computationStage.trusTee) {
      TrusTee.Stage.INITIALIZED -> WorkStage.INITIALIZED
      TrusTee.Stage.COMPUTING -> WorkStage.COMPUTING
      else -> null
    }

  data class TrusTeeQueue(
    val topic: String,
    val subscription: String,
    val subscriber: QueueSubscriber,
    val workItems: WorkItemsCoroutineStub,
    val attempts: WorkItemAttemptsCoroutineStub,
  )

  suspend fun stopMill() {
    if (this::millJob.isInitialized) {
      millJob.cancel("Stopping Mill")
      millJob.join()
    }
  }

  private val channelCloserRule = GrpcCleanupRule()

  private fun computationControlChannelName(duchyName: String) =
    "duchy-computation-control-$duchyName"

  private fun computationControlChannel(duchyName: String): Channel {
    val channel = InProcessChannelBuilder.forName(computationControlChannelName(duchyName)).build()
    return channelCloserRule.register(channel).withVerboseLogging(verboseGrpcLogging)
  }

  /** Provides a gRPC channel to the duchy's public API. */
  val publicApiChannel: Channel
    get() = requisitionFulfillmentServer.channel

  override fun apply(statement: Statement, description: Description) =
    object : Statement() {
      override fun evaluate() {
        val combinedRule =
          chainRulesSequentially(
            computationsServer,
            requisitionFulfillmentServer,
            asyncComputationControlServer,
            computationControlServer,
            channelCloserRule,
          )
        combinedRule.apply(statement, description).evaluate()
        daemonScope.cancel()
      }
    }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
  }
}
