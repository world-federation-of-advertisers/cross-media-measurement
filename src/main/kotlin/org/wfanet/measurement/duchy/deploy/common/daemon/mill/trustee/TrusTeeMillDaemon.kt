// Copyright 2024 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.duchy.deploy.common.daemon.mill.trustee

import com.google.protobuf.ByteString
import io.grpc.Channel
import io.grpc.Status
import io.grpc.StatusException
import java.time.Duration
import java.util.logging.Logger
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.crypto.readCertificate
import org.wfanet.measurement.common.crypto.readPrivateKey
import org.wfanet.measurement.common.crypto.tink.ConfidentialSpaceToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.GCloudToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.GCloudWifCredentials
import org.wfanet.measurement.common.crypto.tink.KmsClientFactory
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.grpc.withDefaultDeadline
import org.wfanet.measurement.common.grpc.withShutdownTimeout
import org.wfanet.measurement.common.identity.withDuchyId
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients
import org.wfanet.measurement.duchy.mill.Certificate
import org.wfanet.measurement.duchy.mill.MillBase
import org.wfanet.measurement.duchy.mill.MillWorkLoop
import org.wfanet.measurement.duchy.mill.trustee.TrusTeeMill
import org.wfanet.measurement.duchy.mill.trustee.TrusTeeWorkItemApplication
import org.wfanet.measurement.duchy.mill.trustee.processor.TrusTeeProcessorImpl
import org.wfanet.measurement.internal.duchy.ComputationStatsGrpcKt.ComputationStatsCoroutineStub
import org.wfanet.measurement.internal.duchy.ComputationsGrpcKt.ComputationsCoroutineStub
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub as SystemComputationLogEntriesCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationParticipantsGrpcKt.ComputationParticipantsCoroutineStub as SystemComputationParticipantsCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationsGrpcKt.ComputationsCoroutineStub as SystemComputationsCoroutineStub
import picocli.CommandLine

abstract class TrusTeeMillDaemon : Runnable {
  @CommandLine.Mixin
  protected lateinit var flags: TrusTeeMillFlags
    private set

  protected fun run(
    storageClient: StorageClient,
    gcloudKmsClientFactory: KmsClientFactory<GCloudWifCredentials>,
    gcloudToAwsKmsClientFactory: KmsClientFactory<GCloudToAwsWifCredentials>,
    confidentialSpaceToAwsKmsClientFactory: KmsClientFactory<ConfidentialSpaceToAwsWifCredentials>,
    createQueueSubscriber: () -> QueueSubscriber,
  ) {
    val duchyName = flags.duchy.duchyName

    val clientCerts =
      SigningCerts.fromPemFiles(
        certificateFile = flags.tlsFlags.certFile,
        privateKeyFile = flags.tlsFlags.privateKeyFile,
        trustedCertCollectionFile = flags.tlsFlags.certCollectionFile,
      )

    val computationsServiceChannel: Channel =
      buildMutualTlsChannel(
          flags.computationsServiceFlags.target,
          clientCerts,
          flags.computationsServiceFlags.certHost,
        )
        .withShutdownTimeout(flags.channelShutdownTimeout)
        .withDefaultDeadline(flags.computationsServiceFlags.defaultDeadlineDuration)
    val dataClients =
      ComputationDataClients(
        ComputationsCoroutineStub(computationsServiceChannel).withDuchyId(duchyName),
        storageClient,
      )

    val systemApiChannel =
      buildMutualTlsChannel(
          flags.systemApiFlags.target,
          clientCerts,
          flags.systemApiFlags.certHost,
          MillBase.SERVICE_CONFIG,
        )
        .withShutdownTimeout(flags.channelShutdownTimeout)

    val systemComputationsClient =
      SystemComputationsCoroutineStub(systemApiChannel).withDuchyId(duchyName)
    val systemComputationParticipantsClient =
      SystemComputationParticipantsCoroutineStub(systemApiChannel).withDuchyId(duchyName)
    val systemComputationLogEntriesClient =
      SystemComputationLogEntriesCoroutineStub(systemApiChannel).withDuchyId(duchyName)

    val computationStatsClient = ComputationStatsCoroutineStub(computationsServiceChannel)

    val csX509Certificate =
      flags.csCertificateDerFile.inputStream().use { input -> readCertificate(input) }
    val csCertificate = Certificate(flags.csCertificateName, csX509Certificate)
    // TODO(@renjiez): Read from a KMS-encrypted store instead.
    val csSigningKey =
      SigningKeyHandle(
        csX509Certificate,
        flags.csPrivateKeyDerFile.inputStream().use { input ->
          readPrivateKey(ByteString.readFrom(input), csX509Certificate.publicKey.algorithm)
        },
      )

    // This will be the name of the pod when deployed to Kubernetes. Note that the millId is
    // included in mill logs to help debugging.
    val millId = flags.millId

    val mill =
      TrusTeeMill(
        millId = millId,
        duchyId = flags.duchy.duchyName,
        signingKey = csSigningKey,
        consentSignalCert = csCertificate,
        dataClients = dataClients,
        systemComputationParticipantsClient = systemComputationParticipantsClient,
        systemComputationsClient = systemComputationsClient,
        systemComputationLogEntriesClient = systemComputationLogEntriesClient,
        computationStatsClient = computationStatsClient,
        workLockDuration = flags.workLockDuration,
        trusTeeProcessorFactory = TrusTeeProcessorImpl.Factory,
        gcloudKmsClientFactory = gcloudKmsClientFactory,
        gcloudToAwsKmsClientFactory = gcloudToAwsKmsClientFactory,
        confidentialSpaceToAwsKmsClientFactory = confidentialSpaceToAwsKmsClientFactory,
        attestationTokenPath = flags.attestationTokenFile.toPath(),
      )

    runBlocking {
      withContext(CoroutineName("Mill $millId")) {
        val queue = flags.workItems
        if (queue == null) {
          MillWorkLoop.run(flags.pollingInterval) { mill.claimAndProcessWork() }
        } else {
          val channel =
            buildMutualTlsChannel(
                queue.target,
                SigningCerts.fromPemFiles(queue.certFile, queue.keyFile, queue.certCollectionFile),
                queue.certHost,
              )
              .withShutdownTimeout(flags.channelShutdownTimeout)
          val workItemsChannel = channel.withDefaultDeadline(Duration.ofSeconds(10))
          val workItems = WorkItemsCoroutineStub(workItemsChannel)
          try {
            // A get of a fixed name cannot create work. A NOT_FOUND response still proves mTLS.
            try {
              workItems.getWorkItem(
                getWorkItemRequest { name = "workItems/trustee-worker-readiness" }
              )
            } catch (e: StatusException) {
              if (e.status.code != Status.Code.NOT_FOUND) throw e
            }
            logger.info("TrusTEE WorkItems API authentication verified")
            TrusTeeWorkItemApplication(
                queue.subscription,
                createQueueSubscriber(),
                workItems,
                WorkItemAttemptsCoroutineStub(workItemsChannel),
                mill,
                flags.workLockDuration,
                queue.maxRuntime,
                queue.stopGrace,
              )
              .use { it.run() }
          } finally {
            channel.shutdownNow()
          }
        }
      }
    }
  }

  private companion object {
    val logger: Logger = Logger.getLogger(TrusTeeMillDaemon::class.java.name)
  }
}
