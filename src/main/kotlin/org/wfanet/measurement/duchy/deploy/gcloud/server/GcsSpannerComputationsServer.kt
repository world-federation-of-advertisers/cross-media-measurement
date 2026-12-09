// Copyright 2020 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.duchy.deploy.gcloud.server

import io.grpc.ManagedChannel
import java.io.File
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.supervisorScope
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.commandLineMain
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.duchy.db.computation.ComputationProtocolStageDetails
import org.wfanet.measurement.duchy.db.computation.ComputationProtocolStages
import org.wfanet.measurement.duchy.db.computation.ComputationTypes
import org.wfanet.measurement.duchy.deploy.common.server.ComputationsServer
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation.ComputationMutations
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation.GcpSpannerComputationsDatabaseReader
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation.GcpSpannerComputationsDatabaseTransactor
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.continuationtoken.SpannerContinuationTokensService
import org.wfanet.measurement.gcloud.gcs.GcsFromFlags
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.gcloud.spanner.SpannerFlags
import org.wfanet.measurement.gcloud.spanner.usingSpanner
import org.wfanet.measurement.internal.duchy.config.ProtocolsSetupConfig
import org.wfanet.measurement.internal.duchy.config.RoleInComputation
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import picocli.CommandLine

/**
 * Implementation of [ComputationsServer] using Google Cloud Spanner and Google Cloud Storage (GCS).
 */
@CommandLine.Command(
  name = "GcsSpannerComputationsServer",
  description = ["Server daemon for ${ComputationsServer.SERVICE_NAME} service."],
  mixinStandardHelpOptions = true,
  showDefaultValues = true,
)
class GcsSpannerComputationsServer : ComputationsServer() {
  @CommandLine.Mixin private lateinit var spannerFlags: SpannerFlags
  @CommandLine.Mixin private lateinit var gcsFlags: GcsFromFlags.Flags

  @CommandLine.ArgGroup(exclusive = false, multiplicity = "0..1")
  private var trusteePublisher: PublisherFlags? = null

  override val protocolStageEnumHelper = ComputationProtocolStages
  override val computationProtocolStageDetails = ComputationProtocolStageDetails

  override fun run() = runBlocking {
    val channel = openWorkItemPublisherChannel()
    try {
      spannerFlags.usingSpanner { spanner ->
        val databaseClient = spanner.databaseClient
        val reader = GcpSpannerComputationsDatabaseReader(databaseClient, protocolStageEnumHelper)
        val storageClient = GcsStorageClient.fromFlags(GcsFromFlags(gcsFlags))
        withWorkItemPublisher(reader, channel) {
          run(
            reader,
            GcpSpannerComputationsDatabaseTransactor(
              databaseClient = databaseClient,
              computationMutations =
                ComputationMutations(
                  ComputationTypes,
                  protocolStageEnumHelper,
                  computationProtocolStageDetails,
                ),
              computationIdGenerator = IdGenerator.Default,
            ),
            SpannerContinuationTokensService(databaseClient, serviceDispatcher),
            storageClient,
          )
        }
      }
    } finally {
      channel?.shutdownNow()
    }
  }

  /** Stops the publisher before the Spanner connection that backs [reader] is closed. */
  internal suspend fun withWorkItemPublisher(
    reader: GcpSpannerComputationsDatabaseReader,
    channel: ManagedChannel?,
    serve: suspend () -> Unit,
  ) = supervisorScope {
    val publisher =
      channel?.let {
        val config = checkNotNull(trusteePublisher)
        launch(Dispatchers.IO) {
          TrusTeeStageWorkItemPublisher(
              reader,
              WorkItemsCoroutineStub(it),
              flags.duchy.duchyName,
              config.queue,
            )
            .run()
        }
      }
    try {
      serve()
    } finally {
      publisher?.cancelAndJoin()
    }
  }

  internal fun openWorkItemPublisherChannel(): ManagedChannel? {
    val config = trusteePublisher ?: return null
    val protocols =
      parseTextProto(config.protocolsSetupConfig, ProtocolsSetupConfig.getDefaultInstance())
    require(protocols.trusTee.role == RoleInComputation.AGGREGATOR) {
      "Only a TrusTEE aggregator can publish WorkItems"
    }
    require(config.queue.isNotBlank() && config.target.isNotBlank()) {
      "TrusTEE WorkItem queue and API target are required"
    }
    return buildMutualTlsChannel(
      config.target,
      SigningCerts.fromPemFiles(config.certFile, config.keyFile, config.certCollectionFile),
      hostName = config.certHost,
    )
  }

  private class PublisherFlags {
    @CommandLine.Option(names = ["--trustee-work-item-queue"], required = true)
    lateinit var queue: String

    @CommandLine.Option(names = ["--trustee-work-item-api-target"], required = true)
    lateinit var target: String

    @CommandLine.Option(names = ["--trustee-work-item-api-cert-host"]) var certHost: String? = null

    @CommandLine.Option(names = ["--trustee-work-item-tls-cert-file"], required = true)
    lateinit var certFile: File

    @CommandLine.Option(names = ["--trustee-work-item-tls-key-file"], required = true)
    lateinit var keyFile: File

    @CommandLine.Option(names = ["--trustee-work-item-cert-collection-file"], required = true)
    lateinit var certCollectionFile: File

    @CommandLine.Option(names = ["--protocols-setup-config"], required = true)
    lateinit var protocolsSetupConfig: File
  }
}

fun main(args: Array<String>) = commandLineMain(GcsSpannerComputationsServer(), args)
