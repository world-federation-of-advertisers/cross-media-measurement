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

package org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation

import com.google.cloud.spanner.DatabaseId
import com.google.cloud.spanner.connection.SpannerPool
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.kotlin.toByteStringUtf8
import io.grpc.netty.NettyServerBuilder
import java.io.File
import java.nio.file.Paths
import java.sql.DriverManager
import java.time.Instant
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.crypto.testing.TestData
import org.wfanet.measurement.common.db.liquibase.Liquibase
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.toServerTlsContext
import org.wfanet.measurement.duchy.db.computation.ComputationProtocolStageDetails
import org.wfanet.measurement.duchy.db.computation.ComputationProtocolStages
import org.wfanet.measurement.duchy.db.computation.ComputationTypes
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.duchy.service.internal.computations.newEmptyOutputBlobMetadata
import org.wfanet.measurement.duchy.service.internal.computations.newInputBlobMetadata
import org.wfanet.measurement.duchy.service.internal.computations.newOutputBlobMetadata
import org.wfanet.measurement.duchy.toProtocolStage
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.buildSpanner
import org.wfanet.measurement.gcloud.spanner.getAsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulator
import org.wfanet.measurement.gcloud.spanner.testing.UsingSpannerEmulator
import org.wfanet.measurement.internal.duchy.ComputationBlobDependency
import org.wfanet.measurement.internal.duchy.ComputationDetails
import org.wfanet.measurement.internal.duchy.ComputationStage
import org.wfanet.measurement.internal.duchy.ComputationToken
import org.wfanet.measurement.internal.duchy.ComputationTypeEnum.ComputationType
import org.wfanet.measurement.internal.duchy.RequisitionDetails
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams.Stage as WorkStage
import org.wfanet.measurement.internal.duchy.computationDetails
import org.wfanet.measurement.internal.duchy.config.RoleInComputation
import org.wfanet.measurement.internal.duchy.externalRequisitionKey
import org.wfanet.measurement.internal.duchy.protocol.LiquidLegionsSketchAggregationV2.Stage
import org.wfanet.measurement.internal.duchy.protocol.TrusTee.Stage as TrusTeeStage
import org.wfanet.measurement.internal.duchy.protocol.TrusTeeKt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.EnsureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineImplBase

@RunWith(JUnit4::class)
class GcpSpannerComputationsDatabaseReaderTest :
  UsingSpannerEmulator(Schemata.DUCHY_CHANGELOG_PATH) {

  companion object {
    val DETAILS_WHEN_NON_AGGREGATOR: ComputationDetails =
      ComputationDetails.newBuilder()
        .apply { liquidLegionsV2Builder.apply { role = RoleInComputation.NON_AGGREGATOR } }
        .build()
    val DETAILS_WHEN_AGGREGATOR: ComputationDetails =
      ComputationDetails.newBuilder()
        .apply {
          liquidLegionsV2Builder.apply {
            role = RoleInComputation.AGGREGATOR
            addParticipantBuilder().apply { duchyId = "non_aggregator_1" }
            addParticipantBuilder().apply { duchyId = "non_aggregator_2" }
            addParticipantBuilder().apply { duchyId = "aggregator" }
          }
        }
        .build()
  }

  @get:Rule val temporaryFolder = TemporaryFolder()

  private val computationMutations =
    ComputationMutations(
      ComputationTypes,
      ComputationProtocolStages,
      ComputationProtocolStageDetails,
    )

  private lateinit var liquidLegionsSketchAggregationSpannerReader:
    GcpSpannerComputationsDatabaseReader

  @Before
  fun initDatabase() {
    liquidLegionsSketchAggregationSpannerReader =
      GcpSpannerComputationsDatabaseReader(databaseClient, ComputationProtocolStages)
  }

  @Test
  fun `ready TrusTEE pages include only runnable rows and advance across ties`() = runBlocking {
    val cutoff = Instant.parse("2026-01-01T00:00:00Z")
    val readyTime = cutoff.minusSeconds(1)
    databaseClient.write(
      listOf(
        trusteeRow(3, TrusTeeStage.COMPUTING.toProtocolStage(), cutoff, readyTime),
        trusteeRow(2, TrusTeeStage.INITIALIZED.toProtocolStage(), cutoff, readyTime),
        trusteeRow(1, TrusTeeStage.COMPUTING.toProtocolStage(), cutoff, readyTime),
        trusteeRow(4, TrusTeeStage.INITIALIZED.toProtocolStage(), cutoff, cutoff),
        trusteeRow(5, TrusTeeStage.COMPUTING.toProtocolStage(), readyTime, readyTime),
        trusteeRow(
          6,
          TrusTeeStage.INITIALIZED.toProtocolStage(),
          cutoff.plusSeconds(10),
          readyTime,
        ),
        trusteeRow(
          7,
          TrusTeeStage.COMPUTING.toProtocolStage(),
          cutoff.plusSeconds(1),
          readyTime,
          "worker",
        ),
        trusteeRow(8, TrusTeeStage.WAIT_TO_START.toProtocolStage(), cutoff, readyTime),
        trusteeRow(9, TrusTeeStage.COMPLETE.toProtocolStage(), null, readyTime),
        trusteeRow(11, TrusTeeStage.COMPLETE.toProtocolStage(), cutoff, readyTime),
        trusteeRow(
          10,
          Stage.INITIALIZATION_PHASE.toProtocolStage(),
          cutoff,
          readyTime,
          protocol = ComputationType.LIQUID_LEGIONS_SKETCH_AGGREGATION_V2,
        ),
      )
    )
    val reader = liquidLegionsSketchAggregationSpannerReader

    for (limit in listOf(0, 1_001)) {
      kotlin.test.assertFailsWith<IllegalArgumentException> {
        reader.readReadyTrusTeeStages(cutoff, after = null, limit = limit)
      }
    }
    val earliest = reader.readReadyTrusTeeStages(cutoff, after = null, limit = 1).single()
    assertThat(earliest.computationId).isEqualTo(5L)
    assertThat(
        reader.readReadyTrusTeeStages(cutoff, after = earliest, limit = 1).single().computationId
      )
      .isEqualTo(1L)
    val first = reader.readReadyTrusTeeStages(cutoff, after = null, limit = 2)
    val second = reader.readReadyTrusTeeStages(cutoff, after = first.last(), limit = 2)
    val third = reader.readReadyTrusTeeStages(cutoff, after = second.last(), limit = 2)

    assertThat((first + second + third).map { it.computationId })
      .containsExactly(5L, 1L, 2L, 3L, 4L)
      .inOrder()
    assertThat(reader.readRunnableTrusTeeStage("2")).isEqualTo(WorkStage.INITIALIZED)
    assertThat(reader.readRunnableTrusTeeStage("1")).isEqualTo(WorkStage.COMPUTING)
    assertThat(reader.readRunnableTrusTeeStage("8")).isNull()
    assertThat(reader.readRunnableTrusTeeStage("9")).isNull()
    assertThat(reader.readRunnableTrusTeeStage("10")).isNull()
    assertThat(reader.readRunnableTrusTeeStage("missing")).isNull()
  }

  private fun trusteeRow(
    id: Long,
    stage: ComputationStage,
    expiration: Instant?,
    updated: Instant,
    owner: String = WRITE_NULL_STRING,
    protocol: ComputationType = ComputationType.TRUS_TEE,
  ) =
    computationMutations.insertComputation(
      localId = id,
      creationTime = updated.toGcloudTimestamp(),
      updateTime = updated.toGcloudTimestamp(),
      globalId = id.toString(),
      protocol = protocol,
      stage = stage,
      lockOwner = owner,
      lockExpirationTime = expiration?.toGcloudTimestamp() ?: WRITE_NULL_TIMESTAMP,
      details =
        if (protocol == ComputationType.TRUS_TEE) {
          computationDetails {
            trusTee = TrusTeeKt.computationDetails { role = RoleInComputation.AGGREGATOR }
          }
        } else DETAILS_WHEN_AGGREGATOR,
    )

  @Test
  fun `real server publishes existing ready work only when opted in`() = runBlocking {
    val queue = "trus-tee-v1-queue"
    val cert = TestData.FIXED_SERVER_CERT_PEM_FILE
    val key = TestData.FIXED_SERVER_KEY_FILE
    val roots = TestData.FIXED_CA_CERT_PEM_FILE
    val submitted = CompletableDeferred<EnsureWorkItemRequest>()
    val peer =
      NettyServerBuilder.forPort(0)
        .sslContext(SigningCerts.fromPemFiles(cert, key, roots).toServerTlsContext())
        .addService(
          object : WorkItemsCoroutineImplBase() {
            override suspend fun ensureWorkItem(request: EnsureWorkItemRequest): WorkItem {
              submitted.complete(request)
              return request.workItem
                .toBuilder()
                .setName("workItems/${request.workItemId}")
                .setState(WorkItem.State.QUEUED)
                .build()
            }
          }
        )
        .build()
        .start()
    try {
      SpannerEmulator().use { emulator ->
        val host = emulator.start()
        val project = "test-project"
        val instance = "test-instance"
        val database = "trustee-cli"
        val jdbc = SpannerEmulator.buildJdbcConnectionString(host, project, instance, database)
        try {
          DriverManager.getConnection(jdbc).use {
            Liquibase.update(it, Schemata.DUCHY_CHANGELOG_PATH)
          }
        } finally {
          SpannerPool.closeSpannerPool()
        }
        buildSpanner(project, host).use { spanner ->
          val db = spanner.getAsyncDatabaseClient(DatabaseId.of(project, instance, database))
          val mutations =
            ComputationMutations(
              ComputationTypes,
              ComputationProtocolStages,
              ComputationProtocolStageDetails,
            )
          val time = Instant.now().minusSeconds(1).toGcloudTimestamp()
          db.write(
            listOf(
              mutations.insertComputation(
                localId = 1L,
                creationTime = time,
                updateTime = time,
                globalId = "seeded-backlog",
                protocol = ComputationType.TRUS_TEE,
                stage = TrusTeeStage.INITIALIZED.toProtocolStage(),
                lockExpirationTime = time,
                details =
                  computationDetails {
                    trusTee = TrusTeeKt.computationDetails { role = RoleInComputation.AGGREGATOR }
                  },
              )
            )
          )
        }
        val legacyFlags =
          arrayOf(
            "--duchy-name=aggregator",
            "--tls-cert-file=$cert",
            "--tls-key-file=$key",
            "--cert-collection-file=$roots",
            "--kingdom-system-api-target=localhost:1",
            "--port=0",
            "--health-port=0",
            "--spanner-project=$project",
            "--spanner-instance=$instance",
            "--spanner-database=$database",
            "--spanner-emulator-host=$host",
            "--google-cloud-storage-project=$project",
            "--google-cloud-storage-bucket=unused-by-this-test",
          )
        val dummyAdc =
          temporaryFolder.newFile().apply {
            // GCS is constructed on startup but this test never makes a GCS RPC.
            writeText(
              """{"type":"authorized_user","client_id":"test","client_secret":"test","refresh_token":"test"}"""
            )
          }
        withRunningCli("polling", dummyAdc, legacyFlags) {
          assertThat(withTimeoutOrNull(1_000) { submitted.await() }).isNull()
        }
        val config = temporaryFolder.newFile().apply { writeText("trus_tee { role: AGGREGATOR }") }
        val publisherFlags =
          arrayOf(
            "--trustee-work-item-queue=$queue",
            "--trustee-work-item-api-target=localhost:${peer.port}",
            "--trustee-work-item-api-cert-host=localhost",
            "--trustee-work-item-tls-cert-file=$cert",
            "--trustee-work-item-tls-key-file=$key",
            "--trustee-work-item-cert-collection-file=$roots",
            "--protocols-setup-config=$config",
          )
        withRunningCli("queued", dummyAdc, legacyFlags + publisherFlags) {
          val request = withTimeout(15_000) { submitted.await() }
          assertThat(request.workItem.queue).isEqualTo(queue)
          assertThat(request.workItemId).matches("trustee-[0-9a-f]{48}")
          val route =
            request.workItem.workItemParams
              .unpack(WorkItem.WorkItemParams::class.java)
              .appParams
              .unpack(TrusTeeStageWorkItemParams::class.java)
          assertThat(route.globalComputationId).isEqualTo("seeded-backlog")
          assertThat(route.stage).isEqualTo(WorkStage.INITIALIZED)
        }
      }
    } finally {
      peer.shutdownNow()
      peer.awaitTermination(5, TimeUnit.SECONDS)
    }
    Unit
  }

  private suspend fun withRunningCli(
    mode: String,
    adc: File,
    args: Array<String>,
    checkRunning: suspend () -> Unit,
  ) {
    val path =
      "src/main/kotlin/org/wfanet/measurement/duchy/deploy/gcloud/server/GcsSpannerComputationServer"
    val cli = checkNotNull(Runfiles.preload().unmapped().getRuntimePath(Paths.get("_main", path)))
    val log = temporaryFolder.newFile("$mode.log")
    val process =
      ProcessBuilder(cli.toString(), *args)
        .redirectErrorStream(true)
        .redirectOutput(log)
        .apply { environment()["GOOGLE_APPLICATION_CREDENTIALS"] = adc.absolutePath }
        .start()
    try {
      withTimeout(30_000) {
        while (!log.readText().contains("GcsSpannerComputationsServer started, listening on")) {
          check(process.isAlive) { log.readText() }
          delay(100)
        }
      }
      checkRunning()
    } catch (e: Exception) {
      throw AssertionError("TrusTEE $mode server: ${log.readText()}", e)
    } finally {
      process.destroy()
      if (!process.waitFor(10, TimeUnit.SECONDS)) {
        process.destroyForcibly().waitFor(5, TimeUnit.SECONDS)
      }
    }
  }

  @Test
  fun `readComputationToken wait_sketches`() = runBlocking {
    val globalId = "777"
    val localId = 0xABCDEFL
    val lastUpdated = Instant.ofEpochMilli(12345678910L)
    val computationRow =
      computationMutations.insertComputation(
        localId = localId,
        creationTime = lastUpdated.toGcloudTimestamp(),
        updateTime = lastUpdated.toGcloudTimestamp(),
        globalId = globalId,
        protocol = ComputationType.LIQUID_LEGIONS_SKETCH_AGGREGATION_V2,
        stage = Stage.WAIT_SETUP_PHASE_INPUTS.toProtocolStage(),
        details = DETAILS_WHEN_AGGREGATOR,
      )
    val waitSetupPhaseInputComputationStageRow =
      computationMutations.insertComputationStage(
        localId = localId,
        stage = Stage.WAIT_SETUP_PHASE_INPUTS.toProtocolStage(),
        nextAttempt = 2,
        creationTime = lastUpdated.minusSeconds(2).toGcloudTimestamp(),
        endTime = lastUpdated.minusMillis(200).toGcloudTimestamp(),
        details =
          computationMutations.detailsFor(
            Stage.WAIT_SETUP_PHASE_INPUTS.toProtocolStage(),
            DETAILS_WHEN_AGGREGATOR,
          ),
      )
    val outputBlob1ForWaitSetupPhaseInputComputationStageRow =
      computationMutations.insertComputationBlobReference(
        localId = localId,
        stage = Stage.WAIT_SETUP_PHASE_INPUTS.toProtocolStage(),
        blobId = 0L,
        dependencyType = ComputationBlobDependency.OUTPUT,
      )
    val outputBlob2ForWaitSetupPhaseInputComputationStageRow =
      computationMutations.insertComputationBlobReference(
        localId = localId,
        stage = Stage.WAIT_SETUP_PHASE_INPUTS.toProtocolStage(),
        blobId = 1L,
        dependencyType = ComputationBlobDependency.OUTPUT,
      )

    databaseClient.write(
      listOf(
        computationRow,
        waitSetupPhaseInputComputationStageRow,
        outputBlob1ForWaitSetupPhaseInputComputationStageRow,
        outputBlob2ForWaitSetupPhaseInputComputationStageRow,
      )
    )

    val expectedToken =
      ComputationToken.newBuilder()
        .apply {
          globalComputationId = globalId
          localComputationId = localId
          computationStage = Stage.WAIT_SETUP_PHASE_INPUTS.toProtocolStage()
          computationDetails = DETAILS_WHEN_AGGREGATOR
          attempt = 1
          version = lastUpdated.toEpochMilli()
          stageSpecificDetails =
            computationMutations.detailsFor(
              Stage.WAIT_SETUP_PHASE_INPUTS.toProtocolStage(),
              DETAILS_WHEN_AGGREGATOR,
            )
          addBlobs(newEmptyOutputBlobMetadata(0L))
          addBlobs(newEmptyOutputBlobMetadata(1L))
        }
        .build()

    assertThat(liquidLegionsSketchAggregationSpannerReader.readComputationToken(globalId))
      .isEqualTo(expectedToken)
  }

  @Test
  fun readComputationToken() = runBlocking {
    val globalId = "998877665555"
    val localId = 100L
    val lastUpdated = Instant.ofEpochMilli(12345678910L)
    val requisition1Key = externalRequisitionKey {
      externalRequisitionId = "111"
      requisitionFingerprint = "A".toByteStringUtf8()
    }
    val requisition2Key = externalRequisitionKey {
      externalRequisitionId = "222"
      requisitionFingerprint = "B".toByteStringUtf8()
    }
    val requisition3Key = externalRequisitionKey {
      externalRequisitionId = "333"
      requisitionFingerprint = "B".toByteStringUtf8()
    }
    val computationRow =
      computationMutations.insertComputation(
        localId = localId,
        creationTime = lastUpdated.toGcloudTimestamp(),
        updateTime = lastUpdated.toGcloudTimestamp(),
        globalId = globalId,
        protocol = ComputationType.LIQUID_LEGIONS_SKETCH_AGGREGATION_V2,
        stage = Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
        details = DETAILS_WHEN_NON_AGGREGATOR,
      )
    val setupPhaseComputationStageRow =
      computationMutations.insertComputationStage(
        localId = localId,
        stage = Stage.SETUP_PHASE.toProtocolStage(),
        nextAttempt = 45,
        creationTime = lastUpdated.minusSeconds(2).toGcloudTimestamp(),
        endTime = lastUpdated.minusMillis(200).toGcloudTimestamp(),
        details =
          computationMutations.detailsFor(
            Stage.SETUP_PHASE.toProtocolStage(),
            DETAILS_WHEN_NON_AGGREGATOR,
          ),
      )
    val outputBlobForToSetupPhaseComputationStageRow =
      computationMutations.insertComputationBlobReference(
        localId = localId,
        stage = Stage.SETUP_PHASE.toProtocolStage(),
        blobId = 0L,
        dependencyType = ComputationBlobDependency.OUTPUT,
        pathToBlob = "blob-key",
      )
    val waitExecutionPhaseOneInputStageRow =
      computationMutations.insertComputationStage(
        localId = localId,
        stage = Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
        nextAttempt = 2,
        creationTime = lastUpdated.toGcloudTimestamp(),
        details =
          computationMutations.detailsFor(
            Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
            DETAILS_WHEN_NON_AGGREGATOR,
          ),
      )
    val inputBlobForWaitExecutionPhaseOneInputStageRow =
      computationMutations.insertComputationBlobReference(
        localId = localId,
        stage = Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
        blobId = 33L,
        dependencyType = ComputationBlobDependency.INPUT,
        pathToBlob = "blob-key",
      )
    val outputBlobForWaitExecutionPhaseOneInputStageRow =
      computationMutations.insertComputationBlobReference(
        localId = localId,
        stage = Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
        blobId = 44L,
        dependencyType = ComputationBlobDependency.OUTPUT,
      )
    val fulfilledRequisitionRowOne =
      computationMutations.insertRequisition(
        localComputationId = localId,
        requisitionId = 1L,
        externalRequisitionId = requisition1Key.externalRequisitionId,
        requisitionFingerprint = requisition1Key.requisitionFingerprint,
        pathToBlob = "foo/111",
      )
    val fulfilledRequisitionRowTwo =
      computationMutations.insertRequisition(
        localComputationId = localId,
        requisitionId = 2L,
        externalRequisitionId = requisition2Key.externalRequisitionId,
        requisitionFingerprint = requisition3Key.requisitionFingerprint,
        pathToBlob = "foo/222",
      )
    val unfulfilledRequisitionRowOne =
      computationMutations.insertRequisition(
        localComputationId = localId,
        requisitionId = 3L,
        externalRequisitionId = requisition3Key.externalRequisitionId,
        requisitionFingerprint = requisition3Key.requisitionFingerprint,
      )
    databaseClient.write(
      listOf(
        computationRow,
        setupPhaseComputationStageRow,
        outputBlobForToSetupPhaseComputationStageRow,
        waitExecutionPhaseOneInputStageRow,
        inputBlobForWaitExecutionPhaseOneInputStageRow,
        outputBlobForWaitExecutionPhaseOneInputStageRow,
        fulfilledRequisitionRowOne,
        fulfilledRequisitionRowTwo,
        unfulfilledRequisitionRowOne,
      )
    )
    val expectedTokenWhenOutputNotWritten =
      ComputationToken.newBuilder()
        .apply {
          globalComputationId = globalId
          localComputationId = localId
          computationStage =
            ComputationStage.newBuilder()
              .setLiquidLegionsSketchAggregationV2(Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS)
              .build()
          computationDetails = DETAILS_WHEN_NON_AGGREGATOR
          attempt = 1
          version = lastUpdated.toEpochMilli()
          stageSpecificDetails =
            computationMutations.detailsFor(
              Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
              DETAILS_WHEN_NON_AGGREGATOR,
            )
          addBlobs(newInputBlobMetadata(33L, "blob-key"))
          addBlobs(newEmptyOutputBlobMetadata(44L))
          addRequisitionsBuilder().apply {
            externalKey = requisition1Key
            path = "foo/111"
            details = RequisitionDetails.getDefaultInstance()
          }
          addRequisitionsBuilder().apply {
            externalKey = requisition2Key
            path = "foo/222"
            details = RequisitionDetails.getDefaultInstance()
          }
          addRequisitionsBuilder().apply {
            externalKey = requisition3Key
            details = RequisitionDetails.getDefaultInstance()
          }
        }
        .build()

    assertThat(liquidLegionsSketchAggregationSpannerReader.readComputationToken(globalId))
      .isEqualTo(expectedTokenWhenOutputNotWritten)
    assertThat(liquidLegionsSketchAggregationSpannerReader.readComputationToken(requisition1Key))
      .isEqualTo(expectedTokenWhenOutputNotWritten)

    val writenOutputBlobForWaitExecutionPhaseOneStageRow =
      computationMutations.updateComputationBlobReference(
        localId = localId,
        stage = Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
        blobId = 44L,
        pathToBlob = "written-output-key",
      )
    databaseClient.write(listOf(writenOutputBlobForWaitExecutionPhaseOneStageRow))

    assertThat(liquidLegionsSketchAggregationSpannerReader.readComputationToken(globalId))
      .isEqualTo(
        expectedTokenWhenOutputNotWritten
          .toBuilder()
          .clearBlobs()
          .addBlobs(newInputBlobMetadata(33L, "blob-key"))
          .addBlobs(newOutputBlobMetadata(44L, "written-output-key"))
          .build()
      )
  }

  @Test
  fun `readComputationToken no references`() = runBlocking {
    val globalId = "998877665555"
    val localId = 100L
    val lastUpdated = Instant.ofEpochMilli(12345678910L)
    val computationRow =
      computationMutations.insertComputation(
        localId = localId,
        creationTime = lastUpdated.toGcloudTimestamp(),
        updateTime = lastUpdated.toGcloudTimestamp(),
        globalId = globalId,
        protocol = ComputationType.LIQUID_LEGIONS_SKETCH_AGGREGATION_V2,
        stage = Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
        details = DETAILS_WHEN_NON_AGGREGATOR,
      )
    val waitExecutionPhaseOneInputRow =
      computationMutations.insertComputationStage(
        localId = localId,
        stage = Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
        nextAttempt = 2,
        creationTime = lastUpdated.toGcloudTimestamp(),
        details =
          computationMutations.detailsFor(
            Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
            DETAILS_WHEN_NON_AGGREGATOR,
          ),
      )
    databaseClient.write(listOf(computationRow, waitExecutionPhaseOneInputRow))
    val expectedTokenWhenOutputNotWritten =
      ComputationToken.newBuilder()
        .apply {
          globalComputationId = globalId
          localComputationId = localId
          computationStage =
            ComputationStage.newBuilder()
              .setLiquidLegionsSketchAggregationV2(Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS)
              .build()
          computationDetails = DETAILS_WHEN_NON_AGGREGATOR
          attempt = 1
          version = lastUpdated.toEpochMilli()
          stageSpecificDetails =
            computationMutations.detailsFor(
              Stage.WAIT_EXECUTION_PHASE_ONE_INPUTS.toProtocolStage(),
              DETAILS_WHEN_NON_AGGREGATOR,
            )
        }
        .build()

    assertThat(liquidLegionsSketchAggregationSpannerReader.readComputationToken(globalId))
      .isEqualTo(expectedTokenWhenOutputNotWritten)
  }

  @Test
  fun `readGlobalComputationIds by stage`() =
    runBlocking<Unit> {
      val lastUpdatedTimeStamp = Instant.ofEpochMilli(12345678910L).toGcloudTimestamp()
      val nonAggregatorSetupPhaseRow =
        computationMutations.insertComputation(
          localId = 123,
          creationTime = lastUpdatedTimeStamp,
          updateTime = lastUpdatedTimeStamp,
          protocol = ComputationType.LIQUID_LEGIONS_SKETCH_AGGREGATION_V2,
          stage = Stage.SETUP_PHASE.toProtocolStage(),
          globalId = "A",
          details = DETAILS_WHEN_NON_AGGREGATOR,
        )
      val nonAggregatorExecutionPhaseOneRow =
        computationMutations.insertComputation(
          localId = 234,
          creationTime = lastUpdatedTimeStamp,
          updateTime = lastUpdatedTimeStamp,
          protocol = ComputationType.LIQUID_LEGIONS_SKETCH_AGGREGATION_V2,
          stage = Stage.EXECUTION_PHASE_ONE.toProtocolStage(),
          globalId = "B",
          details = DETAILS_WHEN_NON_AGGREGATOR,
        )
      val aggregatorSetupPhaseRow =
        computationMutations.insertComputation(
          localId = 345,
          creationTime = lastUpdatedTimeStamp,
          updateTime = lastUpdatedTimeStamp,
          protocol = ComputationType.LIQUID_LEGIONS_SKETCH_AGGREGATION_V2,
          stage = Stage.SETUP_PHASE.toProtocolStage(),
          globalId = "C",
          details = DETAILS_WHEN_AGGREGATOR,
        )
      val aggregatorCompletedRow =
        computationMutations.insertComputation(
          localId = 456,
          creationTime = lastUpdatedTimeStamp,
          updateTime = lastUpdatedTimeStamp,
          protocol = ComputationType.LIQUID_LEGIONS_SKETCH_AGGREGATION_V2,
          stage = Stage.COMPLETE.toProtocolStage(),
          globalId = "D",
          details = DETAILS_WHEN_AGGREGATOR,
        )
      databaseClient.write(
        listOf(
          nonAggregatorSetupPhaseRow,
          nonAggregatorExecutionPhaseOneRow,
          aggregatorSetupPhaseRow,
          aggregatorCompletedRow,
        )
      )

      assertThat(
          liquidLegionsSketchAggregationSpannerReader.readGlobalComputationIds(
            setOf(Stage.SETUP_PHASE.toProtocolStage())
          )
        )
        .containsExactly("A", "C")
    }
}
