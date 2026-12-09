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

package org.wfanet.measurement.kingdom.deploy.gcloud.spanner

import com.google.cloud.Timestamp
import com.google.cloud.spanner.Statement
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.ByteString
import com.google.rpc.errorInfo
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.grpc.testing.GrpcCleanupRule
import java.time.Instant
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.anyVararg
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.mock
import org.mockito.kotlin.spy
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.api.v2alpha.DuchyCertificateKey
import org.wfanet.measurement.common.grpc.asRuntimeException
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.common.identity.DuchyIdentity
import org.wfanet.measurement.common.identity.IdGenerator
import org.wfanet.measurement.common.identity.externalIdToApiId
import org.wfanet.measurement.common.identity.testing.DuchyIdSetter
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.TransactionWork
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.kingdom.Measurement
import org.wfanet.measurement.internal.kingdom.MeasurementsGrpcKt.MeasurementsCoroutineImplBase
import org.wfanet.measurement.internal.kingdom.MeasurementsGrpcKt.MeasurementsCoroutineStub
import org.wfanet.measurement.internal.kingdom.ProtocolConfig.NoiseMechanism
import org.wfanet.measurement.internal.kingdom.ProtocolConfigKt.trusTee
import org.wfanet.measurement.internal.kingdom.SetMeasurementResultRequest
import org.wfanet.measurement.internal.kingdom.StreamMeasurementsRequestKt
import org.wfanet.measurement.internal.kingdom.cancelMeasurementRequest
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.internal.kingdom.createMeasurementRequest
import org.wfanet.measurement.internal.kingdom.getMeasurementRequest
import org.wfanet.measurement.internal.kingdom.measurement
import org.wfanet.measurement.internal.kingdom.measurementDetails
import org.wfanet.measurement.internal.kingdom.measurementKey
import org.wfanet.measurement.internal.kingdom.protocolConfig
import org.wfanet.measurement.internal.kingdom.setMeasurementResultRequest
import org.wfanet.measurement.internal.kingdom.streamMeasurementsRequest
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.queries.StreamMeasurements
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.kingdom.service.internal.testing.MeasurementsServiceTest
import org.wfanet.measurement.kingdom.service.internal.testing.Population
import org.wfanet.measurement.kingdom.service.internal.testing.toDataProviderValue
import org.wfanet.measurement.kingdom.service.system.v1alpha.ComputationsService
import org.wfanet.measurement.system.v1alpha.Computation
import org.wfanet.measurement.system.v1alpha.ComputationKey
import org.wfanet.measurement.system.v1alpha.ComputationsGrpcKt.ComputationsCoroutineStub
import org.wfanet.measurement.system.v1alpha.setComputationResultRequest

@RunWith(JUnit4::class)
class SpannerMeasurementsServiceTest : MeasurementsServiceTest<SpannerMeasurementsService>() {

  @get:Rule
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.KINGDOM_CHANGELOG_PATH)

  override fun newServices(idGenerator: IdGenerator): Services<SpannerMeasurementsService> {
    val spannerServices =
      SpannerDataServices(clock, idGenerator, spannerDatabase.databaseClient).buildDataServices()

    return Services(
      spannerServices.measurementsService as SpannerMeasurementsService,
      spannerServices.measurementLogEntriesService,
      spannerServices.measurementConsumersService,
      spannerServices.dataProvidersService,
      spannerServices.certificatesService,
      spannerServices.accountsService,
      spannerServices.requisitionsService,
    )
  }

  @Test
  fun `bounded terminal pages match the unindexed results across timestamp ties`() = runBlocking {
    val population = Population(clock, idGenerator)
    val (firstConsumer, secondConsumer) =
      List(2) { population.createMeasurementConsumer(measurementConsumersService, accountsService) }
        .sortedBy { it.externalMeasurementConsumerId }
    val dataProvider = population.createDataProvider(dataProvidersService)
    val direct =
      population.createDirectMeasurement(measurementsService, firstConsumer, "direct", dataProvider)
    val computation =
      population.createLlv2Measurement(
        measurementsService,
        firstConsumer,
        "computation",
        dataProvider,
      )
    val otherConsumer =
      population.createDirectMeasurement(measurementsService, secondConsumer, "other-consumer")
    val atLowerBound =
      population.createDirectMeasurement(measurementsService, firstConsumer, "at-lower-bound")
    val atUpperBound =
      population.createDirectMeasurement(measurementsService, firstConsumer, "at-upper-bound")
    val pending = population.createDirectMeasurement(measurementsService, firstConsumer, "pending")

    val aggregator = Population.AGGREGATOR_DUCHY.externalDuchyId
    val certificate = population.createDuchyCertificate(certificatesService, aggregator)
    measurementsService.setMeasurementResult(
      setMeasurementResultRequest {
        externalComputationId = computation.externalComputationId
        externalAggregatorDuchyId = aggregator
        externalAggregatorCertificateId = certificate.externalCertificateId
        resultPublicKey = ByteString.copyFromUtf8("resultPublicKey")
        encryptedResult = ByteString.copyFromUtf8("encryptedResult")
        publicApiVersion = "v2alpha"
      }
    )

    val lower = Instant.parse("2026-01-01T00:00:00Z")
    val tie = lower.plusSeconds(1)
    val upper = lower.plusSeconds(2)
    setUpdateTimeAndState(direct, tie, Measurement.State.FAILED)
    setUpdateTimeAndState(computation, tie, Measurement.State.SUCCEEDED)
    setUpdateTimeAndState(otherConsumer, tie, Measurement.State.FAILED)
    setUpdateTimeAndState(atLowerBound, lower, Measurement.State.FAILED)
    setUpdateTimeAndState(atUpperBound, upper, Measurement.State.FAILED)
    setUpdateTimeAndState(pending, tie, Measurement.State.PENDING_REQUISITION_FULFILLMENT)

    val request = streamMeasurementsRequest {
      measurementView = Measurement.View.DEFAULT
      filter =
        StreamMeasurementsRequestKt.filter {
          states += listOf(Measurement.State.SUCCEEDED, Measurement.State.FAILED)
          updatedAfter = lower.toProtoTime()
          updatedBefore = upper.toProtoTime()
        }
    }
    val baseline = measurementsService.streamMeasurements(request).toList()
    val expected = listOf(direct, computation).sortedBy { it.externalMeasurementId } + otherConsumer
    assertThat(baseline.map { it.externalMeasurementId })
      .containsExactlyElementsIn(expected.map { it.externalMeasurementId })
      .inOrder()
    assertThat(
        baseline
          .single { it.externalMeasurementId == direct.externalMeasurementId }
          .externalComputationId
      )
      .isEqualTo(0L)
    assertThat(
        baseline
          .single { it.externalMeasurementId == computation.externalMeasurementId }
          .resultsList
      )
      .hasSize(1)

    val firstPage = request.copy { limit = 1 }
    assertThat(measurementsService.streamMeasurements(firstPage).toList())
      .containsExactly(baseline.first())
    val noLowerBound = firstPage.copy { filter = filter.copy { clearUpdatedAfter() } }
    assertThat(
        measurementsService.streamMeasurements(noLowerBound).toList().single().externalMeasurementId
      )
      .isEqualTo(atLowerBound.externalMeasurementId)
    val noMatchingRows =
      firstPage.copy { filter = filter.copy { updatedAfter = upper.toProtoTime() } }
    assertThat(measurementsService.streamMeasurements(noMatchingRows).toList()).isEmpty()
    for ((previous, current) in baseline.zipWithNext()) {
      val nextPage =
        firstPage.copy {
          filter =
            filter.copy {
              after =
                StreamMeasurementsRequestKt.FilterKt.after {
                  updateTime = previous.updateTime
                  measurement = measurementKey {
                    externalMeasurementConsumerId = previous.externalMeasurementConsumerId
                    externalMeasurementId = previous.externalMeasurementId
                  }
                }
            }
        }
      assertThat(measurementsService.streamMeasurements(nextPage).toList()).containsExactly(current)
    }
  }

  @Test
  fun `export page and initial seek force the window index`() = runBlocking {
    val start = Instant.parse("2026-01-01T00:00:00Z")
    val filter =
      StreamMeasurementsRequestKt.filter {
        states += listOf(Measurement.State.SUCCEEDED, Measurement.State.FAILED)
        updatedAfter = start.minusNanos(1).toProtoTime()
        updatedBefore = start.plusSeconds(86400).toProtoTime()
        after =
          StreamMeasurementsRequestKt.FilterKt.after {
            updateTime = start.toProtoTime()
            measurement = measurementKey {
              externalMeasurementConsumerId = 1
              externalMeasurementId = 2
            }
          }
      }
    val readContext = mock<AsyncDatabaseClient.ReadContext>()
    whenever(readContext.executeQuery(any(), any())).thenReturn(emptyFlow())

    StreamMeasurements(Measurement.View.DEFAULT, filter, limit = 500).execute(readContext).toList()
    val initialSeek =
      filter.copy {
        clearAfter()
        clearUpdatedAfter()
      }
    StreamMeasurements(Measurement.View.DEFAULT, initialSeek, limit = 1)
      .execute(readContext)
      .toList()

    val statements = argumentCaptor<Statement>()
    verify(readContext, times(2)).executeQuery(statements.capture(), any())
    for (statement in statements.allValues) {
      assertThat(statement.sql).contains("FORCE_INDEX=MeasurementsByShardStateUpdateTime")
    }
  }

  @get:Rule val grpcCleanup = GrpcCleanupRule()

  @get:Rule val systemDuchyIdSetter = DuchyIdSetter(Population.AGGREGATOR_DUCHY.externalDuchyId)

  private fun newResultClients(
    measurements: MeasurementsCoroutineImplBase = measurementsService
  ): Pair<MeasurementsCoroutineStub, ComputationsCoroutineStub> {
    val name = InProcessServerBuilder.generateName()
    val channel =
      grpcCleanup.register(InProcessChannelBuilder.forName(name).directExecutor().build())
    val internal = MeasurementsCoroutineStub(channel)
    val system =
      ComputationsService(
        internal,
        duchyIdentityProvider = { DuchyIdentity(Population.AGGREGATOR_DUCHY.externalDuchyId) },
      )
    grpcCleanup.register(
      InProcessServerBuilder.forName(name)
        .directExecutor()
        .addService(measurements)
        .addService(system)
        .build()
        .start()
    )
    return internal to ComputationsCoroutineStub(channel)
  }

  @Test
  fun `TrusTEE result cannot replace the first committed result`() = runBlocking {
    val (client, system) = newResultClients()
    val (measurement, request) = client.newTrusTeeResult("result-first")
    setUpdateTimeAndState(measurement, clock.instant(), Measurement.State.PENDING_COMPUTATION)
    val wrongCertificate =
      assertFailsWith<StatusException> {
        system.setTrusTeeResult(request.copy { externalAggregatorCertificateId = Long.MAX_VALUE })
      }
    assertThat(wrongCertificate.status.code).isEqualTo(Status.Code.UNKNOWN)
    assertThat(system.setTrusTeeResult(request).state).isEqualTo(Computation.State.SUCCEEDED)
    val accepted = client.readMeasurement(measurement)
    assertThat(accepted.state).isEqualTo(Measurement.State.SUCCEEDED)
    assertThat(accepted.resultsList.single().encryptedResult).isEqualTo(request.encryptedResult)

    val replacementCertificate =
      Population(clock, idGenerator)
        .createDuchyCertificate(certificatesService, request.externalAggregatorDuchyId)
    assertThat(replacementCertificate.externalCertificateId)
      .isNotEqualTo(request.externalAggregatorCertificateId)
    val duplicate =
      assertFailsWith<StatusException> {
        system.setTrusTeeResult(
          request.copy {
            externalAggregatorCertificateId = replacementCertificate.externalCertificateId
            encryptedResult = ByteString.copyFromUtf8("replacement")
          }
        )
      }
    val cancellation = assertFailsWith<StatusException> { client.cancelMeasurement(measurement) }

    assertThat(duplicate.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(cancellation.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(client.readMeasurement(measurement)).isEqualTo(accepted)
  }

  @Test
  fun `TrusTEE result is rejected before readiness and after cancellation`() = runBlocking {
    val (client, system) = newResultClients()
    val (measurement, request) = client.newTrusTeeResult("cancel-first")
    val early = assertFailsWith<StatusException> { system.setTrusTeeResult(request) }
    assertThat(early.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(early.errorInfo)
      .isEqualTo(
        errorInfo {
          reason = "MEASUREMENT_STATE_ILLEGAL"
          domain = "halo-system.wfanet.org"
        }
      )
    assertThat(client.readMeasurement(measurement).resultsList).isEmpty()

    setUpdateTimeAndState(measurement, clock.instant(), Measurement.State.PENDING_COMPUTATION)
    val atTransaction = CompletableDeferred<Unit>()
    val resumeSubmission = CompletableDeferred<Unit>()
    val submissionDb = spy(spannerDatabase.databaseClient)
    doAnswer { invocation ->
        val runner = invocation.callRealMethod() as AsyncDatabaseClient.TransactionRunner
        object : AsyncDatabaseClient.TransactionRunner by runner {
          override suspend fun <R> run(doWork: TransactionWork<R>): R {
            // Pause before the real transaction begins, while the result RPC is already in flight.
            // A readiness check outside the write transaction would already have read the old
            // state.
            atTransaction.complete(Unit)
            resumeSubmission.await()
            return runner.run(doWork)
          }
        }
      }
      .whenever(submissionDb)
      .readWriteTransaction(anyVararg())
    val (_, gatedSystem) = newResultClients(SpannerMeasurementsService(idGenerator, submissionDb))
    withTimeout(30_000) {
      val submission = async {
        assertFailsWith<StatusException> { gatedSystem.setTrusTeeResult(request) }
      }
      try {
        atTransaction.await()
        assertThat(client.cancelMeasurement(measurement).state)
          .isEqualTo(Measurement.State.CANCELLED)
      } finally {
        resumeSubmission.complete(Unit)
      }

      val late = submission.await()
      assertThat(late.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(late.errorInfo).isEqualTo(early.errorInfo)
    }
    val final = client.readMeasurement(measurement)
    assertThat(final.state).isEqualTo(Measurement.State.CANCELLED)
    assertThat(final.resultsList).isEmpty()
  }

  @Test
  fun `untrusted result error details are not mapped to illegal state`() = runBlocking {
    val errors =
      listOf(
        Status.FAILED_PRECONDITION.asRuntimeException(),
        Status.FAILED_PRECONDITION.asRuntimeException(
          errorInfo {
            reason = "MEASUREMENT_STATE_ILLEGAL"
            domain = "unrelated.example"
          }
        ),
      )
    val (client, _) = newResultClients()
    val (_, request) = client.newTrusTeeResult("unknown-result-error")
    for (error in errors) {
      val (_, system) =
        newResultClients(
          object : MeasurementsCoroutineImplBase() {
            override suspend fun setMeasurementResult(
              request: SetMeasurementResultRequest
            ): Measurement = throw error
          }
        )
      val surfaced = assertFailsWith<StatusException> { system.setTrusTeeResult(request) }
      assertThat(surfaced.status.code).isEqualTo(Status.Code.UNKNOWN)
      assertThat(surfaced.errorInfo).isNull()
    }
  }

  private suspend fun ComputationsCoroutineStub.setTrusTeeResult(
    request: SetMeasurementResultRequest
  ): Computation =
    setComputationResult(
      setComputationResultRequest {
        name = ComputationKey(externalIdToApiId(request.externalComputationId)).toName()
        aggregatorCertificate =
          DuchyCertificateKey(
              request.externalAggregatorDuchyId,
              externalIdToApiId(request.externalAggregatorCertificateId),
            )
            .toName()
        resultPublicKey = request.resultPublicKey
        encryptedResult = request.encryptedResult
        publicApiVersion = request.publicApiVersion
      }
    )

  private suspend fun MeasurementsCoroutineStub.newTrusTeeResult(
    id: String
  ): Pair<Measurement, SetMeasurementResultRequest> {
    val population = Population(clock, idGenerator)
    val consumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val provider = population.createDataProvider(dataProvidersService)
    val measurement =
      createMeasurement(
        createMeasurementRequest {
          measurement = measurement {
            externalMeasurementConsumerId = consumer.externalMeasurementConsumerId
            externalMeasurementConsumerCertificateId = consumer.certificate.externalCertificateId
            providedMeasurementId = id
            dataProviders[provider.externalDataProviderId] = provider.toDataProviderValue()
            details = measurementDetails {
              apiVersion = "v2alpha"
              measurementSpec = ByteString.copyFromUtf8("MeasurementSpec")
              measurementSpecSignature = ByteString.copyFromUtf8("MeasurementSpec signature")
              measurementSpecSignatureAlgorithmOid = "2.9999"
              protocolConfig = protocolConfig {
                trusTee = trusTee { noiseMechanism = NoiseMechanism.NONE }
              }
            }
          }
        }
      )
    val aggregator = Population.AGGREGATOR_DUCHY.externalDuchyId
    val certificate = population.createDuchyCertificate(certificatesService, aggregator)
    return measurement to
      setMeasurementResultRequest {
        externalComputationId = measurement.externalComputationId
        externalAggregatorDuchyId = aggregator
        externalAggregatorCertificateId = certificate.externalCertificateId
        resultPublicKey = ByteString.copyFromUtf8("resultPublicKey")
        encryptedResult = ByteString.copyFromUtf8("encryptedResult")
        publicApiVersion = "v2alpha"
      }
  }

  private suspend fun MeasurementsCoroutineStub.cancelMeasurement(measurement: Measurement) =
    cancelMeasurement(
      cancelMeasurementRequest {
        externalMeasurementConsumerId = measurement.externalMeasurementConsumerId
        externalMeasurementId = measurement.externalMeasurementId
      }
    )

  private suspend fun MeasurementsCoroutineStub.readMeasurement(measurement: Measurement) =
    getMeasurement(
      getMeasurementRequest {
        externalMeasurementConsumerId = measurement.externalMeasurementConsumerId
        externalMeasurementId = measurement.externalMeasurementId
      }
    )

  private suspend fun setUpdateTimeAndState(
    measurement: Measurement,
    updateTime: Instant,
    state: Measurement.State,
  ) {
    val statement =
      Statement.newBuilder(
          """
        UPDATE Measurements
        SET UpdateTime = @updateTime, State = @state
        WHERE MeasurementConsumerId = (
          SELECT MeasurementConsumerId
          FROM MeasurementConsumers
          WHERE ExternalMeasurementConsumerId = @consumerId
        ) AND ExternalMeasurementId = @measurementId
        """
            .trimIndent()
        )
        .bind("updateTime")
        .to(Timestamp.ofTimeSecondsAndNanos(updateTime.epochSecond, updateTime.nano))
        .bind("state")
        .to(state.number.toLong())
        .bind("consumerId")
        .to(measurement.externalMeasurementConsumerId)
        .bind("measurementId")
        .to(measurement.externalMeasurementId)
        .build()
    val updated =
      spannerDatabase.databaseClient.readWriteTransaction().run { it.executeUpdate(statement) }
    assertThat(updated).isEqualTo(1L)
  }

  companion object {
    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()
  }
}
