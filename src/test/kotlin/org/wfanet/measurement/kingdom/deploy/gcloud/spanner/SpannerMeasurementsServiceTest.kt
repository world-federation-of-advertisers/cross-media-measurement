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
import com.google.protobuf.ByteString
import java.time.Instant
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.mock
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.identity.IdGenerator
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.kingdom.Measurement
import org.wfanet.measurement.internal.kingdom.StreamMeasurementsRequestKt
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.internal.kingdom.measurementKey
import org.wfanet.measurement.internal.kingdom.setMeasurementResultRequest
import org.wfanet.measurement.internal.kingdom.streamMeasurementsRequest
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.queries.StreamMeasurements
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.kingdom.service.internal.testing.MeasurementsServiceTest
import org.wfanet.measurement.kingdom.service.internal.testing.Population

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
      spannerServices.computationParticipantsService,
      spannerServices.modelProvidersService,
      spannerServices.modelSuitesService,
      spannerServices.modelLinesService,
      spannerServices.modelReleasesService,
      spannerServices.modelRolloutsService,
      spannerServices.populationsService,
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
