// Copyright 2026 The Cross-Media Measurement Authors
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

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp
import com.google.type.interval
import java.time.Clock
import kotlin.random.Random
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.BeforeClass
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TestRule
import org.wfanet.measurement.api.Version
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerKey
import org.wfanet.measurement.api.v2alpha.MeasurementKey
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.MultimeasurementResultKt.QueryResultKt.cell
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.MultimeasurementResultKt.queryResult
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.multimeasurementResult
import org.wfanet.measurement.api.v2alpha.MeasurementKt.result as measurementResult
import org.wfanet.measurement.api.v2alpha.MeasurementKt.resultOutput
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.NoiseMechanism
import org.wfanet.measurement.api.v2alpha.TrusTeeV2Methodology
import org.wfanet.measurement.api.v2alpha.getMeasurementRequest
import org.wfanet.measurement.api.v2alpha.populationAttributeValue
import org.wfanet.measurement.api.v2alpha.withMeasurementConsumerPrincipal
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.identity.DuchyIdentity
import org.wfanet.measurement.common.identity.RandomIdGenerator
import org.wfanet.measurement.common.identity.externalIdToApiId
import org.wfanet.measurement.common.identity.testing.DuchyIdSetter as DuchyInfoSetter
import org.wfanet.measurement.common.testing.ProviderRule
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.internal.kingdom.BaseVectorSpecKt
import org.wfanet.measurement.internal.kingdom.DataProvidersGrpcKt.DataProvidersCoroutineStub
import org.wfanet.measurement.internal.kingdom.EncryptionPublicKey
import org.wfanet.measurement.internal.kingdom.FulfillRequisitionRequestKt.computedRequisitionParams
import org.wfanet.measurement.internal.kingdom.Measurement as InternalMeasurement
import org.wfanet.measurement.internal.kingdom.MeasurementKt.baseVector
import org.wfanet.measurement.internal.kingdom.MeasurementsGrpcKt.MeasurementsCoroutineStub
import org.wfanet.measurement.internal.kingdom.PopulationsGrpcKt.PopulationsCoroutineStub
import org.wfanet.measurement.internal.kingdom.ProtocolConfig as InternalProtocolConfig
import org.wfanet.measurement.internal.kingdom.StreamRequisitionsRequestKt
import org.wfanet.measurement.internal.kingdom.TrusTeeParams
import org.wfanet.measurement.internal.kingdom.baseVectorSpec
import org.wfanet.measurement.internal.kingdom.createMeasurementRequest
import org.wfanet.measurement.internal.kingdom.encryptionPublicKey
import org.wfanet.measurement.internal.kingdom.fulfillRequisitionRequest
import org.wfanet.measurement.internal.kingdom.getMeasurementRequest as internalGetMeasurementRequest
import org.wfanet.measurement.internal.kingdom.measurement as internalMeasurement
import org.wfanet.measurement.internal.kingdom.measurementDetails
import org.wfanet.measurement.internal.kingdom.modelLineKey
import org.wfanet.measurement.internal.kingdom.modelRollout
import org.wfanet.measurement.internal.kingdom.protocolConfig as internalProtocolConfig
import org.wfanet.measurement.internal.kingdom.query
import org.wfanet.measurement.internal.kingdom.setParticipantRequisitionParamsRequest
import org.wfanet.measurement.internal.kingdom.streamRequisitionsRequest
import org.wfanet.measurement.internal.kingdom.vectorSet
import org.wfanet.measurement.internal.kingdom.vidSamplingInterval
import org.wfanet.measurement.kingdom.deploy.common.TrusTeeProtocolConfig
import org.wfanet.measurement.kingdom.deploy.common.service.DataServices
import org.wfanet.measurement.kingdom.deploy.common.service.KingdomDataServices
import org.wfanet.measurement.kingdom.deploy.common.service.toList
import org.wfanet.measurement.kingdom.deploy.common.testing.DuchyIdSetter
import org.wfanet.measurement.kingdom.service.api.v2alpha.MeasurementsService
import org.wfanet.measurement.kingdom.service.internal.testing.Population
import org.wfanet.measurement.kingdom.service.system.v1alpha.ComputationsService
import org.wfanet.measurement.system.v1alpha.ComputationKey
import org.wfanet.measurement.system.v1alpha.setComputationResultRequest

/**
 * Sends a TrusTEE v2 Mill result through the system API and reads it back through the public API,
 * with both backed by the same Kingdom internal services.
 */
abstract class InProcessTrusTeeV2ResultRoundTripTest(
  private val kingdomDataServicesRule: ProviderRule<DataServices>
) {
  private val clock: Clock = Clock.systemUTC()
  private val population = Population(clock, RandomIdGenerator(clock, Random(RANDOM_SEED)))

  private val dataServices: KingdomDataServices by lazy {
    kingdomDataServicesRule.value.buildDataServices()
  }

  private val internalApiServer = GrpcTestServerRule {
    for (service in dataServices.toList()) {
      addService(service)
    }
  }

  @get:Rule
  val ruleChain: TestRule =
    chainRulesSequentially(
      DuchyIdSetter(Population.DUCHIES),
      DuchyInfoSetter(Population.DUCHIES.map { it.externalDuchyId }),
      kingdomDataServicesRule,
      internalApiServer,
    )

  private val systemComputationsService: ComputationsService by lazy {
    ComputationsService(
      MeasurementsCoroutineStub(internalApiServer.channel),
      PopulationsCoroutineStub(internalApiServer.channel),
      duchyIdentityProvider = { DuchyIdentity(AGGREGATOR_DUCHY_ID) },
    )
  }

  private val publicMeasurementsService: MeasurementsService by lazy {
    MeasurementsService(
      MeasurementsCoroutineStub(internalApiServer.channel),
      DataProvidersCoroutineStub(internalApiServer.channel),
      listOf(NoiseMechanism.CONTINUOUS_GAUSSIAN),
    )
  }

  @Test
  fun `GetMeasurement returns the result set by SetComputationResult`() =
    runBlocking<Unit> {
      val measurement: InternalMeasurement = createPendingComputationMeasurement()

      systemComputationsService.setComputationResult(
        setComputationResultRequest {
          name = ComputationKey(externalIdToApiId(measurement.externalComputationId)).toName()
          result = measurementResult { multimeasurementResult = MILL_RESULT }.toByteString()
          publicApiVersion = Version.V2_ALPHA.string
        }
      )
      val measurementConsumerApiId: String =
        externalIdToApiId(measurement.externalMeasurementConsumerId)
      val response: Measurement =
        withMeasurementConsumerPrincipal(
          MeasurementConsumerKey(measurementConsumerApiId).toName()
        ) {
          runBlocking {
            publicMeasurementsService.getMeasurement(
              getMeasurementRequest {
                name =
                  MeasurementKey(
                      measurementConsumerApiId,
                      externalIdToApiId(measurement.externalMeasurementId),
                    )
                    .toName()
              }
            )
          }
        }

      assertThat(response.state).isEqualTo(Measurement.State.SUCCEEDED)
      assertThat(response.resultsList)
        .containsExactly(
          resultOutput { result = measurementResult { multimeasurementResult = MILL_RESULT } }
        )
    }

  /** Creates a TrusTEE v2 `Measurement` and fulfills its `Requisition`s. */
  private suspend fun createPendingComputationMeasurement(): InternalMeasurement {
    val measurementConsumer =
      population.createMeasurementConsumer(
        dataServices.measurementConsumersService,
        dataServices.accountsService,
      )
    val dataProvider = population.createDataProvider(dataServices.dataProvidersService)
    val modelSuite =
      population.createModelSuite(
        dataServices.modelProvidersService,
        dataServices.modelSuitesService,
      )
    val modelLine = population.createModelLine(dataServices.modelLinesService, modelSuite)
    val populationDataProvider = population.createDataProvider(dataServices.dataProvidersService)
    val createdPopulation =
      population.createPopulation(populationDataProvider, dataServices.populationsService)
    val modelRelease =
      population.createModelRelease(
        modelSuite,
        createdPopulation,
        dataServices.modelReleasesService,
      )
    dataServices.modelRolloutsService.createModelRollout(
      modelRollout {
        externalModelProviderId = modelLine.externalModelProviderId
        externalModelSuiteId = modelLine.externalModelSuiteId
        externalModelLineId = modelLine.externalModelLineId
        rolloutPeriodStartTime = modelLine.activeStartTime
        rolloutPeriodEndTime = modelLine.activeStartTime
        externalModelReleaseId = modelRelease.externalModelReleaseId
      }
    )

    val measurement: InternalMeasurement =
      dataServices.measurementsService.createMeasurement(
        createMeasurementRequest {
          measurement = internalMeasurement {
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            externalMeasurementConsumerCertificateId =
              measurementConsumer.certificate.externalCertificateId
            providedMeasurementId = "trustee-v2-round-trip"
            details = measurementDetails {
              apiVersion = Version.V2_ALPHA.string
              protocolConfig = internalProtocolConfig {
                trusTeeV2 = InternalProtocolConfig.TrusTeeV2.getDefaultInstance()
              }
              queries += query {
                id = QUERY_ID
                summands = vectorSet { baseVectors += listOf(0, 1) }
                groupingPaths += GROUPING_PATH
                maxFrequency = MAX_FREQUENCY
              }
              vidSamplingInterval = vidSamplingInterval { width = 1.0f }
              measurementPublicKey = encryptionPublicKey {
                format = EncryptionPublicKey.Format.TINK_KEYSET
                data = ByteString.copyFromUtf8("public key")
              }
            }
            this.modelLine = modelLineKey {
              externalModelProviderId = modelLine.externalModelProviderId
              externalModelSuiteId = modelLine.externalModelSuiteId
              externalModelLineId = modelLine.externalModelLineId
            }
            for (index in 0..1) {
              baseVectors += baseVector {
                externalDataProviderId = dataProvider.externalDataProviderId
                vectorIndex = index
                spec = baseVectorSpec {
                  eventGroups +=
                    BaseVectorSpecKt.eventGroupEntry {
                      externalEventGroupId = index + 1L
                      collectionInterval = interval {
                        startTime = timestamp { seconds = 100 }
                        endTime = timestamp { seconds = 200 }
                      }
                    }
                }
              }
            }
          }
        }
      )

    dataServices.computationParticipantsService.setParticipantRequisitionParams(
      setParticipantRequisitionParamsRequest {
        externalComputationId = measurement.externalComputationId
        externalDuchyId = AGGREGATOR_DUCHY_ID
        externalDuchyCertificateId =
          population
            .createDuchyCertificate(dataServices.certificatesService, AGGREGATOR_DUCHY_ID)
            .externalCertificateId
        trusTee = TrusTeeParams.getDefaultInstance()
      }
    )
    val requisitions =
      dataServices.requisitionsService
        .streamRequisitions(
          streamRequisitionsRequest {
            filter =
              StreamRequisitionsRequestKt.filter {
                externalMeasurementConsumerId = measurement.externalMeasurementConsumerId
                externalMeasurementId = measurement.externalMeasurementId
              }
          }
        )
        .toList()
    for (requisition in requisitions) {
      dataServices.requisitionsService.fulfillRequisition(
        fulfillRequisitionRequest {
          externalRequisitionId = requisition.externalRequisitionId
          computedParams = computedRequisitionParams {
            externalComputationId = measurement.externalComputationId
            externalFulfillingDuchyId = AGGREGATOR_DUCHY_ID
          }
        }
      )
    }

    val pending: InternalMeasurement =
      dataServices.measurementsService.getMeasurement(
        internalGetMeasurementRequest {
          externalMeasurementConsumerId = measurement.externalMeasurementConsumerId
          externalMeasurementId = measurement.externalMeasurementId
        }
      )
    assertThat(pending.state).isEqualTo(InternalMeasurement.State.PENDING_COMPUTATION)
    return pending
  }

  companion object {
    private const val RANDOM_SEED = 1
    private const val QUERY_ID = "reach-by-age"
    private const val GROUPING_PATH = "person.age_group"
    private const val MAX_FREQUENCY = 5
    private val AGGREGATOR_DUCHY_ID: String = Population.AGGREGATOR_DUCHY.externalDuchyId

    /** A result as the TrusTEE v2 Mill reports it: grouped, noised, and with a suppressed cell. */
    private val MILL_RESULT = multimeasurementResult {
      queryResults += queryResult {
        queryId = QUERY_ID
        groupingPaths += GROUPING_PATH
        maxFrequency = MAX_FREQUENCY
        cells += cell {
          attributeValues += populationAttributeValue { enumValue = "YEARS_18_TO_34" }
          reach = 100
          reachVariance = 4.0
          impressions = 250
          impressionVariance = 9.0
          frequencyBins += listOf(60L, 25L, 10L, 5L, 0L)
          frequencyBinVariance += listOf(1.0, 1.5, 2.0, 2.5, 3.0)
          populationSize = 10_000
        }
        cells += cell {
          attributeValues += populationAttributeValue { enumValue = "YEARS_35_TO_54" }
          frequencyBins += listOf(0L, 0L, 0L, 0L, 0L)
          suppressed = true
          populationSize = 8_000
        }
        reachNoiseMechanism = NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE
        frequencyNoiseMechanism = NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE
        trusTeeV2 = TrusTeeV2Methodology.getDefaultInstance()
      }
    }

    @BeforeClass
    @JvmStatic
    fun initConfig() {
      TrusTeeProtocolConfig.setForTest(
        InternalProtocolConfig.TrusTee.getDefaultInstance(),
        AGGREGATOR_DUCHY_ID,
      )
    }
  }
}
