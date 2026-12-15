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

package org.wfanet.measurement.kingdom.service.system.v1alpha

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp
import com.google.protobuf.util.Timestamps
import com.google.type.interval
import io.grpc.Status
import io.grpc.StatusRuntimeException
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.inOrder
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.api.v2alpha.EncryptionPublicKey as PublicEncryptionPublicKey
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.MultimeasurementResultKt.QueryResultKt.cell
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.MultimeasurementResultKt.queryResult
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.multimeasurementResult
import org.wfanet.measurement.api.v2alpha.MeasurementKt.result as measurementResult
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.NoiseMechanism as PublicNoiseMechanism
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt
import org.wfanet.measurement.api.v2alpha.TrusTeeV2Methodology
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.encryptionPublicKey as publicEncryptionPublicKey
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.api.v2alpha.populationAttributeValue as publicPopulationAttributeValue
import org.wfanet.measurement.api.v2alpha.requisitionSpec
import org.wfanet.measurement.common.HexString
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.crypto.Hashing
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.identity.DuchyIdentity
import org.wfanet.measurement.common.identity.externalIdToApiId
import org.wfanet.measurement.common.identity.testing.DuchyIdSetter
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.testing.captureFirst
import org.wfanet.measurement.common.testing.verifyProtoArgument
import org.wfanet.measurement.internal.kingdom.BaseVectorSpecKt
import org.wfanet.measurement.internal.kingdom.ComputationParticipant as InternalComputationParticipant
import org.wfanet.measurement.internal.kingdom.DuchyProtocolConfigKt
import org.wfanet.measurement.internal.kingdom.DuchyProtocolConfigKt.LiquidLegionsV2Kt.mpcNoise
import org.wfanet.measurement.internal.kingdom.EncryptionPublicKey
import org.wfanet.measurement.internal.kingdom.GetMeasurementByComputationIdRequest
import org.wfanet.measurement.internal.kingdom.Measurement as InternalMeasurement
import org.wfanet.measurement.internal.kingdom.MeasurementKt.resultInfo
import org.wfanet.measurement.internal.kingdom.MeasurementsGrpcKt.MeasurementsCoroutineImplBase as InternalMeasurementsCoroutineService
import org.wfanet.measurement.internal.kingdom.MeasurementsGrpcKt.MeasurementsCoroutineStub as InternalMeasurementsCoroutineStub
import org.wfanet.measurement.internal.kingdom.MultiMeasurementResultKt as InternalMultiMeasurementResultKt
import org.wfanet.measurement.internal.kingdom.PopulationDetailsKt
import org.wfanet.measurement.internal.kingdom.PopulationDetailsKt.PopulationSpecKt as InternalPopulationSpecKt
import org.wfanet.measurement.internal.kingdom.PopulationsGrpcKt.PopulationsCoroutineImplBase as InternalPopulationsCoroutineService
import org.wfanet.measurement.internal.kingdom.PopulationsGrpcKt.PopulationsCoroutineStub as InternalPopulationsCoroutineStub
import org.wfanet.measurement.internal.kingdom.ProtocolConfig
import org.wfanet.measurement.internal.kingdom.ProtocolConfig.NoiseMechanism as InternalNoiseMechanism
import org.wfanet.measurement.internal.kingdom.ProtocolConfigKt
import org.wfanet.measurement.internal.kingdom.ProtocolConfigKt.TrusTeeKt.resultMinimumThresholds as internalTrusTeeResultMinimumThresholds
import org.wfanet.measurement.internal.kingdom.Requisition as InternalRequisition
import org.wfanet.measurement.internal.kingdom.RequisitionKt as InternalRequisitionKt
import org.wfanet.measurement.internal.kingdom.SetMeasurementResultRequest
import org.wfanet.measurement.internal.kingdom.StreamMeasurementsRequest
import org.wfanet.measurement.internal.kingdom.StreamMeasurementsRequestKt
import org.wfanet.measurement.internal.kingdom.StreamMeasurementsRequestKt.filter
import org.wfanet.measurement.internal.kingdom.TrusTeeParams
import org.wfanet.measurement.internal.kingdom.baseVectorSpec
import org.wfanet.measurement.internal.kingdom.computationKey
import org.wfanet.measurement.internal.kingdom.computationParticipantDetails
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.internal.kingdom.differentialPrivacyParams as internalDifferentialPrivacyParams
import org.wfanet.measurement.internal.kingdom.duchyProtocolConfig
import org.wfanet.measurement.internal.kingdom.encryptionPublicKey
import org.wfanet.measurement.internal.kingdom.getMeasurementByComputationIdRequest
import org.wfanet.measurement.internal.kingdom.getPopulationRequest
import org.wfanet.measurement.internal.kingdom.liquidLegionsSketchParams
import org.wfanet.measurement.internal.kingdom.liquidLegionsV2Params
import org.wfanet.measurement.internal.kingdom.measurement as internalMeasurement
import org.wfanet.measurement.internal.kingdom.measurementDetails
import org.wfanet.measurement.internal.kingdom.modelLineKey
import org.wfanet.measurement.internal.kingdom.multiMeasurementResult as internalMultiMeasurementResult
import org.wfanet.measurement.internal.kingdom.population as internalPopulation
import org.wfanet.measurement.internal.kingdom.populationAttributeValue as internalPopulationAttributeValue
import org.wfanet.measurement.internal.kingdom.populationDetails
import org.wfanet.measurement.internal.kingdom.populationKey
import org.wfanet.measurement.internal.kingdom.protocolConfig
import org.wfanet.measurement.internal.kingdom.query as internalQuery
import org.wfanet.measurement.internal.kingdom.requisitionDetails
import org.wfanet.measurement.internal.kingdom.setMeasurementResultRequest
import org.wfanet.measurement.internal.kingdom.streamMeasurementsRequest
import org.wfanet.measurement.internal.kingdom.vectorSet as internalVectorSet
import org.wfanet.measurement.internal.kingdom.vidSamplingInterval
import org.wfanet.measurement.kingdom.service.api.v2alpha.toMultimeasurementResult
import org.wfanet.measurement.system.v1alpha.Computation
import org.wfanet.measurement.system.v1alpha.Computation.MpcProtocolConfig.NoiseMechanism
import org.wfanet.measurement.system.v1alpha.ComputationKey
import org.wfanet.measurement.system.v1alpha.ComputationKt.MpcProtocolConfigKt
import org.wfanet.measurement.system.v1alpha.ComputationKt.MpcProtocolConfigKt.TrusTeeKt.resultMinimumThresholds as systemTrusTeeResultMinimumThresholds
import org.wfanet.measurement.system.v1alpha.ComputationKt.MpcProtocolConfigKt.trusTee as systemTrusTee
import org.wfanet.measurement.system.v1alpha.ComputationKt.mpcProtocolConfig
import org.wfanet.measurement.system.v1alpha.ComputationParticipant
import org.wfanet.measurement.system.v1alpha.ComputationParticipantKt
import org.wfanet.measurement.system.v1alpha.ComputationParticipantKt.RequisitionParamsKt
import org.wfanet.measurement.system.v1alpha.ComputationParticipantKt.requisitionParams
import org.wfanet.measurement.system.v1alpha.GetComputationRequest
import org.wfanet.measurement.system.v1alpha.PopulationSpecKt
import org.wfanet.measurement.system.v1alpha.Requisition
import org.wfanet.measurement.system.v1alpha.SetComputationResultRequest
import org.wfanet.measurement.system.v1alpha.StreamActiveComputationsRequest
import org.wfanet.measurement.system.v1alpha.StreamActiveComputationsResponse
import org.wfanet.measurement.system.v1alpha.computation
import org.wfanet.measurement.system.v1alpha.computationParticipant
import org.wfanet.measurement.system.v1alpha.differentialPrivacyParams
import org.wfanet.measurement.system.v1alpha.getComputationRequest
import org.wfanet.measurement.system.v1alpha.populationSpec
import org.wfanet.measurement.system.v1alpha.query
import org.wfanet.measurement.system.v1alpha.requisition
import org.wfanet.measurement.system.v1alpha.stageAttempt
import org.wfanet.measurement.system.v1alpha.vectorSet

private const val DUCHY_ID: String = "some-duchy-id"
private const val MILL_ID: String = "some-mill-id"
private const val STAGE_ATTEMPT_STAGE = 9
private const val STAGE_ATTEMPT_STAGE_NAME = "a stage"
private const val STAGE_ATTEMPT_ATTEMPT_NUMBER = 1L
private const val DUCHY_ERROR_MESSAGE = "something is wrong."

private const val PUBLIC_API_VERSION = "v2alpha"

private const val EXTERNAL_COMPUTATION_ID = 1L
private const val EXTERNAL_REQUISITION_ID = 2L
private const val EXTERNAL_DATA_PROVIDER_ID = 3L
private const val EXTERNAL_DUCHY_CERTIFICATE_ID = 4L
private const val EXTERNAL_MEASUREMENT_CONSUMER_ID = 5L
private const val EXTERNAL_MEASUREMENT_ID = 6L
private const val NONCE = -7452112597811743614 // Hex: 9894C7134537B482
/** SHA-256 hash of [NONCE] */
private val NONCE_HASH =
  HexString("A4EA9C2984AE1D0F7D0B026B0BB41C136FC0767E29DF40951CFE019B7D9F1CE1")
private val EXTERNAL_COMPUTATION_ID_STRING = externalIdToApiId(EXTERNAL_COMPUTATION_ID)
private val EXTERNAL_REQUISITION_ID_STRING = externalIdToApiId(EXTERNAL_REQUISITION_ID)
private val EXTERNAL_DUCHY_CERTIFICATE_ID_STRING = externalIdToApiId(EXTERNAL_DUCHY_CERTIFICATE_ID)
private val DUCHY_CERTIFICATE_PUBLIC_API_NAME =
  "duchies/$DUCHY_ID/certificates/$EXTERNAL_DUCHY_CERTIFICATE_ID_STRING"
private val SYSTEM_COMPUTATION_NAME = "computations/$EXTERNAL_COMPUTATION_ID_STRING"
private val PUBLIC_MEASUREMENT_NAME =
  "measurementConsumers/${externalIdToApiId(EXTERNAL_MEASUREMENT_CONSUMER_ID)}/" +
    "measurements/${externalIdToApiId(EXTERNAL_MEASUREMENT_ID)}"
private val SYSTEM_COMPUTATION_PARTICIPATE_NAME =
  "computations/$EXTERNAL_COMPUTATION_ID_STRING/participants/$DUCHY_ID"
private val SYSTEM_REQUISITION_NAME =
  "computations/$EXTERNAL_COMPUTATION_ID_STRING/requisitions/$EXTERNAL_REQUISITION_ID_STRING"
private val ENCRYPTED_REQUISITION_SPEC = ByteString.copyFromUtf8("foo")
/** The hash of the above ENCRYPTED_REQUISITION_SPEC. */
private val ENCRYPTED_REQUISITION_SPEC_HASH =
  HexString("2C26B46B68FFC68FF99B453C1D30413413422D706483BFA0F98A5E886266E7AE")

private val MEASUREMENT_SPEC = ByteString.copyFromUtf8("a measurement spec.")
private val DUCHY_ELGAMAL_KEY = ByteString.copyFromUtf8("an elgamal key.")
private val DUCHY_ELGAMAL_KEY_SIGNATURE = ByteString.copyFromUtf8("an elgamal key signature.")
private val RESULT_PUBLIC_KEY = ByteString.copyFromUtf8("result public key.")
private val ENCRYPTED_RESULT = ByteString.copyFromUtf8("encrypted result.")
private val PUBLIC_MULTI_MEASUREMENT_RESULT = multimeasurementResult {
  queryResults += queryResult {
    queryId = "query-1"
    groupingPaths += "person.age_group"
    maxFrequency = 5
    cells += cell {
      attributeValues += publicPopulationAttributeValue { enumValue = "YEARS_18_TO_34" }
      reach = 100
      reachVariance = 4.0
      impressions = 250
      impressionVariance = 9.0
      frequencyBins += listOf(60L, 25L, 10L, 5L, 0L)
      frequencyBinVariance += listOf(1.0, 1.0, 1.0, 1.0, 1.0)
      populationSize = 10_000
    }
    cells += cell {
      attributeValues += publicPopulationAttributeValue { enumValue = "YEARS_35_TO_54" }
      frequencyBins += listOf(0L, 0L, 0L, 0L, 0L)
      suppressed = true
      populationSize = 8_000
    }
    reachNoiseMechanism = PublicNoiseMechanism.CONTINUOUS_GAUSSIAN
    frequencyNoiseMechanism = PublicNoiseMechanism.CONTINUOUS_GAUSSIAN
    trusTeeV2 = TrusTeeV2Methodology.getDefaultInstance()
  }
}
private val MULTI_MEASUREMENT_RESULT =
  measurementResult { multimeasurementResult = PUBLIC_MULTI_MEASUREMENT_RESULT }.toByteString()
private val INTERNAL_MULTI_MEASUREMENT_RESULT = internalMultiMeasurementResult {
  queryResults +=
    InternalMultiMeasurementResultKt.queryResult {
      queryId = "query-1"
      groupingPaths += "person.age_group"
      maxFrequency = 5
      cells +=
        InternalMultiMeasurementResultKt.QueryResultKt.cell {
          attributeValues += internalPopulationAttributeValue { enumValue = "YEARS_18_TO_34" }
          reach = 100
          reachVariance = 4.0
          impressions = 250
          impressionVariance = 9.0
          frequencyBins += listOf(60L, 25L, 10L, 5L, 0L)
          frequencyBinVariance += listOf(1.0, 1.0, 1.0, 1.0, 1.0)
          populationSize = 10_000
        }
      cells +=
        InternalMultiMeasurementResultKt.QueryResultKt.cell {
          attributeValues += internalPopulationAttributeValue { enumValue = "YEARS_35_TO_54" }
          frequencyBins += listOf(0L, 0L, 0L, 0L, 0L)
          suppressed = true
          populationSize = 8_000
        }
      reachNoiseMechanism = ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN
      frequencyNoiseMechanism = ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN
    }
}

private val INTERNAL_REQUISITION =
  InternalRequisition.newBuilder()
    .apply {
      externalComputationId = EXTERNAL_COMPUTATION_ID
      externalRequisitionId = EXTERNAL_REQUISITION_ID
      externalDataProviderId = EXTERNAL_DATA_PROVIDER_ID
      externalFulfillingDuchyId = DUCHY_ID
      state = InternalRequisition.State.FULFILLED
      detailsBuilder.apply {
        encryptedRequisitionSpec = ENCRYPTED_REQUISITION_SPEC
        nonceHash = NONCE_HASH.bytes
        nonce = NONCE
      }
    }
    .build()

private val INTERNAL_COMPUTATION_PARTICIPANT =
  InternalComputationParticipant.newBuilder()
    .apply {
      externalDuchyId = DUCHY_ID
      externalComputationId = EXTERNAL_COMPUTATION_ID
      state = InternalComputationParticipant.State.FAILED
      updateTimeBuilder.apply {
        seconds = 123
        nanos = 456
      }
      detailsBuilder.apply {
        liquidLegionsV2Builder.apply {
          elGamalPublicKey = DUCHY_ELGAMAL_KEY
          elGamalPublicKeySignature = DUCHY_ELGAMAL_KEY_SIGNATURE
        }
      }
      apiVersion = PUBLIC_API_VERSION
      duchyCertificateBuilder.apply { externalCertificateId = EXTERNAL_DUCHY_CERTIFICATE_ID }
      failureLogEntryBuilder.apply {
        externalDuchyId = DUCHY_ID
        detailsBuilder.apply {
          duchyChildReferenceId = MILL_ID
          stageAttemptBuilder.apply {
            stage = STAGE_ATTEMPT_STAGE
            stageName = STAGE_ATTEMPT_STAGE_NAME
            attemptNumber = STAGE_ATTEMPT_ATTEMPT_NUMBER
            stageStartTimeBuilder.apply {
              seconds = 100
              nanos = 200
            }
          }
          logEntryBuilder.apply {
            detailsBuilder.apply {
              logMessage = DUCHY_ERROR_MESSAGE
              errorBuilder.errorTimeBuilder.apply {
                seconds = 1001
                nanos = 2002
              }
            }
          }
        }
      }
    }
    .build()

private val INTERNAL_RO_LLV2_COMPUTATION_PARTICIPANT =
  INTERNAL_COMPUTATION_PARTICIPANT.copy {
    details = computationParticipantDetails {
      reachOnlyLiquidLegionsV2 = liquidLegionsV2Params {
        elGamalPublicKey = DUCHY_ELGAMAL_KEY
        elGamalPublicKeySignature = DUCHY_ELGAMAL_KEY_SIGNATURE
      }
    }
  }

private val INTERNAL_MEASUREMENT = internalMeasurement {
  externalComputationId = EXTERNAL_COMPUTATION_ID
  externalMeasurementConsumerId = EXTERNAL_MEASUREMENT_CONSUMER_ID
  externalMeasurementId = EXTERNAL_MEASUREMENT_ID
  state = InternalMeasurement.State.FAILED
  details = measurementDetails {
    apiVersion = PUBLIC_API_VERSION
    measurementSpec = MEASUREMENT_SPEC
    duchyProtocolConfig = duchyProtocolConfig {
      liquidLegionsV2 =
        DuchyProtocolConfigKt.liquidLegionsV2 {
          mpcNoise = mpcNoise {
            blindedHistogramNoise = internalDifferentialPrivacyParams {
              epsilon = 1.1
              delta = 2.1
            }
            noiseForPublisherNoise = internalDifferentialPrivacyParams {
              epsilon = 3.1
              delta = 4.1
            }
          }
        }
    }
    protocolConfig = protocolConfig {
      liquidLegionsV2 =
        ProtocolConfigKt.liquidLegionsV2 {
          sketchParams = liquidLegionsSketchParams {
            decayRate = 10.0
            maxSize = 100
            samplingIndicatorSize = 1000
          }
          ellipticCurveId = 123
          noiseMechanism = InternalNoiseMechanism.GEOMETRIC
        }
    }
  }
  results += resultInfo {
    externalAggregatorDuchyId = DUCHY_ID
    externalCertificateId = EXTERNAL_DUCHY_CERTIFICATE_ID
    encryptedResult = ENCRYPTED_RESULT
    apiVersion = PUBLIC_API_VERSION
  }
  computationParticipants += INTERNAL_COMPUTATION_PARTICIPANT
  requisitions += INTERNAL_REQUISITION
}

private val INTERNAL_RO_LLV2_MEASUREMENT =
  INTERNAL_MEASUREMENT.copy {
    details = measurementDetails {
      apiVersion = PUBLIC_API_VERSION
      measurementSpec = MEASUREMENT_SPEC
      duchyProtocolConfig = duchyProtocolConfig {
        reachOnlyLiquidLegionsV2 =
          DuchyProtocolConfigKt.liquidLegionsV2 {
            mpcNoise = mpcNoise {
              blindedHistogramNoise = internalDifferentialPrivacyParams {
                epsilon = 1.1
                delta = 2.1
              }
              noiseForPublisherNoise = internalDifferentialPrivacyParams {
                epsilon = 3.1
                delta = 4.1
              }
            }
          }
      }
      protocolConfig = protocolConfig {
        reachOnlyLiquidLegionsV2 =
          ProtocolConfigKt.liquidLegionsV2 {
            sketchParams = liquidLegionsSketchParams {
              decayRate = 10.0
              maxSize = 100
              samplingIndicatorSize = 1000
            }
            ellipticCurveId = 123
            noiseMechanism = InternalNoiseMechanism.GEOMETRIC
          }
      }
    }
    computationParticipants.clear()
    computationParticipants += INTERNAL_RO_LLV2_COMPUTATION_PARTICIPANT
  }

private val INTERNAL_TRUS_TEE_COMPUTATION_PARTICIPANT =
  INTERNAL_COMPUTATION_PARTICIPANT.copy {
    details = computationParticipantDetails { trusTee = TrusTeeParams.getDefaultInstance() }
  }

private val INTERNAL_TRUS_TEE_MEASUREMENT =
  INTERNAL_MEASUREMENT.copy {
    details = measurementDetails {
      apiVersion = PUBLIC_API_VERSION
      measurementSpec = MEASUREMENT_SPEC
      duchyProtocolConfig = duchyProtocolConfig {}
      protocolConfig = protocolConfig {
        trusTee =
          ProtocolConfigKt.trusTee {
            noiseMechanism = InternalNoiseMechanism.CONTINUOUS_GAUSSIAN
            resultMinimumThresholds = internalTrusTeeResultMinimumThresholds {
              minImpressions = 10
              minUsers = 5
            }
          }
      }
    }
    computationParticipants.clear()
    computationParticipants += INTERNAL_TRUS_TEE_COMPUTATION_PARTICIPANT
  }

private val QUERY = query {
  id = "a query"
  summands = vectorSet { baseVectors += 1 }
  maxFrequency = 10
}
private val INTERNAL_QUERY = internalQuery {
  id = QUERY.id
  summands = internalVectorSet { baseVectors += QUERY.summands.baseVectorsList }
  maxFrequency = QUERY.maxFrequency
}

private const val EXTERNAL_MODEL_PROVIDER_ID = 8L
private const val EXTERNAL_MODEL_SUITE_ID = 9L
private const val EXTERNAL_MODEL_LINE_ID = 10L
private const val EXTERNAL_POPULATION_ID = 12L
private val MODEL_LINE_NAME =
  "modelProviders/${externalIdToApiId(EXTERNAL_MODEL_PROVIDER_ID)}/" +
    "modelSuites/${externalIdToApiId(EXTERNAL_MODEL_SUITE_ID)}/" +
    "modelLines/${externalIdToApiId(EXTERNAL_MODEL_LINE_ID)}"
private const val EXTERNAL_EVENT_GROUP_ID = 13L
private const val EVENT_FILTER = "video_ad.viewed == true"
private val COLLECTION_INTERVAL = interval {
  startTime = timestamp { seconds = 100 }
  endTime = timestamp { seconds = 200 }
}
private val PUBLIC_KEY = publicEncryptionPublicKey {
  format = PublicEncryptionPublicKey.Format.TINK_KEYSET
  data = ByteString.copyFromUtf8("public key")
}
private val INTERNAL_PUBLIC_KEY = encryptionPublicKey {
  format = EncryptionPublicKey.Format.TINK_KEYSET
  data = PUBLIC_KEY.data
}
private val MULTI_MEASUREMENT_SPEC = measurementSpec {
  measurementPublicKey = PUBLIC_KEY.pack()
  multi = MeasurementSpec.MultiMeasurementSpec.getDefaultInstance()
  vidSamplingInterval = MeasurementSpecKt.vidSamplingInterval { width = 1.0f }
  modelLine = MODEL_LINE_NAME
}
private val PLAINTEXT_REQUISITION_SPEC = requisitionSpec {
  measurementPublicKey = PUBLIC_KEY.pack()
  events =
    RequisitionSpecKt.events {
      eventGroups +=
        RequisitionSpecKt.eventGroupEntry {
          key =
            "dataProviders/${externalIdToApiId(EXTERNAL_DATA_PROVIDER_ID)}/" +
              "eventGroups/${externalIdToApiId(EXTERNAL_EVENT_GROUP_ID)}"
          value =
            RequisitionSpecKt.EventGroupEntryKt.value {
              collectionInterval = COLLECTION_INTERVAL
              filter = RequisitionSpecKt.eventFilter { expression = EVENT_FILTER }
            }
        }
    }
}

private val POPULATION_ATTRIBUTE: ProtoAny = ProtoAny.pack(timestamp { seconds = 42 })
private val INTERNAL_POPULATION = internalPopulation {
  externalDataProviderId = EXTERNAL_DATA_PROVIDER_ID
  externalPopulationId = EXTERNAL_POPULATION_ID
  details = populationDetails {
    populationSpec =
      PopulationDetailsKt.populationSpec {
        subpopulations +=
          InternalPopulationSpecKt.subPopulation {
            vidRanges +=
              InternalPopulationSpecKt.vidRange {
                startVid = 1L
                endVidInclusive = 100L
              }
            attributes += POPULATION_ATTRIBUTE
          }
      }
  }
}
private val SYSTEM_POPULATION_SPEC = populationSpec {
  subpopulations +=
    PopulationSpecKt.subPopulation {
      attributes += POPULATION_ATTRIBUTE
      vidRanges +=
        PopulationSpecKt.vidRange {
          startVid = 1L
          endVidInclusive = 100L
        }
    }
}

private val INTERNAL_TRUS_TEE_V2_MEASUREMENT =
  INTERNAL_TRUS_TEE_MEASUREMENT.copy {
    details =
      details.copy {
        clearMeasurementSpec()
        vidSamplingInterval = vidSamplingInterval { width = 1.0f }
        measurementPublicKey = INTERNAL_PUBLIC_KEY
        protocolConfig = protocolConfig {
          trusTeeV2 = ProtocolConfig.TrusTeeV2.getDefaultInstance()
        }
        queries += INTERNAL_QUERY
      }
    modelLine = modelLineKey {
      externalModelProviderId = EXTERNAL_MODEL_PROVIDER_ID
      externalModelSuiteId = EXTERNAL_MODEL_SUITE_ID
      externalModelLineId = EXTERNAL_MODEL_LINE_ID
    }
    population = populationKey {
      externalDataProviderId = EXTERNAL_DATA_PROVIDER_ID
      externalPopulationId = EXTERNAL_POPULATION_ID
    }
    requisitions.clear()
    requisitions +=
      INTERNAL_REQUISITION.copy {
        parentMeasurement =
          InternalRequisitionKt.parentMeasurement {
            apiVersion = PUBLIC_API_VERSION
            measurementPublicKey = INTERNAL_PUBLIC_KEY
          }
        details = requisitionDetails {
          baseVectorSpec = baseVectorSpec {
            eventGroups +=
              BaseVectorSpecKt.eventGroupEntry {
                externalEventGroupId = EXTERNAL_EVENT_GROUP_ID
                collectionInterval = COLLECTION_INTERVAL
                filter = EVENT_FILTER
              }
          }
        }
        vectorIndex = 1
      }
  }

@RunWith(JUnit4::class)
class ComputationsServiceTest {
  @get:Rule val duchyIdSetter = DuchyIdSetter(DUCHY_ID)

  private val duchyIdProvider = { DuchyIdentity(DUCHY_ID) }

  private val internalMeasurementsServiceMock: InternalMeasurementsCoroutineService = mockService()
  private val internalPopulationsServiceMock: InternalPopulationsCoroutineService = mockService {
    onBlocking { getPopulation(any()) }.thenReturn(INTERNAL_POPULATION)
  }

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(internalMeasurementsServiceMock)
    addService(internalPopulationsServiceMock)
  }

  private val service =
    ComputationsService(
      InternalMeasurementsCoroutineStub(grpcTestServerRule.channel),
      InternalPopulationsCoroutineStub(grpcTestServerRule.channel),
      duchyIdentityProvider = duchyIdProvider,
    )
  private lateinit var openTelemetry: OpenTelemetrySdk
  private lateinit var spanExporter: InMemorySpanExporter

  @Before
  fun initTelemetry() {
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    spanExporter = InMemorySpanExporter.create()
    openTelemetry =
      OpenTelemetrySdk.builder()
        .setTracerProvider(
          SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        )
        .buildAndRegisterGlobal()
  }

  @After
  fun cleanupTelemetry() {
    openTelemetry.close()
  }

  @Test
  fun `get llv2 computation successfully`() = runBlocking {
    whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
      .thenReturn(INTERNAL_MEASUREMENT)

    val request =
      GetComputationRequest.newBuilder().apply { name = SYSTEM_COMPUTATION_NAME }.build()

    val response = service.getComputation(request)

    assertThat(response)
      .isEqualTo(
        Computation.newBuilder()
          .apply {
            name = SYSTEM_COMPUTATION_NAME
            measurement = PUBLIC_MEASUREMENT_NAME
            publicApiVersion = PUBLIC_API_VERSION
            measurementSpec = MEASUREMENT_SPEC
            state = Computation.State.FAILED
            aggregatorCertificate = DUCHY_CERTIFICATE_PUBLIC_API_NAME
            encryptedResult = ENCRYPTED_RESULT
            mpcProtocolConfigBuilder.liquidLegionsV2Builder.apply {
              sketchParamsBuilder.apply {
                decayRate = 10.0
                maxSize = 100
              }
              mpcNoiseBuilder.apply {
                blindedHistogramNoiseBuilder.apply {
                  epsilon = 1.1
                  delta = 2.1
                }
                publisherNoiseBuilder.apply {
                  epsilon = 3.1
                  delta = 4.1
                }
              }
              ellipticCurveId = 123
              noiseMechanism = NoiseMechanism.GEOMETRIC
            }
            addRequisitions(
              Requisition.newBuilder().apply {
                name = SYSTEM_REQUISITION_NAME
                state = Requisition.State.FULFILLED
                requisitionSpecHash = ENCRYPTED_REQUISITION_SPEC_HASH.bytes
                nonceHash = NONCE_HASH.bytes
                fulfillingComputationParticipant = SYSTEM_COMPUTATION_PARTICIPATE_NAME
                nonce = NONCE
              }
            )
            addComputationParticipants(
              ComputationParticipant.newBuilder().apply {
                name = SYSTEM_COMPUTATION_PARTICIPATE_NAME
                state = ComputationParticipant.State.FAILED
                updateTimeBuilder.apply {
                  seconds = 123
                  nanos = 456
                }
                requisitionParamsBuilder.apply {
                  duchyCertificate = DUCHY_CERTIFICATE_PUBLIC_API_NAME
                  liquidLegionsV2Builder.apply {
                    elGamalPublicKey = DUCHY_ELGAMAL_KEY
                    elGamalPublicKeySignature = DUCHY_ELGAMAL_KEY_SIGNATURE
                  }
                }
                failureBuilder.apply {
                  participantChildReferenceId = MILL_ID
                  errorMessage = DUCHY_ERROR_MESSAGE
                  errorTimeBuilder.apply {
                    seconds = 1001
                    nanos = 2002
                  }
                  stageAttemptBuilder.apply {
                    stage = STAGE_ATTEMPT_STAGE
                    stageName = STAGE_ATTEMPT_STAGE_NAME
                    attemptNumber = STAGE_ATTEMPT_ATTEMPT_NUMBER
                    stageStartTimeBuilder.apply {
                      seconds = 100
                      nanos = 200
                    }
                  }
                }
              }
            )
          }
          .build()
      )
    verifyProtoArgument(
        internalMeasurementsServiceMock,
        InternalMeasurementsCoroutineService::getMeasurementByComputationId,
      )
      .isEqualTo(
        GetMeasurementByComputationIdRequest.newBuilder()
          .apply { externalComputationId = EXTERNAL_COMPUTATION_ID }
          .build()
      )
  }

  @Test
  fun `get rollv2 computation successfully`() = runBlocking {
    whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
      .thenReturn(INTERNAL_RO_LLV2_MEASUREMENT)

    val request = getComputationRequest { name = SYSTEM_COMPUTATION_NAME }

    val response = service.getComputation(request)

    assertThat(response)
      .isEqualTo(
        computation {
          name = SYSTEM_COMPUTATION_NAME
          measurement = PUBLIC_MEASUREMENT_NAME
          publicApiVersion = PUBLIC_API_VERSION
          measurementSpec = MEASUREMENT_SPEC
          state = Computation.State.FAILED
          aggregatorCertificate = DUCHY_CERTIFICATE_PUBLIC_API_NAME
          encryptedResult = ENCRYPTED_RESULT
          mpcProtocolConfig = mpcProtocolConfig {
            reachOnlyLiquidLegionsV2 =
              MpcProtocolConfigKt.liquidLegionsV2 {
                sketchParams =
                  MpcProtocolConfigKt.LiquidLegionsV2Kt.liquidLegionsSketchParams {
                    decayRate = 10.0
                    maxSize = 100
                  }
                mpcNoise =
                  MpcProtocolConfigKt.LiquidLegionsV2Kt.mpcNoise {
                    blindedHistogramNoise = differentialPrivacyParams {
                      epsilon = 1.1
                      delta = 2.1
                    }
                    publisherNoise = differentialPrivacyParams {
                      epsilon = 3.1
                      delta = 4.1
                    }
                  }
                ellipticCurveId = 123
                noiseMechanism = NoiseMechanism.GEOMETRIC
              }
          }
          requisitions += requisition {
            name = SYSTEM_REQUISITION_NAME
            state = Requisition.State.FULFILLED
            requisitionSpecHash = ENCRYPTED_REQUISITION_SPEC_HASH.bytes
            nonceHash = NONCE_HASH.bytes
            fulfillingComputationParticipant = SYSTEM_COMPUTATION_PARTICIPATE_NAME
            nonce = NONCE
          }
          computationParticipants += computationParticipant {
            name = SYSTEM_COMPUTATION_PARTICIPATE_NAME
            state = ComputationParticipant.State.FAILED
            updateTime = timestamp {
              seconds = 123
              nanos = 456
            }
            requisitionParams = requisitionParams {
              duchyCertificate = DUCHY_CERTIFICATE_PUBLIC_API_NAME
              reachOnlyLiquidLegionsV2 =
                RequisitionParamsKt.liquidLegionsV2 {
                  elGamalPublicKey = DUCHY_ELGAMAL_KEY
                  elGamalPublicKeySignature = DUCHY_ELGAMAL_KEY_SIGNATURE
                }
            }
            failure =
              ComputationParticipantKt.failure {
                participantChildReferenceId = MILL_ID
                errorMessage = DUCHY_ERROR_MESSAGE
                errorTime = timestamp {
                  seconds = 1001
                  nanos = 2002
                }
                stageAttempt = stageAttempt {
                  stage = STAGE_ATTEMPT_STAGE
                  stageName = STAGE_ATTEMPT_STAGE_NAME
                  attemptNumber = STAGE_ATTEMPT_ATTEMPT_NUMBER
                  stageStartTime = timestamp {
                    seconds = 100
                    nanos = 200
                  }
                }
              }
          }
        }
      )
    verifyProtoArgument(
        internalMeasurementsServiceMock,
        InternalMeasurementsCoroutineService::getMeasurementByComputationId,
      )
      .isEqualTo(
        getMeasurementByComputationIdRequest { externalComputationId = EXTERNAL_COMPUTATION_ID }
      )
  }

  @Test
  fun `get trustee computation with resultMinimumThresholds successfully`() = runBlocking {
    whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
      .thenReturn(INTERNAL_TRUS_TEE_MEASUREMENT)

    val request = getComputationRequest { name = SYSTEM_COMPUTATION_NAME }

    val response = service.getComputation(request)

    assertThat(response)
      .isEqualTo(
        computation {
          name = SYSTEM_COMPUTATION_NAME
          measurement = PUBLIC_MEASUREMENT_NAME
          publicApiVersion = PUBLIC_API_VERSION
          measurementSpec = MEASUREMENT_SPEC
          state = Computation.State.FAILED
          aggregatorCertificate = DUCHY_CERTIFICATE_PUBLIC_API_NAME
          encryptedResult = ENCRYPTED_RESULT
          mpcProtocolConfig = mpcProtocolConfig {
            trusTee = systemTrusTee {
              noiseMechanism = NoiseMechanism.CONTINUOUS_GAUSSIAN
              resultMinimumThresholds = systemTrusTeeResultMinimumThresholds {
                minImpressions = 10
                minUsers = 5
              }
            }
          }
          requisitions += requisition {
            name = SYSTEM_REQUISITION_NAME
            state = Requisition.State.FULFILLED
            requisitionSpecHash = ENCRYPTED_REQUISITION_SPEC_HASH.bytes
            nonceHash = NONCE_HASH.bytes
            fulfillingComputationParticipant = SYSTEM_COMPUTATION_PARTICIPATE_NAME
            nonce = NONCE
          }
          computationParticipants += computationParticipant {
            name = SYSTEM_COMPUTATION_PARTICIPATE_NAME
            state = ComputationParticipant.State.FAILED
            updateTime = timestamp {
              seconds = 123
              nanos = 456
            }
            requisitionParams = requisitionParams {
              duchyCertificate = DUCHY_CERTIFICATE_PUBLIC_API_NAME
              trusTee = ComputationParticipant.RequisitionParams.TrusTee.getDefaultInstance()
            }
            failure =
              ComputationParticipantKt.failure {
                participantChildReferenceId = MILL_ID
                errorMessage = DUCHY_ERROR_MESSAGE
                errorTime = timestamp {
                  seconds = 1001
                  nanos = 2002
                }
                stageAttempt = stageAttempt {
                  stage = STAGE_ATTEMPT_STAGE
                  stageName = STAGE_ATTEMPT_STAGE_NAME
                  attemptNumber = STAGE_ATTEMPT_ATTEMPT_NUMBER
                  stageStartTime = timestamp {
                    seconds = 100
                    nanos = 200
                  }
                }
              }
          }
        }
      )
  }

  @Test
  fun `getComputation returns queries and base vector requisitions for TrusTEE v2`() =
    runBlocking<Unit> {
      whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
        .thenReturn(INTERNAL_TRUS_TEE_V2_MEASUREMENT)

      val request = getComputationRequest { name = SYSTEM_COMPUTATION_NAME }

      val response = service.getComputation(request)

      assertThat(response.mpcProtocolConfig.hasTrusTeeV2()).isTrue()
      assertThat(MeasurementSpec.parseFrom(response.measurementSpec))
        .isEqualTo(MULTI_MEASUREMENT_SPEC)
      assertThat(response.multimeasurement.queriesList).containsExactly(QUERY)
      assertThat(response.multimeasurement.populationSpec).isEqualTo(SYSTEM_POPULATION_SPEC)
      assertThat(response.requisitionsList)
        .containsExactly(
          requisition {
            name = SYSTEM_REQUISITION_NAME
            state = Requisition.State.FULFILLED
            requisitionSpecHash = Hashing.hashSha256(PLAINTEXT_REQUISITION_SPEC.toByteString())
            fulfillingComputationParticipant = SYSTEM_COMPUTATION_PARTICIPATE_NAME
            vectorIndex = 1
          }
        )
    }

  @Test
  fun `getComputation reads the pinned TrusTEE v2 Population`() = runBlocking {
    whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
      .thenReturn(INTERNAL_TRUS_TEE_V2_MEASUREMENT)

    service.getComputation(getComputationRequest { name = SYSTEM_COMPUTATION_NAME })

    verifyProtoArgument(
        internalPopulationsServiceMock,
        InternalPopulationsCoroutineService::getPopulation,
      )
      .isEqualTo(
        getPopulationRequest {
          externalDataProviderId = EXTERNAL_DATA_PROVIDER_ID
          externalPopulationId = EXTERNAL_POPULATION_ID
        }
      )
  }

  @Test
  fun `getComputation reads each pinned TrusTEE v2 Population once`() = runBlocking {
    whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
      .thenReturn(INTERNAL_TRUS_TEE_V2_MEASUREMENT)

    service.getComputation(getComputationRequest { name = SYSTEM_COMPUTATION_NAME })
    val computation =
      service.getComputation(getComputationRequest { name = SYSTEM_COMPUTATION_NAME })

    verify(internalPopulationsServiceMock, times(1)).getPopulation(any())
    assertThat(computation.multimeasurement.populationSpec).isEqualTo(SYSTEM_POPULATION_SPEC)
  }

  @Test
  fun `getComputation throws FAILED_PRECONDITION when TrusTEE v2 population is not found`() =
    runBlocking {
      whenever(internalPopulationsServiceMock.getPopulation(any()))
        .thenThrow(Status.NOT_FOUND.asRuntimeException())
      whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
        .thenReturn(INTERNAL_TRUS_TEE_V2_MEASUREMENT)

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.getComputation(getComputationRequest { name = SYSTEM_COMPUTATION_NAME })
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    }

  @Test
  fun `stream active computations successfully`() = runBlocking {
    var calls = 0L
    fun nextMeasurement() =
      INTERNAL_MEASUREMENT.toBuilder()
        .apply {
          externalComputationId = 100 + calls
          updateTimeBuilder.seconds = 1000 + calls
          ++calls
        }
        .build()

    fun expectedResponse(id: Long) =
      StreamActiveComputationsResponse.newBuilder()
        .apply { computationBuilder.name = ComputationKey(externalIdToApiId(id)).toName() }
        .build()

    whenever(internalMeasurementsServiceMock.streamMeasurements(any())).thenAnswer {
      flowOf(nextMeasurement(), nextMeasurement())
    }

    val flow =
      service.streamActiveComputations(StreamActiveComputationsRequest.getDefaultInstance())

    assertThat(flow.take(5).toList())
      .comparingExpectedFieldsOnly()
      .containsExactly(
        expectedResponse(100),
        expectedResponse(101),
        expectedResponse(102),
        expectedResponse(103),
        expectedResponse(104),
      )
      .inOrder()

    fun expectedStreamMeasurementsRequest(
      lastSeenUpdateTimeSeconds: Long,
      lastSeenExternalComputationId: Long,
    ): StreamMeasurementsRequest = streamMeasurementsRequest {
      measurementView = InternalMeasurement.View.COMPUTATION
      filter = filter {
        states +=
          listOf(
            InternalMeasurement.State.PENDING_REQUISITION_PARAMS,
            InternalMeasurement.State.PENDING_PARTICIPANT_CONFIRMATION,
            InternalMeasurement.State.PENDING_COMPUTATION,
            InternalMeasurement.State.FAILED,
            InternalMeasurement.State.CANCELLED,
            InternalMeasurement.State.SUCCEEDED,
          )
        externalDuchyId = DUCHY_ID
        if (lastSeenExternalComputationId != 0L) {
          after =
            StreamMeasurementsRequestKt.FilterKt.after {
              updateTime = Timestamps.fromSeconds(lastSeenUpdateTimeSeconds)
              computation = computationKey { externalComputationId = lastSeenExternalComputationId }
            }
        }
      }
      limit = ComputationsService.DEFAULT_STREAMING_LIMIT
    }

    inOrder(internalMeasurementsServiceMock) {
      argumentCaptor<StreamMeasurementsRequest> {
        verify(internalMeasurementsServiceMock, times(3)).streamMeasurements(capture())
        assertThat(allValues)
          .ignoringRepeatedFieldOrder()
          .containsExactly(
            expectedStreamMeasurementsRequest(0, 0),
            expectedStreamMeasurementsRequest(1001, 101),
            expectedStreamMeasurementsRequest(1003, 103),
          )
          .inOrder()
      }
    }
  }

  @Test
  fun `set computation result successfully`() = runBlocking {
    whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
      .thenReturn(INTERNAL_MEASUREMENT)
    whenever(internalMeasurementsServiceMock.setMeasurementResult(any()))
      .thenReturn(INTERNAL_MEASUREMENT)

    val request =
      SetComputationResultRequest.newBuilder()
        .apply {
          name = SYSTEM_COMPUTATION_NAME
          aggregatorCertificate = DUCHY_CERTIFICATE_PUBLIC_API_NAME
          resultPublicKey = RESULT_PUBLIC_KEY
          encryptedResult = ENCRYPTED_RESULT
          publicApiVersion = PUBLIC_API_VERSION
        }
        .build()

    service.setComputationResult(request)

    verifyProtoArgument(
        internalMeasurementsServiceMock,
        InternalMeasurementsCoroutineService::setMeasurementResult,
      )
      .isEqualTo(
        SetMeasurementResultRequest.newBuilder()
          .apply {
            externalComputationId = EXTERNAL_COMPUTATION_ID
            externalAggregatorDuchyId = DUCHY_ID
            externalAggregatorCertificateId = EXTERNAL_DUCHY_CERTIFICATE_ID
            resultPublicKey = RESULT_PUBLIC_KEY
            encryptedResult = ENCRYPTED_RESULT
            publicApiVersion = PUBLIC_API_VERSION
          }
          .build()
      )

    val span = spanExporter.finishedSpanItems.single()
    assertThat(span.name).isEqualTo("kingdom.computation.result_acceptance")
    assertThat(span.attributes.get(ReportTraceAttributes.COMPUTATION_NAME))
      .isEqualTo(SYSTEM_COMPUTATION_NAME)
    assertThat(span.attributes.get(ReportTraceAttributes.MEASUREMENT_NAME))
      .isEqualTo(PUBLIC_MEASUREMENT_NAME)
    assertThat(span.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("accepted")
  }

  @Test
  fun `setComputationResult emits failed lifecycle span when request is invalid`() = runBlocking {
    val request =
      SetComputationResultRequest.newBuilder().apply { name = SYSTEM_COMPUTATION_NAME }.build()

    assertFailsWith<StatusRuntimeException> { service.setComputationResult(request) }

    val span = spanExporter.finishedSpanItems.single()
    assertThat(span.attributes.get(ReportTraceAttributes.COMPUTATION_NAME))
      .isEqualTo(SYSTEM_COMPUTATION_NAME)
    assertThat(span.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("failed")
    assertThat(span.attributes.get(ReportTraceAttributes.ERROR_TYPE))
      .isEqualTo("StatusRuntimeException")
  }

  @Test
  fun `setComputationResult emits failed lifecycle span when internal RPC fails`() = runBlocking {
    whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
      .thenReturn(INTERNAL_MEASUREMENT)
    whenever(internalMeasurementsServiceMock.setMeasurementResult(any()))
      .thenThrow(Status.DEADLINE_EXCEEDED.asRuntimeException())
    val request =
      SetComputationResultRequest.newBuilder()
        .apply {
          name = SYSTEM_COMPUTATION_NAME
          aggregatorCertificate = DUCHY_CERTIFICATE_PUBLIC_API_NAME
          resultPublicKey = RESULT_PUBLIC_KEY
          encryptedResult = ENCRYPTED_RESULT
          publicApiVersion = PUBLIC_API_VERSION
        }
        .build()

    assertFailsWith<StatusRuntimeException> { service.setComputationResult(request) }

    val span = spanExporter.finishedSpanItems.single()
    assertThat(span.attributes.get(ReportTraceAttributes.COMPUTATION_NAME))
      .isEqualTo(SYSTEM_COMPUTATION_NAME)
    assertThat(span.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("failed")
    assertThat(span.attributes.get(ReportTraceAttributes.ERROR_TYPE))
      .isEqualTo("StatusRuntimeException")
  }

  @Test
  fun `setComputationResult sets plaintext result without certificate for TrusTEE v2`() =
    runBlocking {
      whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
        .thenReturn(INTERNAL_TRUS_TEE_V2_MEASUREMENT)
      whenever(internalMeasurementsServiceMock.setMeasurementResult(any()))
        .thenReturn(INTERNAL_TRUS_TEE_V2_MEASUREMENT)
      val request =
        SetComputationResultRequest.newBuilder()
          .apply {
            name = SYSTEM_COMPUTATION_NAME
            result = MULTI_MEASUREMENT_RESULT
            publicApiVersion = PUBLIC_API_VERSION
          }
          .build()

      service.setComputationResult(request)

      verifyProtoArgument(
          internalMeasurementsServiceMock,
          InternalMeasurementsCoroutineService::setMeasurementResult,
        )
        .isEqualTo(
          setMeasurementResultRequest {
            externalComputationId = EXTERNAL_COMPUTATION_ID
            externalAggregatorDuchyId = DUCHY_ID
            multiMeasurementResult = INTERNAL_MULTI_MEASUREMENT_RESULT
            publicApiVersion = PUBLIC_API_VERSION
          }
        )
    }

  @Test
  fun `setComputationResult stores a TrusTEE v2 result that GetMeasurement returns unchanged`() =
    runBlocking {
      whenever(internalMeasurementsServiceMock.getMeasurementByComputationId(any()))
        .thenReturn(INTERNAL_TRUS_TEE_V2_MEASUREMENT)
      whenever(internalMeasurementsServiceMock.setMeasurementResult(any()))
        .thenReturn(INTERNAL_TRUS_TEE_V2_MEASUREMENT)

      service.setComputationResult(
        SetComputationResultRequest.newBuilder()
          .apply {
            name = SYSTEM_COMPUTATION_NAME
            result = MULTI_MEASUREMENT_RESULT
            publicApiVersion = PUBLIC_API_VERSION
          }
          .build()
      )

      val stored: SetMeasurementResultRequest = captureFirst {
        runBlocking { verify(internalMeasurementsServiceMock).setMeasurementResult(capture()) }
      }
      assertThat(stored.multiMeasurementResult.toMultimeasurementResult())
        .isEqualTo(PUBLIC_MULTI_MEASUREMENT_RESULT)
    }

  @Test
  fun `setComputationResult throws INVALID_ARGUMENT when a query result has no methodology`() =
    runBlocking {
      val request =
        SetComputationResultRequest.newBuilder()
          .apply {
            name = SYSTEM_COMPUTATION_NAME
            result =
              measurementResult {
                  multimeasurementResult =
                    PUBLIC_MULTI_MEASUREMENT_RESULT.copy {
                      queryResults[0] = queryResults[0].copy { clearTrusTeeV2() }
                    }
                }
                .toByteString()
            publicApiVersion = PUBLIC_API_VERSION
          }
          .build()

      val exception =
        assertFailsWith<StatusRuntimeException> { service.setComputationResult(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `setComputationResult throws INVALID_ARGUMENT when a noise mechanism is unspecified`() =
    runBlocking {
      val request =
        SetComputationResultRequest.newBuilder()
          .apply {
            name = SYSTEM_COMPUTATION_NAME
            result =
              measurementResult {
                  multimeasurementResult =
                    PUBLIC_MULTI_MEASUREMENT_RESULT.copy {
                      queryResults[0] =
                        queryResults[0].copy {
                          reachNoiseMechanism = PublicNoiseMechanism.NOISE_MECHANISM_UNSPECIFIED
                        }
                    }
                }
                .toByteString()
            publicApiVersion = PUBLIC_API_VERSION
          }
          .build()

      val exception =
        assertFailsWith<StatusRuntimeException> { service.setComputationResult(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `setComputationResult throws INVALID_ARGUMENT when TrusTEE v2 sets encrypted_result`() =
    runBlocking {
      whenever(internalMeasurementsServiceMock.setMeasurementResult(any()))
        .thenThrow(Status.INVALID_ARGUMENT.asRuntimeException())
      val request =
        SetComputationResultRequest.newBuilder()
          .apply {
            name = SYSTEM_COMPUTATION_NAME
            aggregatorCertificate = DUCHY_CERTIFICATE_PUBLIC_API_NAME
            resultPublicKey = RESULT_PUBLIC_KEY
            encryptedResult = ENCRYPTED_RESULT
            publicApiVersion = PUBLIC_API_VERSION
          }
          .build()

      val exception =
        assertFailsWith<StatusRuntimeException> { service.setComputationResult(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `setComputationResult throws INVALID_ARGUMENT when non-TrusTEE v2 sets result`() =
    runBlocking {
      whenever(internalMeasurementsServiceMock.setMeasurementResult(any()))
        .thenThrow(Status.INVALID_ARGUMENT.asRuntimeException())
      val request =
        SetComputationResultRequest.newBuilder()
          .apply {
            name = SYSTEM_COMPUTATION_NAME
            aggregatorCertificate = DUCHY_CERTIFICATE_PUBLIC_API_NAME
            result = MULTI_MEASUREMENT_RESULT
            publicApiVersion = PUBLIC_API_VERSION
          }
          .build()

      val exception =
        assertFailsWith<StatusRuntimeException> { service.setComputationResult(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }
}
