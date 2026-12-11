/*
 * Copyright 2026 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.duration
import com.google.type.date
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionValidationParams
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.NoiseParams.NoiseType
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParamsKt.ImpressionValidationParamsKt.toleranceBand
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParamsKt.impressionValidationParams
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.resultsFulfillerParams

@RunWith(JUnit4::class)
class ResultsFulfillerParamsValidatorTest {
  @Test
  fun `valid params pass validation`() {
    ResultsFulfillerParamsValidator.validate(VALID_PARAMS, DATA_PROVIDER)
  }

  @Test
  fun `data provider must match enclosing config`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(VALID_PARAMS, "dataProviders/other")
      }

    assertThat(exception).hasMessageThat().contains("must match the enclosing data provider")
  }

  @Test
  fun `data provider must be a valid resource name`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(VALID_PARAMS.copy { dataProvider = "edp1" })
      }

    assertThat(exception).hasMessageThat().contains("Invalid 'data_provider'")
  }

  @Test
  fun `required nested fields are validated`() {
    val invalidParams =
      VALID_PARAMS.copy { storageParams = storageParams.toBuilder().clear().build() }

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("labeled_impressions_blob_details_uri_prefix")
  }

  @Test
  fun `consent params are required`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(
          VALID_PARAMS.toBuilder().clearConsentParams().build()
        )
      }

    assertThat(exception).hasMessageThat().contains("Missing 'consent_params'")
  }

  @Test
  fun `certificate must belong to configured data provider`() {
    val invalidParams =
      VALID_PARAMS.copy {
        consentParams =
          consentParams
            .toBuilder()
            .setEdpCertificateName("dataProviders/other/certificates/cert1")
            .build()
      }

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("must belong to $DATA_PROVIDER")
  }

  @Test
  fun `CMMS connection is required`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(
          VALID_PARAMS.toBuilder().clearCmmsConnection().build()
        )
      }

    assertThat(exception).hasMessageThat().contains("Missing 'cmms_connection'")
  }

  @Test
  fun `unspecified noise type is rejected`() {
    val invalidParams = VALID_PARAMS.copy { noiseParams = noiseParams.toBuilder().clear().build() }

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("Unsupported noise type")
  }

  @Test
  fun `validate rejects noise with k-anonymity thresholds`() {
    for (noiseType in
      listOf(NoiseType.CONTINUOUS_GAUSSIAN, NoiseType.DETERMINISTIC_TRUNCATED_LAPLACE)) {
      val invalidParams =
        VALID_PARAMS.copy {
          noiseParams = ResultsFulfillerParamsKt.noiseParams { this.noiseType = noiseType }
          kAnonymityParams = VALID_K_ANONYMITY_PARAMS
        }

      val exception =
        assertFailsWith<IllegalArgumentException> {
          ResultsFulfillerParamsValidator.validate(invalidParams)
        }

      assertThat(exception).hasMessageThat().contains("noise_params.noise_type must be NONE")
    }
  }

  @Test
  fun `validate accepts k-anonymity thresholds with no noise`() {
    ResultsFulfillerParamsValidator.validate(
      VALID_PARAMS.copy {
        noiseParams = ResultsFulfillerParamsKt.noiseParams { noiseType = NoiseType.NONE }
        kAnonymityParams = VALID_K_ANONYMITY_PARAMS
      },
      DATA_PROVIDER,
    )
  }

  @Test
  fun `every k-anonymity threshold must be positive`() {
    val invalidThresholds =
      listOf(
        ResultsFulfillerParams.KAnonymityParams.newBuilder()
          .setMinUsers(0)
          .setMinImpressions(1)
          .setReachMaxFrequencyPerUser(1)
          .build() to "minUsers",
        ResultsFulfillerParams.KAnonymityParams.newBuilder()
          .setMinUsers(1)
          .setMinImpressions(0)
          .setReachMaxFrequencyPerUser(1)
          .build() to "minImpressions",
        ResultsFulfillerParams.KAnonymityParams.newBuilder()
          .setMinUsers(1)
          .setMinImpressions(1)
          .setReachMaxFrequencyPerUser(0)
          .build() to "reachMaxFrequencyPerUser",
      )

    for ((thresholds, fieldName) in invalidThresholds) {
      val exception =
        assertFailsWith<IllegalArgumentException> {
          ResultsFulfillerParamsValidator.validate(
            VALID_PARAMS.copy {
              noiseParams = ResultsFulfillerParamsKt.noiseParams { noiseType = NoiseType.NONE }
              kAnonymityParams = thresholds
            }
          )
        }

      assertThat(exception).hasMessageThat().contains(fieldName)
    }
  }

  @Test
  fun `impression cap must fit supported byte range`() {
    for (invalidCap in listOf(-2, Byte.MAX_VALUE.toInt() + 1)) {
      val exception =
        assertFailsWith<IllegalArgumentException> {
          ResultsFulfillerParamsValidator.validate(
            VALID_PARAMS.copy { impressionMaxFrequencyPerUser = invalidCap }
          )
        }

      assertThat(exception).hasMessageThat().contains("must be between -1 and ${Byte.MAX_VALUE}")
    }
  }

  @Test
  fun `impression cap must agree with explicit mode`() {
    val customWithoutCap =
      VALID_PARAMS.copy {
        impressionCapMode = ResultsFulfillerParams.ImpressionCapMode.CUSTOM_CAP
        impressionMaxFrequencyPerUser = 0
      }
    val uncappedWithCap =
      VALID_PARAMS.copy {
        impressionCapMode = ResultsFulfillerParams.ImpressionCapMode.UNCAPPED
        impressionMaxFrequencyPerUser = 1
      }

    assertThat(
        assertFailsWith<IllegalArgumentException> {
            ResultsFulfillerParamsValidator.validate(customWithoutCap)
          }
          .message
      )
      .contains("greater than zero under CUSTOM_CAP")
    assertThat(
        assertFailsWith<IllegalArgumentException> {
            ResultsFulfillerParamsValidator.validate(uncappedWithCap)
          }
          .message
      )
      .contains("ignored under UNCAPPED")
  }

  @Test
  fun `unrecognized impression cap mode is rejected`() {
    val invalidParams = VALID_PARAMS.toBuilder().setImpressionCapModeValue(999).build()

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("Unrecognized impression_cap_mode")
  }

  @Test
  fun `unsupported multi-party noise type is rejected`() {
    val invalidParams =
      VALID_PARAMS.copy {
        multiPartyConfig =
          ResultsFulfillerParams.MultiPartyConfig.newBuilder()
            .addSupportedNoiseTypes(NoiseType.UNSPECIFIED)
            .build()
      }

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("Unsupported multi-party noise type")
  }

  @Test
  fun `a TrusTeeV2 impression count refuses a clip outside the noised mode`() {
    val invalidParams =
      VALID_PARAMS.copy {
        trusTeeV2Config =
          ResultsFulfillerParamsKt.trusTeeV2Config {
            impressionCountMode =
              ResultsFulfillerParams.TrusTeeV2Config.ImpressionCountMode.UNNOISED
            maxFrequencyPerUser = 3
          }
      }

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("read only under NOISED")
  }

  @Test
  fun `a TrusTeeV2 impression count passes validation under the noised mode`() {
    ResultsFulfillerParamsValidator.validate(
      VALID_PARAMS.copy {
        trusTeeV2Config =
          ResultsFulfillerParamsKt.trusTeeV2Config {
            impressionCountMode = ResultsFulfillerParams.TrusTeeV2Config.ImpressionCountMode.NOISED
            maxFrequencyPerUser = 3
          }
      },
      DATA_PROVIDER,
    )
  }

  @Test
  fun `invalid TrusTee key mapping is rejected`() {
    val invalidParams =
      VALID_PARAMS.copy {
        trusteeParams =
          ResultsFulfillerParams.TrusTeeParams.newBuilder()
            .putKekUriToKeyName(
              "gcp-kms://projects/project/locations/global/keyRings/ring/cryptoKeys/key",
              "invalid/key",
            )
            .build()
      }

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("Invalid key name format")
  }

  @Test
  fun `event group reference ID mapping requires entity type`() {
    val invalidParams =
      VALID_PARAMS.copy {
        eventGroupReferenceIdEntityKeyMapping =
          ResultsFulfillerParamsKt.eventGroupReferenceIdEntityKeyMapping {
            eventGroupReferenceIdPrefix = "ref/"
            entityIdPrefix = "entity/"
          }
      }

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("entity_type")
  }

  @Test
  fun `event group reference ID mapping rejects blank entity type`() {
    val invalidParams =
      VALID_PARAMS.copy {
        eventGroupReferenceIdEntityKeyMapping =
          ResultsFulfillerParamsKt.eventGroupReferenceIdEntityKeyMapping {
            entityType = "   "
            eventGroupReferenceIdPrefix = "ref/"
            entityIdPrefix = "entity/"
          }
      }

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("entity_type")
  }

  @Test
  fun `whole blob entity types accepts nonblank values`() {
    ResultsFulfillerParamsValidator.validate(
      VALID_PARAMS.copy { wholeBlobEntityTypes += listOf("campaign", "placement") },
      DATA_PROVIDER,
    )
  }

  @Test
  fun `whole blob entity types rejects blank value`() {
    val invalidParams = VALID_PARAMS.copy { wholeBlobEntityTypes += listOf("campaign", "   ") }

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("whole_blob_entity_types")
  }

  @Test
  fun `model line data source accepts an ordered validity window`() {
    ResultsFulfillerParamsValidator.validate(
      VALID_PARAMS.toBuilder()
        .putModelLineDataSources(
          MODEL_LINE,
          ResultsFulfillerParams.ModelLineDataSource.newBuilder()
            .setBlobUriPrefix("gs://bucket/historical")
            .setValidStartDate(
              date {
                year = 2026
                month = 10
                day = 1
              }
            )
            .setValidEndDate(
              date {
                year = 2026
                month = 10
                day = 5
              }
            )
            .build(),
        )
        .build(),
      DATA_PROVIDER,
    )
  }

  @Test
  fun `model line data source rejects an inverted validity window`() {
    val invalidParams =
      VALID_PARAMS.toBuilder()
        .putModelLineDataSources(
          MODEL_LINE,
          ResultsFulfillerParams.ModelLineDataSource.newBuilder()
            .setBlobUriPrefix("gs://bucket/historical")
            .setValidStartDate(
              date {
                year = 2026
                month = 10
                day = 6
              }
            )
            .setValidEndDate(
              date {
                year = 2026
                month = 10
                day = 5
              }
            )
            .build(),
        )
        .build()

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(invalidParams)
      }

    assertThat(exception).hasMessageThat().contains("Invalid validity window")
  }

  @Test
  fun `validate accepts params with impression validation`() {
    ResultsFulfillerParamsValidator.validate(withImpressionValidation(VALID_IMPRESSION_VALIDATION))
  }

  @Test
  fun `validate accepts impression validation without a failure band`() {
    ResultsFulfillerParamsValidator.validate(
      withImpressionValidation(VALID_IMPRESSION_VALIDATION.toBuilder().clearFailure().build())
    )
  }

  @Test
  fun `validate accepts plain HTTP impression validation endpoint on a loopback host`() {
    ResultsFulfillerParamsValidator.validate(
      withImpressionValidation(
        VALID_IMPRESSION_VALIDATION.copy { endpointUri = "http://127.0.0.1:8080/" }
      )
    )
  }

  @Test
  fun `validate rejects impression validation without an endpoint`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy { endpointUri = "" },
      "endpoint_uri",
    )
  }

  @Test
  fun `validate rejects plain HTTP impression validation endpoint on a remote host`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy { endpointUri = "http://example.com/" },
      "HTTPS",
    )
  }

  @Test
  fun `validate rejects relative impression validation endpoint`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy { endpointUri = "/impressions" },
      "absolute",
    )
  }

  @Test
  fun `validate rejects impression validation endpoint with user info`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy { endpointUri = "https://user:secret@example.com/" },
      "user info",
    )
  }

  @Test
  fun `validate rejects impression validation without a warning band`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.toBuilder().clearWarning().build(),
      "warning",
    )
  }

  @Test
  fun `validate rejects a negative impression validation threshold fraction`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy { warning = warning.copy { thresholdFraction = -0.01 } },
      "warning.threshold_fraction",
    )
  }

  @Test
  fun `validate rejects a NaN impression validation threshold fraction`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy {
        warning = warning.copy { thresholdFraction = Double.NaN }
      },
      "warning.threshold_fraction",
    )
  }

  @Test
  fun `validate rejects a negative impression validation absolute deviation`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy { warning = warning.copy { minimumAbsoluteDeviation = -1 } },
      "warning.minimum_absolute_deviation",
    )
  }

  @Test
  fun `validate rejects an impression validation failure fraction below the warning fraction`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy { failure = failure.copy { thresholdFraction = 0.01 } },
      "failure.threshold_fraction",
    )
  }

  @Test
  fun `validate rejects an impression validation failure deviation below the warning deviation`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy { failure = failure.copy { minimumAbsoluteDeviation = 50 } },
      "failure.minimum_absolute_deviation",
    )
  }

  @Test
  fun `validate rejects a negative impression validation minimum count`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy { minimumImpressionCount = -1 },
      "minimum_impression_count",
    )
  }

  @Test
  fun `validate rejects a non-positive impression validation timeout`() {
    assertInvalidImpressionValidation(
      VALID_IMPRESSION_VALIDATION.copy { requestTimeout = duration {} },
      "request_timeout",
    )
  }

  @Test
  fun `impressionValidationWithDefaults returns null when impression validation is unset`() {
    assertThat(ResultsFulfillerParamsValidator.impressionValidationWithDefaults(VALID_PARAMS))
      .isNull()
  }

  @Test
  fun `impressionValidationWithDefaults applies the default minimum count when unset`() {
    val result =
      ResultsFulfillerParamsValidator.impressionValidationWithDefaults(
        withImpressionValidation(VALID_IMPRESSION_VALIDATION)
      )

    assertThat(result)
      .isEqualTo(
        VALID_IMPRESSION_VALIDATION.copy {
          minimumImpressionCount = ResultsFulfillerParamsValidator.DEFAULT_MINIMUM_IMPRESSION_COUNT
        }
      )
  }

  @Test
  fun `impressionValidationWithDefaults keeps an explicit minimum count of zero`() {
    val impressionValidation = VALID_IMPRESSION_VALIDATION.copy { minimumImpressionCount = 0 }

    val result =
      ResultsFulfillerParamsValidator.impressionValidationWithDefaults(
        withImpressionValidation(impressionValidation)
      )

    assertThat(result).isEqualTo(impressionValidation)
  }

  private fun assertInvalidImpressionValidation(
    impressionValidation: ImpressionValidationParams,
    messageFragment: String,
  ) {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        ResultsFulfillerParamsValidator.validate(withImpressionValidation(impressionValidation))
      }
    assertThat(exception).hasMessageThat().contains(messageFragment)
  }

  private fun withImpressionValidation(impressionValidation: ImpressionValidationParams) =
    VALID_PARAMS.copy { this.impressionValidation = impressionValidation }

  companion object {
    private val VALID_IMPRESSION_VALIDATION = impressionValidationParams {
      endpointUri = "https://impression-query.example.com/"
      warning = toleranceBand {
        thresholdFraction = 0.02
        minimumAbsoluteDeviation = 100
      }
      failure = toleranceBand {
        thresholdFraction = 0.10
        minimumAbsoluteDeviation = 100
      }
    }

    private const val DATA_PROVIDER = "dataProviders/edp1"
    private const val MODEL_LINE = "modelProviders/provider/modelSuites/suite/modelLines/model-line"
    private val VALID_K_ANONYMITY_PARAMS =
      ResultsFulfillerParamsKt.kAnonymityParams {
        minUsers = 1
        minImpressions = 1
        reachMaxFrequencyPerUser = 1
      }
    private val VALID_PARAMS: ResultsFulfillerParams = resultsFulfillerParams {
      dataProvider = DATA_PROVIDER
      storageParams =
        ResultsFulfillerParams.StorageParams.newBuilder()
          .setLabeledImpressionsBlobDetailsUriPrefix("gs://bucket")
          .build()
      consentParams =
        ResultsFulfillerParams.ConsentParams.newBuilder()
          .setResultCsCertDerResourcePath("cert.der")
          .setResultCsPrivateKeyDerResourcePath("private.der")
          .setPrivateEncryptionKeyResourcePath("encryption.tink")
          .setEdpCertificateName("$DATA_PROVIDER/certificates/cert1")
          .build()
      cmmsConnection =
        org.wfanet.measurement.edpaggregator.v1alpha.TransportLayerSecurityParams.newBuilder()
          .setClientCertResourcePath("client.pem")
          .setClientPrivateKeyResourcePath("client.key")
          .build()
      noiseParams =
        ResultsFulfillerParams.NoiseParams.newBuilder()
          .setNoiseType(NoiseType.CONTINUOUS_GAUSSIAN)
          .build()
    }
  }
}
