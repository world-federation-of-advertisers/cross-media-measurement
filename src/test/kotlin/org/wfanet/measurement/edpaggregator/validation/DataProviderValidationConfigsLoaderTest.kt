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

package org.wfanet.measurement.edpaggregator.validation

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.TextFormat
import com.google.protobuf.duration
import java.io.StringReader
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.config.edpaggregator.DataProviderValidationConfig
import org.wfanet.measurement.config.edpaggregator.copy
import org.wfanet.measurement.config.edpaggregator.dataProviderValidationConfig
import org.wfanet.measurement.config.edpaggregator.dataProviderValidationConfigs
import org.wfanet.measurement.config.edpaggregator.httpEndpointSink
import org.wfanet.measurement.config.edpaggregator.toleranceBand
import org.wfanet.measurement.config.edpaggregator.toleranceConfig

@RunWith(JUnit4::class)
class DataProviderValidationConfigsLoaderTest {
  @Test
  fun `validated applies the default minimum impression count when unset`() {
    val result = DataProviderValidationConfigsLoader.validated(configsOf(VALID_CONFIG))

    assertThat(result.configsList.single().tolerance.minimumImpressionCount)
      .isEqualTo(DataProviderValidationConfigsLoader.DEFAULT_MINIMUM_IMPRESSION_COUNT)
  }

  @Test
  fun `validated keeps an explicit minimum impression count of zero`() {
    val config = VALID_CONFIG.copy { tolerance = tolerance.copy { minimumImpressionCount = 0 } }

    val result = DataProviderValidationConfigsLoader.validated(configsOf(config))

    assertThat(result.configsList.single().tolerance.hasMinimumImpressionCount()).isTrue()
    assertThat(result.configsList.single().tolerance.minimumImpressionCount).isEqualTo(0)
  }

  @Test
  fun `validated leaves other fields unchanged`() {
    val config =
      VALID_CONFIG.copy {
        tolerance = tolerance.copy { minimumImpressionCount = 500 }
        requestTimeoutOverride = duration { seconds = 10 }
      }

    val result = DataProviderValidationConfigsLoader.validated(configsOf(config))

    assertThat(result).isEqualTo(configsOf(config))
  }

  @Test
  fun `validated accepts an empty configuration`() {
    val result = DataProviderValidationConfigsLoader.validated(dataProviderValidationConfigs {})

    assertThat(result.configsList).isEmpty()
  }

  @Test
  fun `validated accepts a configuration without a failure band`() {
    val config = VALID_CONFIG.copy { tolerance = tolerance.copy { clearFailure() } }

    val result = DataProviderValidationConfigsLoader.validated(configsOf(config))

    assertThat(result.configsList.single().tolerance.hasFailure()).isFalse()
  }

  @Test
  fun `validated accepts plain HTTP on a loopback host`() {
    val config =
      VALID_CONFIG.copy { endpoint = httpEndpointSink { endpointUri = "http://localhost:8080/" } }

    DataProviderValidationConfigsLoader.validated(configsOf(config))
  }

  @Test
  fun `validated accepts plain HTTP on IPv4 and IPv6 loopback hosts`() {
    for (endpointUri in listOf("http://127.0.0.1:8080/", "http://[::1]:8080/")) {
      val config =
        VALID_CONFIG.copy { endpoint = httpEndpointSink { this.endpointUri = endpointUri } }

      DataProviderValidationConfigsLoader.validated(configsOf(config))
    }
  }

  @Test
  fun `validated accepts an uppercase scheme and host`() {
    val config =
      VALID_CONFIG.copy {
        endpoint = httpEndpointSink { endpointUri = "HTTPS://Impression-Query.Example.com/" }
      }

    DataProviderValidationConfigsLoader.validated(configsOf(config))
  }

  @Test
  fun `validated accepts a failure band equal to the warning band`() {
    val config = VALID_CONFIG.copy { tolerance = tolerance.copy { failure = warning } }

    val result = DataProviderValidationConfigsLoader.validated(configsOf(config))

    assertThat(result.configsList.single().tolerance.failure)
      .isEqualTo(result.configsList.single().tolerance.warning)
  }

  @Test
  fun `validated applies the default to every config without a minimum impression count`() {
    val second =
      VALID_CONFIG.copy {
        dataProvider = "dataProviders/AAAAAAAAAMs"
        tolerance = tolerance.copy { minimumImpressionCount = 500 }
      }

    val result = DataProviderValidationConfigsLoader.validated(configsOf(VALID_CONFIG, second))

    assertThat(result.configsList.map { it.tolerance.minimumImpressionCount })
      .containsExactly(DataProviderValidationConfigsLoader.DEFAULT_MINIMUM_IMPRESSION_COUNT, 500L)
      .inOrder()
  }

  @Test
  fun `validated rejects a blank data_provider`() {
    assertInvalid(VALID_CONFIG.copy { dataProvider = "" }, "data_provider")
  }

  @Test
  fun `validated rejects a data_provider of another resource type`() {
    assertInvalid(
      VALID_CONFIG.copy { dataProvider = "measurementConsumers/AAAAAAAAAHs" },
      "data_provider",
    )
  }

  @Test
  fun `validated rejects a malformed endpoint URI without repeating it`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        DataProviderValidationConfigsLoader.validated(
          configsOf(
            VALID_CONFIG.copy {
              endpoint = httpEndpointSink { endpointUri = "https://exa mple.com/secret" }
            }
          )
        )
      }

    assertThat(exception).hasMessageThat().contains("Invalid endpoint.endpoint_uri")
    assertThat(exception).hasMessageThat().doesNotContain("secret")
  }

  @Test
  fun `validated rejects an empty endpoint URI`() {
    assertInvalid(
      VALID_CONFIG.copy { endpoint = httpEndpointSink { endpointUri = "" } },
      "absolute",
    )
  }

  @Test
  fun `validated rejects an endpoint URI without a host`() {
    assertInvalid(
      VALID_CONFIG.copy { endpoint = httpEndpointSink { endpointUri = "https:///impressions" } },
      "with a host",
    )
  }

  @Test
  fun `validated rejects an endpoint URI with user info`() {
    assertInvalid(
      VALID_CONFIG.copy {
        endpoint = httpEndpointSink { endpointUri = "https://user:password@example.com/" }
      },
      "user info",
    )
  }

  @Test
  fun `validated rejects a non-HTTP scheme`() {
    assertInvalid(
      VALID_CONFIG.copy { endpoint = httpEndpointSink { endpointUri = "ftp://example.com/" } },
      "HTTPS",
    )
  }

  @Test
  fun `validated rejects an infinite failure threshold fraction`() {
    assertInvalid(
      VALID_CONFIG.copy {
        tolerance =
          tolerance.copy { failure = failure.copy { thresholdFraction = Double.POSITIVE_INFINITY } }
      },
      "failure.threshold_fraction",
    )
  }

  @Test
  fun `validated rejects an invalid request timeout override`() {
    assertInvalid(
      VALID_CONFIG.copy {
        requestTimeoutOverride = duration {
          seconds = 1
          nanos = 1_000_000_000
        }
      },
      "request_timeout_override",
    )
  }

  @Test
  fun `load rejects malformed text`() {
    assertFailsWith<TextFormat.ParseException> {
      DataProviderValidationConfigsLoader.load(StringReader("configs { data_provider: "))
    }
  }

  @Test
  fun `load rejects an invalid configuration`() {
    val text =
      """
      configs { data_provider: "meta" }
      """
        .trimIndent()

    assertFailsWith<IllegalArgumentException> {
      DataProviderValidationConfigsLoader.load(StringReader(text))
    }
  }

  @Test
  fun `validated rejects duplicate DataProviders`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        DataProviderValidationConfigsLoader.validated(configsOf(VALID_CONFIG, VALID_CONFIG))
      }

    assertThat(exception).hasMessageThat().contains("Duplicate")
  }

  @Test
  fun `validated rejects a data_provider that is not a resource name`() {
    assertInvalid(VALID_CONFIG.copy { dataProvider = "meta" }, "data_provider")
  }

  @Test
  fun `validated rejects a missing endpoint`() {
    assertInvalid(VALID_CONFIG.copy { clearEndpoint() }, "Missing endpoint")
  }

  @Test
  fun `validated rejects a plain HTTP endpoint on a remote host`() {
    assertInvalid(
      VALID_CONFIG.copy { endpoint = httpEndpointSink { endpointUri = "http://example.com/" } },
      "HTTPS",
    )
  }

  @Test
  fun `validated rejects a relative endpoint URI`() {
    assertInvalid(
      VALID_CONFIG.copy { endpoint = httpEndpointSink { endpointUri = "/impressions" } },
      "absolute",
    )
  }

  @Test
  fun `validated rejects a missing tolerance`() {
    assertInvalid(VALID_CONFIG.copy { clearTolerance() }, "Missing tolerance for")
  }

  @Test
  fun `validated rejects a missing warning band`() {
    assertInvalid(VALID_CONFIG.copy { tolerance = tolerance.copy { clearWarning() } }, "warning")
  }

  @Test
  fun `validated rejects a failure threshold below the warning threshold`() {
    assertInvalid(
      VALID_CONFIG.copy {
        tolerance = tolerance.copy { failure = failure.copy { thresholdFraction = 0.01 } }
      },
      "failure.threshold_fraction",
    )
  }

  @Test
  fun `validated rejects a failure absolute deviation below the warning absolute deviation`() {
    assertInvalid(
      VALID_CONFIG.copy {
        tolerance = tolerance.copy { failure = failure.copy { minimumAbsoluteDeviation = 50 } }
      },
      "failure.minimum_absolute_deviation",
    )
  }

  @Test
  fun `validated rejects a negative threshold fraction`() {
    assertInvalid(
      VALID_CONFIG.copy {
        tolerance = tolerance.copy { warning = warning.copy { thresholdFraction = -0.01 } }
      },
      "warning.threshold_fraction",
    )
  }

  @Test
  fun `validated rejects a NaN threshold fraction`() {
    assertInvalid(
      VALID_CONFIG.copy {
        tolerance = tolerance.copy { warning = warning.copy { thresholdFraction = Double.NaN } }
      },
      "warning.threshold_fraction",
    )
  }

  @Test
  fun `validated rejects a negative absolute deviation`() {
    assertInvalid(
      VALID_CONFIG.copy {
        tolerance = tolerance.copy { warning = warning.copy { minimumAbsoluteDeviation = -1 } }
      },
      "warning.minimum_absolute_deviation",
    )
  }

  @Test
  fun `validated rejects a negative minimum impression count`() {
    assertInvalid(
      VALID_CONFIG.copy { tolerance = tolerance.copy { minimumImpressionCount = -1 } },
      "minimum_impression_count",
    )
  }

  @Test
  fun `validated rejects a non-positive request timeout override`() {
    assertInvalid(
      VALID_CONFIG.copy { requestTimeoutOverride = duration {} },
      "request_timeout_override",
    )
  }

  @Test
  fun `load parses a text-format configuration`() {
    val text =
      """
      configs {
        data_provider: "dataProviders/AAAAAAAAAHs"
        endpoint { endpoint_uri: "https://impression-query.example.com/" }
        tolerance {
          warning { threshold_fraction: 0.02 minimum_absolute_deviation: 100 }
          failure { threshold_fraction: 0.1 minimum_absolute_deviation: 100 }
        }
      }
      """
        .trimIndent()

    val result = DataProviderValidationConfigsLoader.load(StringReader(text))

    assertThat(result)
      .isEqualTo(
        configsOf(
          VALID_CONFIG.copy {
            tolerance =
              tolerance.copy {
                minimumImpressionCount =
                  DataProviderValidationConfigsLoader.DEFAULT_MINIMUM_IMPRESSION_COUNT
              }
          }
        )
      )
  }

  private fun assertInvalid(config: DataProviderValidationConfig, messageFragment: String) {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        DataProviderValidationConfigsLoader.validated(configsOf(config))
      }
    assertThat(exception).hasMessageThat().contains(messageFragment)
  }

  companion object {
    private val VALID_CONFIG = dataProviderValidationConfig {
      dataProvider = "dataProviders/AAAAAAAAAHs"
      endpoint = httpEndpointSink { endpointUri = "https://impression-query.example.com/" }
      tolerance = toleranceConfig {
        warning = toleranceBand {
          thresholdFraction = 0.02
          minimumAbsoluteDeviation = 100
        }
        failure = toleranceBand {
          thresholdFraction = 0.10
          minimumAbsoluteDeviation = 100
        }
      }
    }

    private fun configsOf(vararg configs: DataProviderValidationConfig) =
      dataProviderValidationConfigs {
        this.configs += configs.toList()
      }
  }
}
