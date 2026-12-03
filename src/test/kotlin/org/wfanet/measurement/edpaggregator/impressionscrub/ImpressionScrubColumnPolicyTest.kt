// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.TextFormat
import org.junit.Assert.assertThrows
import org.junit.Test
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfigs

class ImpressionScrubColumnPolicyTest {
  @Test
  fun `permits scalar user ID columns and all valid fallback sources for the same EDP`() {
    val config =
      config(
        provider(
          "first",
          model(
            "ml1",
            mapping("profile_info.proprietary_id_space_1_user_info.user_id", "primary_bucket"),
            """
            labeler_input_field_mapping {
              field_path: "profile_info.email_user_info.user_id"
              composite_identity { columns: "email_bucket" columns: "fallback_bucket" }
            }
            """,
          ),
          model(
            "ml2",
            mapping("profile_info.proprietary_id_space_1_user_info.user_id", "another_bucket"),
          ),
        ),
        provider(
          "second",
          model("ml", mapping("profile_info.email_user_info.user_id", "other_provider_bucket")),
        ),
      )

    val columns =
      referenceBucketColumnsByProvider(
        config,
        mapOf(
          "dataProviders/first" to setOf("event_id"),
          "dataProviders/second" to setOf("event_id"),
        ),
      )

    assertThat(columns.getValue("dataProviders/first"))
      .containsExactly("primary_bucket", "email_bucket", "fallback_bucket", "another_bucket")
    assertThat(columns.getValue("dataProviders/second")).containsExactly("other_provider_bucket")
  }

  @Test
  fun `every profile ID space can supply a deletable user ID or fingerprint`() {
    val fields = listOf("user_id", "user_id_fingerprint")
    val idSpaces =
      listOf("email", "phone", "logged_in_id", "logged_out_id") +
        (1..10).map { "proprietary_id_space_$it" }
    val columnsByPath =
      idSpaces
        .flatMap { space ->
          fields.map { field -> "profile_info.${space}_user_info.$field" to "${field}_$space" }
        }
        .toMap()
    val mappings = columnsByPath.map { (path, column) -> mapping(path, column) }
    val config =
      config(
        provider(
          "first",
          model(
            "ml",
            *mappings.toTypedArray(),
            mapping("event_id.id_fingerprint", "event_fingerprint"),
            mapping(
              "profile_info.proprietary_id_space_10_user_info.profile_version",
              "profile_version",
            ),
          ),
        )
      )

    val eligible =
      referenceBucketColumnsByProvider(config, mapOf("dataProviders/first" to setOf("event_id")))

    assertThat(eligible.getValue("dataProviders/first"))
      .containsExactlyElementsIn(columnsByPath.values)
  }

  @Test
  fun `protects event IDs entity keys and event template fields in another model`() {
    val config =
      config(
        provider(
          "first",
          model(
            "ml1",
            """
            labeler_input_field_mapping {
              field_path: "profile_info.proprietary_id_space_1_user_info.user_id"
              composite_identity {
                columns: "bucket"
                columns: "event_id"
                columns: "legacy_event_id"
                columns: "campaign"
                columns: "timestamp"
                columns: "ad_format"
              }
            }
            """,
          ),
          model(
            "ml2",
            mapping("timestamp_usec", "timestamp"),
            """required_entity_key_field_mapping { key: "campaign" value: "campaign" }""",
            """event_template_field_mapping { key: "ad_format" value: "ad_format" }""",
          ),
        )
      )

    val columns =
      referenceBucketColumnsByProvider(
        config,
        mapOf("dataProviders/first" to setOf("legacy_event_id")),
      )

    assertThat(columns.getValue("dataProviders/first")).containsExactly("bucket")
  }

  @Test
  fun `rank keys use a supported scalar user ID for each provider and model line`() {
    val config =
      config(
        provider(
          "first",
          model("ml1", mapping("profile_info.phone_user_info.user_id", "phone")),
          model("ml2", mapping("profile_info.proprietary_id_space_10_user_info.user_id", "custom")),
          model(
            "fingerprint_only",
            mapping("profile_info.email_user_info.user_id_fingerprint", "fingerprint"),
          ),
          model("unsupported", mapping("profile_info.fake_user_info.user_id", "made_up")),
          model(
            "ambiguous",
            mapping("profile_info.phone_user_info.user_id", "phone"),
            mapping("profile_info.email_user_info.user_id", "email"),
          ),
        ),
        provider("second", model("ml1", mapping("profile_info.email_user_info.user_id", "email"))),
      )

    val columns = rankUserIdColumnsByProvider(config)

    assertThat(columns.getValue("dataProviders/first"))
      .containsExactly("ml1", "phone", "ml2", "custom")
    assertThat(columns.getValue("dataProviders/second")).containsExactly("ml1", "email")
  }

  @Test
  fun `does not trust a made up user ID field path`() {
    val config =
      config(provider("first", model("ml", mapping("profile_info.not_a_field.user_id", "bogus"))))

    assertThrows(IllegalArgumentException::class.java) {
      referenceBucketColumnsByProvider(config, mapOf("dataProviders/first" to setOf("event_id")))
    }
  }

  @Test
  fun `requires exactly one configuration for each enabled provider`() {
    val provider = provider("first", model("ml"))
    for (config in listOf(config(), config(provider, provider))) {
      assertThrows(IllegalArgumentException::class.java) {
        referenceBucketColumnsByProvider(config, mapOf("dataProviders/first" to setOf("event_id")))
      }
    }
  }

  private fun config(vararg providers: String): VidLabelingConfigs {
    val builder = VidLabelingConfigs.newBuilder()
    TextFormat.getParser().merge(providers.joinToString("\n"), builder)
    return builder.build()
  }

  private fun provider(id: String, vararg models: String): String =
    "configs { data_provider: \"dataProviders/$id\" ${models.joinToString("\n")} }"

  private fun model(key: String, vararg mappings: String): String =
    modelConfig(key, mapping("event_id.id", "event_id"), *mappings)

  private fun modelConfig(key: String, vararg mappings: String): String =
    """
    model_line_configs {
      key: "$key"
      value {
        ${mappings.joinToString("\n")}
      }
    }
    """

  private fun mapping(path: String, column: String): String =
    """labeler_input_field_mapping { field_path: "$path" scalar { column: "$column" } }"""
}
