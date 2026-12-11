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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.util.Durations
import kotlin.test.assertFailsWith
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfig
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfigKt
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfigs
import org.wfanet.measurement.config.edpaggregator.vidLabelingConfig
import org.wfanet.measurement.edpaggregator.v1alpha.AgeRange
import org.wfanet.measurement.edpaggregator.v1alpha.LabelerInputFieldMapping
import org.wfanet.measurement.edpaggregator.v1alpha.MinMaxColumns
import org.wfanet.measurement.edpaggregator.v1alpha.ScalarColumn

@RunWith(JUnit4::class)
class VidLabelingConfigValidationTest {
  @get:Rule val tempFolder = TemporaryFolder()

  @Test
  fun `loads a legacy config file without forwarding its version override to dispatch`() {
    val configFile =
      tempFolder.newFile("config.textproto").apply {
        writeText(
          """
          configs {
            data_provider: "$DATA_PROVIDER"
            reference_buckets {}
            model_line_configs {
              key: "$MODEL_LINE"
              value {
                event_template_descriptor_blob_uri: "gs://descriptors/event-template-set.binpb"
                event_template_type: "wfa.measurement.api.v2alpha.event_templates.testing.TestEvent"
                population_spec_blob_uri: "gs://configs/population-spec.textproto"
                event_template_version: 3
                labeler_input_field_mapping { field_path: "event_id.id" scalar { column: "event_id_col" } }
                required_entity_key_field_mapping { key: "person" value: "person_col" }
              }
            }
          }
          """
            .trimIndent()
        )
      }

    val config =
      configFile
        .reader()
        .use { parseTextProto(it, VidLabelingConfigs.getDefaultInstance()) }
        .configsList
        .single()
    requireValidModelLineConfigs(config)
    val dispatchConfig =
      VidLabelingFunctionHelpers.convertModelLineConfigs(config.modelLineConfigsMap)
        .getValue(MODEL_LINE)

    // The sequencer will pin Kingdom's version (or v1 if unset) when it creates new work.
    assertThat(dispatchConfig.eventTemplateVersion).isEqualTo(0)
    assertThat(dispatchConfig.populationSpecBlobUri)
      .isEqualTo("gs://configs/population-spec.textproto")
  }

  @Test
  fun `passes for a fully-populated model line config`() {
    requireValidModelLineConfigs(configWith(validModelLineConfig()))
  }

  @Test
  fun `requires an explicit reference bucket declaration`() {
    val config = configWith(validModelLineConfig()).toBuilder().clearReferenceBuckets().build()

    val failure = assertFailsWith<IllegalArgumentException> { requireValidModelLineConfigs(config) }

    assertThat(failure).hasMessageThat().contains("reference_buckets must be declared")
  }

  @Test
  fun `accepts multiple reference buckets mapped to user identities`() {
    requireValidModelLineConfigs(referenceBucketConfig(listOf("bucket_a", "bucket_b")))
  }

  @Test
  fun `rejects an unmapped or repeated reference bucket column`() {
    val unmapped = referenceBucketConfig(listOf("bucket_a", "event_id_col"))
    val repeated = referenceBucketConfig(listOf("bucket_a", "bucket_a"))

    val unmappedFailure =
      assertFailsWith<IllegalArgumentException> { requireValidModelLineConfigs(unmapped) }
    assertThat(unmappedFailure).hasMessageThat().contains("event_id_col")
    val repeatedFailure =
      assertFailsWith<IllegalArgumentException> { requireValidModelLineConfigs(repeated) }
    assertThat(repeatedFailure).hasMessageThat().contains("distinct nonblank column names")
  }

  @Test
  fun `rejects reference buckets used as required or optional entity keys`() {
    val config = referenceBucketConfig(listOf("bucket_a", "bucket_b"))
    val model = config.getModelLineConfigsOrThrow(MODEL_LINE)
    val protectedModels =
      listOf(
        model.toBuilder().putRequiredEntityKeyFieldMapping("entity", "bucket_a").build() to
          "bucket_a",
        model.toBuilder().putOptionalEntityKeyFieldMapping("entity", "bucket_b").build() to
          "bucket_b",
      )
    for ((protectedModel, column) in protectedModels) {
      val invalid = config.toBuilder().putModelLineConfigs(MODEL_LINE, protectedModel).build()
      val failure =
        assertFailsWith<IllegalArgumentException> { requireValidModelLineConfigs(invalid) }
      assertThat(failure).hasMessageThat().contains("entity key")
      assertThat(failure).hasMessageThat().contains(column)
    }
  }

  @Test
  fun `rejects a reference bucket used in another model line's event template`() {
    val otherModel = "modelProviders/mp1/modelSuites/ms1/modelLines/ml2"
    val config =
      referenceBucketConfig(listOf("bucket_a"))
        .toBuilder()
        .putModelLineConfigs(
          otherModel,
          validModelLineConfig()
            .toBuilder()
            .putEventTemplateFieldMapping("banner_ad.viewable", "bucket_a")
            .build(),
        )
        .build()

    val failure = assertFailsWith<IllegalArgumentException> { requireValidModelLineConfigs(config) }
    assertThat(failure).hasMessageThat().contains(otherModel)
    assertThat(failure).hasMessageThat().contains("bucket_a")
  }

  @Test
  fun `rejects a reference bucket used as a non-identity labeler input`() {
    val config = referenceBucketConfig(listOf("bucket_a"))
    val model =
      config
        .getModelLineConfigsOrThrow(MODEL_LINE)
        .toBuilder()
        .addLabelerInputFieldMapping(
          LabelerInputFieldMapping.newBuilder()
            .setFieldPath("profile_info.logged_in_id_user_info.demo.demo_bucket.age")
            .setAgeRange(
              AgeRange.newBuilder()
                .setMinMaxColumns(
                  MinMaxColumns.newBuilder().setMinAgeColumn("min_age").setMaxAgeColumn("bucket_a")
                )
            )
        )
        .build()
    val invalid = config.toBuilder().putModelLineConfigs(MODEL_LINE, model).build()

    val failure =
      assertFailsWith<IllegalArgumentException> { requireValidModelLineConfigs(invalid) }
    assertThat(failure).hasMessageThat().contains("non-identity input")
    assertThat(failure).hasMessageThat().contains("bucket_a")
  }

  @Test
  fun `throws when a model line omits event_id_id`() {
    val config =
      configWith(
        validModelLineConfig().toBuilder().apply { clearLabelerInputFieldMapping() }.build()
      )

    val exception =
      assertFailsWith<IllegalArgumentException> { requireValidModelLineConfigs(config) }
    assertThat(exception).hasMessageThat().contains("event_id.id")
    assertThat(exception).hasMessageThat().contains(MODEL_LINE)
  }

  @Test
  fun `throws when a model line omits event_template_descriptor_blob_uri`() {
    val config =
      configWith(
        validModelLineConfig().toBuilder().apply { clearEventTemplateDescriptorBlobUri() }.build()
      )

    val exception =
      assertFailsWith<IllegalArgumentException> { requireValidModelLineConfigs(config) }
    assertThat(exception).hasMessageThat().contains("event_template_descriptor_blob_uri")
  }

  @Test
  fun `throws when a model line omits population_spec_blob_uri`() {
    val config =
      configWith(validModelLineConfig().toBuilder().apply { clearPopulationSpecBlobUri() }.build())

    // Without the spec the TEE cannot resolve an assigned VID's demo, so the labeled output would
    // silently carry the DataProvider's uploaded demographics.
    val exception =
      assertFailsWith<IllegalArgumentException> { requireValidModelLineConfigs(config) }
    assertThat(exception).hasMessageThat().contains("population_spec_blob_uri")
    assertThat(exception).hasMessageThat().contains(MODEL_LINE)
  }

  @Test
  fun `throws when a model line has no entity-key mapping`() {
    val config =
      configWith(
        validModelLineConfig().toBuilder().apply { clearRequiredEntityKeyFieldMapping() }.build()
      )

    val exception =
      assertFailsWith<IllegalArgumentException> { requireValidModelLineConfigs(config) }
    assertThat(exception).hasMessageThat().contains("entity_key_field_mapping")
  }

  @Test
  fun `staleness passes at the minimum threshold`() {
    requireValidStalenessThreshold(configWithStaleness(Durations.fromHours(24)))
  }

  @Test
  fun `staleness passes above the minimum threshold`() {
    requireValidStalenessThreshold(configWithStaleness(Durations.fromDays(2)))
  }

  @Test
  fun `staleness throws when not set`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        requireValidStalenessThreshold(vidLabelingConfig { dataProvider = DATA_PROVIDER })
      }
    assertThat(exception).hasMessageThat().contains("staleness_threshold must be set")
    assertThat(exception).hasMessageThat().contains(DATA_PROVIDER)
  }

  @Test
  fun `staleness throws below the minimum threshold`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        requireValidStalenessThreshold(configWithStaleness(Durations.fromHours(23)))
      }
    assertThat(exception).hasMessageThat().contains("at least")
    assertThat(exception).hasMessageThat().contains(DATA_PROVIDER)
  }

  @Test
  fun `max_file_batch_size_bytes passes when positive`() {
    requireValidMaxFileBatchSizeBytes(configWithMaxFileBatchSizeBytes(1_000_000_000))
  }

  @Test
  fun `max_file_batch_size_bytes throws when not set`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        requireValidMaxFileBatchSizeBytes(vidLabelingConfig { dataProvider = DATA_PROVIDER })
      }
    assertThat(exception).hasMessageThat().contains("max_file_batch_size_bytes must be set")
    assertThat(exception).hasMessageThat().contains(DATA_PROVIDER)
  }

  @Test
  fun `max_file_batch_size_bytes throws when negative`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        requireValidMaxFileBatchSizeBytes(configWithMaxFileBatchSizeBytes(-1))
      }
    assertThat(exception).hasMessageThat().contains("max_file_batch_size_bytes must be set")
  }

  @Test
  fun `raw impressions blob prefix passes when bucket-relative`() {
    requireValidRawImpressionsBlobPrefix(
      vidLabelingConfig {
        dataProvider = DATA_PROVIDER
        rawImpressionsBlobPrefix = "raw-impressions/edp/edp7"
      }
    )
  }

  @Test
  fun `raw impressions blob prefix throws when missing`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        requireValidRawImpressionsBlobPrefix(vidLabelingConfig { dataProvider = DATA_PROVIDER })
      }

    assertThat(exception).hasMessageThat().contains("raw_impressions_blob_prefix must be set")
  }

  @Test
  fun `raw impressions blob prefix throws when slash-delimited`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        requireValidRawImpressionsBlobPrefix(
          vidLabelingConfig {
            dataProvider = DATA_PROVIDER
            rawImpressionsBlobPrefix = "/raw-impressions/edp/edp7/"
          }
        )
      }

    assertThat(exception).hasMessageThat().contains("must not start or end with '/'")
  }

  @Test
  fun `raw impressions blob prefix passes for single and nested roots`() {
    for (prefix in listOf("raw", "raw-impressions/edp/edpa_meta", "raw.v1/.archive/edp..7")) {
      requireValidRawImpressionsBlobPrefix(
        vidLabelingConfig {
          dataProvider = DATA_PROVIDER
          rawImpressionsBlobPrefix = prefix
        }
      )
    }
  }

  @Test
  fun `raw impressions blob prefix throws for URI values`() {
    for (prefix in listOf("gs://other-bucket/raw", "https://example.test/raw", "s3://bucket/raw")) {
      val exception =
        assertFailsWith<IllegalArgumentException> {
          requireValidRawImpressionsBlobPrefix(
            vidLabelingConfig {
              dataProvider = DATA_PROVIDER
              rawImpressionsBlobPrefix = prefix
            }
          )
        }

      assertThat(exception).hasMessageThat().contains("bucket-relative")
      assertThat(exception).hasMessageThat().contains(DATA_PROVIDER)
    }
  }

  @Test
  fun `raw impressions blob prefix throws for empty directory segments`() {
    for (prefix in listOf("raw//2026", "raw///2026", "raw/edp//edp7")) {
      val exception =
        assertFailsWith<IllegalArgumentException> {
          requireValidRawImpressionsBlobPrefix(
            vidLabelingConfig {
              dataProvider = DATA_PROVIDER
              rawImpressionsBlobPrefix = prefix
            }
          )
        }

      assertThat(exception).hasMessageThat().contains("path segments")
      assertThat(exception).hasMessageThat().contains(DATA_PROVIDER)
    }
  }

  @Test
  fun `raw impressions blob prefix throws for current directory segments`() {
    for (prefix in listOf(".", "./raw", "raw/./2026", "raw/.")) {
      val exception =
        assertFailsWith<IllegalArgumentException> {
          requireValidRawImpressionsBlobPrefix(
            vidLabelingConfig {
              dataProvider = DATA_PROVIDER
              rawImpressionsBlobPrefix = prefix
            }
          )
        }

      assertThat(exception).hasMessageThat().contains("path segments")
    }
  }

  @Test
  fun `raw impressions blob prefix throws for parent directory segments`() {
    for (prefix in listOf("..", "../raw", "raw/../2026", "raw/..")) {
      val exception =
        assertFailsWith<IllegalArgumentException> {
          requireValidRawImpressionsBlobPrefix(
            vidLabelingConfig {
              dataProvider = DATA_PROVIDER
              rawImpressionsBlobPrefix = prefix
            }
          )
        }

      assertThat(exception).hasMessageThat().contains("path segments")
    }
  }

  @Test
  fun `raw impressions blob prefix throws for a leading slash`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        requireValidRawImpressionsBlobPrefix(
          vidLabelingConfig {
            dataProvider = DATA_PROVIDER
            rawImpressionsBlobPrefix = "/raw"
          }
        )
      }

    assertThat(exception).hasMessageThat().contains("must not start or end")
  }

  @Test
  fun `raw impressions blob prefix throws for a trailing slash`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        requireValidRawImpressionsBlobPrefix(
          vidLabelingConfig {
            dataProvider = DATA_PROVIDER
            rawImpressionsBlobPrefix = "raw/"
          }
        )
      }

    assertThat(exception).hasMessageThat().contains("must not start or end")
  }

  private fun referenceBucketConfig(columns: List<String>): VidLabelingConfig {
    val modelLine = validModelLineConfig().toBuilder()
    for ((index, column) in listOf("bucket_a", "bucket_b").withIndex()) {
      val idField = if (index == 0) "user_id" else "user_id_fingerprint"
      modelLine.addLabelerInputFieldMapping(
        LabelerInputFieldMapping.newBuilder()
          .setFieldPath("profile_info.proprietary_id_space_${index + 1}_user_info.$idField")
          .setScalar(ScalarColumn.newBuilder().setColumn(column))
      )
    }

    return configWith(modelLine.build())
      .toBuilder()
      .setReferenceBuckets(VidLabelingConfig.ReferenceBuckets.newBuilder().addAllColumns(columns))
      .build()
  }

  private fun configWithMaxFileBatchSizeBytes(sizeBytes: Long): VidLabelingConfig =
    vidLabelingConfig {
      dataProvider = DATA_PROVIDER
      maxFileBatchSizeBytes = sizeBytes
    }

  private fun configWithStaleness(threshold: com.google.protobuf.Duration): VidLabelingConfig =
    vidLabelingConfig {
      dataProvider = DATA_PROVIDER
      stalenessThreshold = threshold
    }

  private fun configWith(modelLineConfig: VidLabelingConfig.ModelLineConfig): VidLabelingConfig =
    vidLabelingConfig {
      dataProvider = DATA_PROVIDER
      referenceBuckets = VidLabelingConfigKt.referenceBuckets {}
      modelLineConfigs[MODEL_LINE] = modelLineConfig
    }

  private fun validModelLineConfig(): VidLabelingConfig.ModelLineConfig =
    VidLabelingConfigKt.modelLineConfig {
      labelerInputFieldMapping +=
        LabelerInputFieldMapping.newBuilder()
          .setFieldPath("event_id.id")
          .setScalar(ScalarColumn.newBuilder().setColumn("event_id_col"))
          .build()
      eventTemplateDescriptorBlobUri = "gs://descriptors/event-template-set.binpb"
      eventTemplateType = "wfa.measurement.api.v2alpha.event_templates.testing.TestEvent"
      requiredEntityKeyFieldMapping["person"] = "person_col"
      populationSpecBlobUri = "gs://configs/population-spec.textproto"
    }

  companion object {
    private const val DATA_PROVIDER = "dataProviders/edp7"
    private const val MODEL_LINE = "modelProviders/mp1/modelSuites/ms1/modelLines/ml1"
  }
}
