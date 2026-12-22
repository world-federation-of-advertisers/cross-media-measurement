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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.requisitionfetcher

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.TextFormat
import com.google.protobuf.duration
import com.google.type.date
import kotlin.test.assertFailsWith
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.config.edpaggregator.DataProviderRequisitionConfig
import org.wfanet.measurement.config.edpaggregator.ModelLineCutoverConfig
import org.wfanet.measurement.config.edpaggregator.RequisitionFetcherConfig
import org.wfanet.measurement.config.edpaggregator.RequisitionWorkItemDispatchConfig
import org.wfanet.measurement.config.edpaggregator.StorageParams
import org.wfanet.measurement.config.edpaggregator.TransportLayerSecurityParams
import org.wfanet.measurement.config.securecomputation.DataWatcherConfig
import org.wfanet.measurement.config.securecomputation.WatchedPathKt.controlPlaneQueueSink
import org.wfanet.measurement.config.securecomputation.dataWatcherConfig
import org.wfanet.measurement.config.securecomputation.watchedPath
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams
import picocli.CommandLine

class RequisitionFetcherConfigValidatorTest {
  @get:Rule val temporaryFolder = TemporaryFolder()

  @Test
  fun `deployment config with unrelated watcher namespace is valid`() {
    RequisitionFetcherConfigValidator.validate(
      validFetcherConfig(),
      CONTROL_PLANE_TARGET,
      buildDataWatcherConfig("^gs://bucket/unrelated/(.*)$"),
    )
  }

  @Test
  fun `deployment config without DataWatcher paths is valid`() {
    RequisitionFetcherConfigValidator.validate(
      validFetcherConfig(),
      CONTROL_PLANE_TARGET,
      DataWatcherConfig.getDefaultInstance(),
    )
  }

  @Test
  fun `absent requisition refusal duration uses 48 hour default`() {
    assertThat(RequisitionFetcherConfigValidator.requisitionRefusalDuration(validFetcherConfig()))
      .isEqualTo(java.time.Duration.ofHours(48))
  }

  @Test
  fun `configured requisition refusal duration is returned`() {
    val config =
      validFetcherConfig()
        .toBuilder()
        .setRequisitionRefusalDuration(duration { seconds = 6 * 60 * 60 })
        .build()

    assertThat(RequisitionFetcherConfigValidator.requisitionRefusalDuration(config))
      .isEqualTo(java.time.Duration.ofHours(6))
  }

  @Test
  fun `deployment config rejects non-positive requisition refusal duration`() {
    val config = validFetcherConfig().toBuilder().setRequisitionRefusalDuration(duration {}).build()

    val exception =
      assertFailsWith<IllegalArgumentException> {
        RequisitionFetcherConfigValidator.validate(
          config,
          CONTROL_PLANE_TARGET,
          buildDataWatcherConfig("^gs://bucket/unrelated/(.*)$"),
        )
      }

    assertThat(exception).hasMessageThat().contains("must be positive")
  }

  @Test
  fun `deployment config rejects invalid requisition refusal duration`() {
    val config =
      validFetcherConfig()
        .toBuilder()
        .setRequisitionRefusalDuration(
          duration {
            seconds = 1
            nanos = 1_000_000_000
          }
        )
        .build()

    val exception =
      assertFailsWith<IllegalArgumentException> {
        RequisitionFetcherConfigValidator.validate(
          config,
          CONTROL_PLANE_TARGET,
          buildDataWatcherConfig("^gs://bucket/unrelated/(.*)$"),
        )
      }

    assertThat(exception).hasMessageThat().contains("Invalid 'requisition_refusal_duration'")
  }

  @Test
  fun `deployment config rejects DataWatcher matching direct namespace`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        RequisitionFetcherConfigValidator.validate(
          validFetcherConfig(),
          CONTROL_PLANE_TARGET,
          buildDataWatcherConfig("^gs://bucket/(.*)$"),
        )
      }

    assertThat(exception).hasMessageThat().contains("matches direct-dispatch prefix")
  }

  @Test
  fun `deployment config requires direct dispatch for every data provider`() {
    val config =
      RequisitionFetcherConfig.newBuilder()
        .addConfigs(validDataProviderConfig().toBuilder().clearWorkItemDispatch())
        .build()

    val exception =
      assertFailsWith<IllegalArgumentException> {
        RequisitionFetcherConfigValidator.validate(
          config,
          CONTROL_PLANE_TARGET,
          buildDataWatcherConfig("^gs://bucket/unrelated/(.*)$"),
        )
      }

    assertThat(exception).hasMessageThat().contains("Missing 'work_item_dispatch'")
  }

  @Test
  fun `deployment config rejects deprecated storage path prefix`() {
    val config =
      RequisitionFetcherConfig.newBuilder()
        .addConfigs(
          validDataProviderConfig()
            .toBuilder()
            .setField(DEPRECATED_STORAGE_PATH_PREFIX_FIELD, "old-prefix")
        )
        .build()

    val exception =
      assertFailsWith<IllegalArgumentException> {
        RequisitionFetcherConfigValidator.validate(
          config,
          CONTROL_PLANE_TARGET,
          DataWatcherConfig.getDefaultInstance(),
        )
      }

    assertThat(exception).hasMessageThat().contains("Deprecated top-level 'storage_path_prefix'")
  }

  @Test
  fun `deployment config requires control plane target`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        RequisitionFetcherConfigValidator.validate(
          validFetcherConfig(),
          "",
          buildDataWatcherConfig("^gs://bucket/unrelated/(.*)$"),
        )
      }

    assertThat(exception).hasMessageThat().contains("control-plane target")
  }

  @Test
  fun `deployment config accepts cutover data source windows`() {
    RequisitionFetcherConfigValidator.validate(
      RequisitionFetcherConfig.newBuilder().addConfigs(validCutoverDataProviderConfig()).build(),
      CONTROL_PLANE_TARGET,
    )
  }

  @Test
  fun `deployment config accepts historical storage alias and explicit replacement identity`() {
    val config =
      cutoverConfigWithKingdomNames(
        HISTORICAL_MODEL_LINE to EXTERNAL_MODEL_LINE,
        REPLACEMENT_MODEL_LINE to REPLACEMENT_MODEL_LINE,
      )

    RequisitionFetcherConfigValidator.validate(config, CONTROL_PLANE_TARGET)
  }

  @Test
  fun `deployment config accepts a retained historical alias after cutover removal`() {
    val config =
      cutoverConfigWithKingdomNames(
        HISTORICAL_MODEL_LINE to EXTERNAL_MODEL_LINE,
        includeCutover = false,
      )

    RequisitionFetcherConfigValidator.validate(config, CONTROL_PLANE_TARGET)
  }

  @Test
  fun `deployment config rejects invalid cutover Kingdom names`() {
    val invalidNames =
      listOf(
        HISTORICAL_MODEL_LINE to "",
        HISTORICAL_MODEL_LINE to "not-a-model-line-resource",
        HISTORICAL_MODEL_LINE to REPLACEMENT_MODEL_LINE,
        REPLACEMENT_MODEL_LINE to EXTERNAL_MODEL_LINE,
      )
    for ((source, kingdomLine) in invalidNames) {
      val exception =
        assertFailsWith<IllegalArgumentException> {
          RequisitionFetcherConfigValidator.validate(
            cutoverConfigWithKingdomNames(source to kingdomLine),
            CONTROL_PLANE_TARGET,
          )
        }
      assertThat(exception).hasMessageThat().contains("kingdom_model_line")
      assertThat(exception).hasMessageThat().contains(source)
    }
  }

  private fun cutoverConfigWithKingdomNames(
    vararg names: Pair<String, String>,
    includeCutover: Boolean = true,
  ): RequisitionFetcherConfig {
    val providerConfig = validCutoverDataProviderConfig()
    val dispatch = providerConfig.workItemDispatch.toBuilder()
    if (!includeCutover) dispatch.clearModelLineCutovers()
    val params = dispatch.resultsFulfillerParams.toBuilder()
    for ((source, kingdomLine) in names) {
      val dataSource = params.getModelLineDataSourcesOrThrow(source).toBuilder()
      TextFormat.getParser().merge("kingdom_model_line: \"$kingdomLine\"", dataSource)
      params.putModelLineDataSources(source, dataSource.build())
    }
    return RequisitionFetcherConfig.newBuilder()
      .addConfigs(
        providerConfig.toBuilder().setWorkItemDispatch(dispatch.setResultsFulfillerParams(params))
      )
      .build()
  }

  @Test
  fun `deployment config requires both cutover data sources`() {
    val dataProviderConfig = validCutoverDataProviderConfig()
    val params =
      dataProviderConfig.workItemDispatch.resultsFulfillerParams
        .toBuilder()
        .removeModelLineDataSources(HISTORICAL_MODEL_LINE)
    val config =
      RequisitionFetcherConfig.newBuilder()
        .addConfigs(
          dataProviderConfig
            .toBuilder()
            .setWorkItemDispatch(
              dataProviderConfig.workItemDispatch.toBuilder().setResultsFulfillerParams(params)
            )
        )
        .build()

    val exception =
      assertFailsWith<IllegalArgumentException> {
        RequisitionFetcherConfigValidator.validate(config, CONTROL_PLANE_TARGET)
      }

    assertThat(exception).hasMessageThat().contains("Missing model_line_data_sources entry")
  }

  @Test
  fun `deployment config requires validity dates to match cutover`() {
    val dataProviderConfig = validCutoverDataProviderConfig()
    val invalidReplacement =
      dataProviderConfig.workItemDispatch.resultsFulfillerParams.modelLineDataSourcesMap
        .getValue(REPLACEMENT_MODEL_LINE)
        .toBuilder()
        .setValidStartDate(
          date {
            year = 2026
            month = 10
            day = 6
          }
        )
    val params =
      dataProviderConfig.workItemDispatch.resultsFulfillerParams
        .toBuilder()
        .putModelLineDataSources(REPLACEMENT_MODEL_LINE, invalidReplacement.build())
    val config =
      RequisitionFetcherConfig.newBuilder()
        .addConfigs(
          dataProviderConfig
            .toBuilder()
            .setWorkItemDispatch(
              dataProviderConfig.workItemDispatch.toBuilder().setResultsFulfillerParams(params)
            )
        )
        .build()

    val exception =
      assertFailsWith<IllegalArgumentException> {
        RequisitionFetcherConfigValidator.validate(config, CONTROL_PLANE_TARGET)
      }

    assertThat(exception).hasMessageThat().contains("must match cutover_date")
  }

  @Test
  fun `deployment config requires requisition metadata storage connection`() {
    val config =
      RequisitionFetcherConfig.newBuilder()
        .addConfigs(
          validDataProviderConfig().toBuilder().clearRequisitionMetadataStorageConnection()
        )
        .build()

    val exception =
      assertFailsWith<IllegalArgumentException> {
        RequisitionFetcherConfigValidator.validate(
          config,
          CONTROL_PLANE_TARGET,
          buildDataWatcherConfig("^gs://bucket/unrelated/(.*)$"),
        )
      }

    assertThat(exception)
      .hasMessageThat()
      .contains("Missing 'requisition_metadata_storage_connection'")
  }

  @Test
  fun `deployment config rejects non-canonical storage prefixes`() {
    for (prefix in listOf("/direct", "direct/")) {
      val config =
        RequisitionFetcherConfig.newBuilder()
          .addConfigs(
            validDataProviderConfig()
              .toBuilder()
              .setWorkItemDispatch(
                validDataProviderConfig().workItemDispatch.toBuilder().setStoragePathPrefix(prefix)
              )
          )
          .build()

      val exception =
        assertFailsWith<IllegalArgumentException> {
          RequisitionFetcherConfigValidator.validate(
            config,
            CONTROL_PLANE_TARGET,
            buildDataWatcherConfig("^gs://bucket/unrelated/(.*)$"),
          )
        }

      assertThat(exception).hasMessageThat().contains("must not start or end with '/'")
    }
  }

  @Test
  fun `CLI validates textproto files`() {
    val fetcherFile = temporaryFolder.newFile("requisition-fetcher-config.textproto")
    fetcherFile.writeText(TextFormat.printer().printToString(validFetcherConfig()))
    val watcherFile = temporaryFolder.newFile("data-watcher-config.textproto")
    watcherFile.writeText(
      TextFormat.printer().printToString(buildDataWatcherConfig("^gs://bucket/unrelated/(.*)$"))
    )

    val exitCode =
      CommandLine(ValidateRequisitionFetcherConfig())
        .execute(
          "--requisition-fetcher-config=${fetcherFile.path}",
          "--data-watcher-config=${watcherFile.path}",
          "--control-plane-target=$CONTROL_PLANE_TARGET",
        )

    assertThat(exitCode).isEqualTo(0)
  }

  private fun validFetcherConfig(): RequisitionFetcherConfig =
    RequisitionFetcherConfig.newBuilder().addConfigs(validDataProviderConfig()).build()

  private fun validDataProviderConfig(): DataProviderRequisitionConfig =
    DataProviderRequisitionConfig.newBuilder()
      .setDataProvider(DATA_PROVIDER)
      .setRequisitionStorage(
        StorageParams.newBuilder()
          .setGcs(StorageParams.GcsStorage.newBuilder().setBucketName("bucket"))
      )
      .setEdpPrivateKeyPath("/secrets/edp.key")
      .setCmmsConnection(tlsParams())
      .setRequisitionMetadataStorageConnection(tlsParams())
      .setWorkItemDispatch(
        RequisitionWorkItemDispatchConfig.newBuilder()
          .setStoragePathPrefix("direct")
          .setControlPlaneConnection(tlsParams())
          .setQueue(RESULTS_FULFILLER_QUEUE)
          .setResultsFulfillerParams(resultsFulfillerParams())
      )
      .build()

  private fun validCutoverDataProviderConfig(): DataProviderRequisitionConfig {
    val cutover =
      ModelLineCutoverConfig.newBuilder()
        .setExternalModelLine(EXTERNAL_MODEL_LINE)
        .setHistoricalModelLine(HISTORICAL_MODEL_LINE)
        .setReplacementModelLine(REPLACEMENT_MODEL_LINE)
        .setCutoverDate(
          date {
            year = 2026
            month = 10
            day = 5
          }
        )
        .setLegacyRequiredThroughDate(
          date {
            year = 2026
            month = 10
            day = 6
          }
        )
        .setMaximumReportDuration(duration { seconds = 86400 })
        .build()
    val params =
      resultsFulfillerParams()
        .toBuilder()
        .putModelLineDataSources(
          HISTORICAL_MODEL_LINE,
          ResultsFulfillerParams.ModelLineDataSource.newBuilder()
            .setBlobUriPrefix("gs://bucket/historical")
            .setValidEndDate(cutover.legacyRequiredThroughDate)
            .build(),
        )
        .putModelLineDataSources(
          REPLACEMENT_MODEL_LINE,
          ResultsFulfillerParams.ModelLineDataSource.newBuilder()
            .setBlobUriPrefix("gs://bucket/replacement")
            .setValidStartDate(cutover.cutoverDate)
            .build(),
        )
        .build()
    val config = validDataProviderConfig()
    return config
      .toBuilder()
      .setWorkItemDispatch(
        config.workItemDispatch
          .toBuilder()
          .setResultsFulfillerParams(params)
          .addModelLineCutovers(cutover)
      )
      .build()
  }

  private fun tlsParams(): TransportLayerSecurityParams =
    TransportLayerSecurityParams.newBuilder()
      .setCertFilePath("/secrets/client.pem")
      .setPrivateKeyFilePath("/secrets/client.key")
      .setCertCollectionFilePath("/secrets/roots.pem")
      .build()

  private fun resultsFulfillerParams(): ResultsFulfillerParams =
    ResultsFulfillerParams.newBuilder()
      .setDataProvider(DATA_PROVIDER)
      .setStorageParams(
        ResultsFulfillerParams.StorageParams.newBuilder()
          .setLabeledImpressionsBlobDetailsUriPrefix("gs://bucket/impressions")
      )
      .setConsentParams(
        ResultsFulfillerParams.ConsentParams.newBuilder()
          .setResultCsCertDerResourcePath("cert.der")
          .setResultCsPrivateKeyDerResourcePath("private-key.der")
          .setPrivateEncryptionKeyResourcePath("encryption-key.tink")
          .setEdpCertificateName("dataProviders/dp/certificates/cert")
      )
      .setCmmsConnection(
        org.wfanet.measurement.edpaggregator.v1alpha.TransportLayerSecurityParams.newBuilder()
          .setClientCertResourcePath("client.pem")
          .setClientPrivateKeyResourcePath("client.key")
      )
      .setNoiseParams(
        ResultsFulfillerParams.NoiseParams.newBuilder()
          .setNoiseType(ResultsFulfillerParams.NoiseParams.NoiseType.NONE)
      )
      .build()

  private fun buildDataWatcherConfig(regex: String): DataWatcherConfig = dataWatcherConfig {
    watchedPaths += watchedPath {
      identifier = "unrelated-path"
      sourcePathRegex = regex
      this.controlPlaneQueueSink = controlPlaneQueueSink { queue = RESULTS_FULFILLER_QUEUE }
    }
  }

  companion object {
    private val DEPRECATED_STORAGE_PATH_PREFIX_FIELD =
      checkNotNull(DataProviderRequisitionConfig.getDescriptor().findFieldByNumber(3))
    private const val DATA_PROVIDER = "dataProviders/dp"
    private const val CONTROL_PLANE_TARGET = "secure-computation.example:8443"
    private const val RESULTS_FULFILLER_QUEUE = "results-fulfiller-queue"
    private const val EXTERNAL_MODEL_LINE =
      "modelProviders/provider/modelSuites/suite/modelLines/external"
    private const val HISTORICAL_MODEL_LINE =
      "modelProviders/provider/modelSuites/suite/modelLines/historical"
    private const val REPLACEMENT_MODEL_LINE =
      "modelProviders/provider/modelSuites/suite/modelLines/replacement"
  }
}
