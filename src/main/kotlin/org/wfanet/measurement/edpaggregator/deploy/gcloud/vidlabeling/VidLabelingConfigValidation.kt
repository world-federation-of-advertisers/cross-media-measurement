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

import com.google.protobuf.util.JsonFormat
import java.time.Duration
import org.wfanet.measurement.common.toDuration
import org.wfanet.measurement.config.edpaggregator.DataAvailabilityMonitorConfigs
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfigs
import org.wfanet.measurement.config.edpaggregator.StorageParams
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfig
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfigs
import org.wfanet.measurement.config.securecomputation.DataWatcherConfig
import org.wfanet.measurement.config.securecomputation.WatchedPath
import org.wfanet.measurement.edpaggregator.ConfigLoader
import org.wfanet.measurement.edpaggregator.rawimpressions.LabelerInputMapper
import org.wfanet.measurement.edpaggregator.v1alpha.ExternalDataAvailabilitySyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.ValidateLabeledImpressionsParams
import org.wfanet.measurement.edpaggregator.vidlabeling.DataAvailabilitySyncWorkItems

/** LabelerInput field path required for impression identity. */
private const val EVENT_ID_FIELD_PATH = "event_id.id"

/**
 * Fails fast (at Cloud Function boot / first tick) if any per-model-line config in [config] is
 * missing a value the TEE `require()`s at label time. Several `VidLabelingConfig.ModelLineConfig`
 * fields are OPTIONAL at the proto level but required at runtime; without this pre-flight check a
 * missing value is stamped empty onto every WorkItem and only fails at Phase-2 — after Phase-0
 * sharding and Phase-1 ranking on the memoized path, then Pub/Sub retries and a DLQ FAILED cascade.
 * Dispatch resolves the event-template version from Kingdom and uses v1 when it is unset.
 */
fun requireValidModelLineConfigs(config: VidLabelingConfig) {
  requireValidReferenceBuckets(config)
  for ((modelLine, modelLineConfig) in config.modelLineConfigsMap) {
    require(
      modelLineConfig.labelerInputFieldMappingList.any { it.fieldPath == EVENT_ID_FIELD_PATH }
    ) {
      "labeler_input_field_mapping must map '$EVENT_ID_FIELD_PATH' for model line $modelLine on " +
        config.dataProvider
    }
    require(modelLineConfig.eventTemplateDescriptorBlobUri.isNotEmpty()) {
      "event_template_descriptor_blob_uri missing for model line $modelLine on ${config.dataProvider}"
    }
    require(modelLineConfig.eventTemplateType.isNotEmpty()) {
      "event_template_type missing for model line $modelLine on ${config.dataProvider}"
    }
    require(modelLineConfig.populationSpecBlobUri.isNotEmpty()) {
      "population_spec_blob_uri missing for model line $modelLine on ${config.dataProvider}"
    }
    require(
      modelLineConfig.requiredEntityKeyFieldMappingMap.isNotEmpty() ||
        modelLineConfig.optionalEntityKeyFieldMappingMap.isNotEmpty()
    ) {
      "entity_key_field_mapping (required or optional) must have at least one entry for model " +
        "line $modelLine on ${config.dataProvider}"
    }
  }
}

/** Validates the declaration independently of any file or model line being processed. */
private fun requireValidReferenceBuckets(config: VidLabelingConfig) {
  require(config.hasReferenceBuckets()) {
    "reference_buckets must be declared for ${config.dataProvider}; use an empty message if none"
  }
  val columns = config.referenceBuckets.columnsList
  require(columns.none { it.isBlank() } && columns.size == columns.toSet().size) {
    "reference_buckets must contain distinct nonblank column names for ${config.dataProvider}"
  }
  if (columns.isEmpty()) return

  val identityColumns =
    LabelerInputMapper.identitySourceColumns(
      config.modelLineConfigsMap.values.flatMap { it.labelerInputFieldMappingList }
    )
  val unmappedColumns = columns - identityColumns
  require(unmappedColumns.isEmpty()) {
    "reference_buckets columns must be mapped to labeler user identities for " +
      "${config.dataProvider}: $unmappedColumns"
  }
  for ((modelLine, model) in config.modelLineConfigsMap) {
    val protectedColumns =
      LabelerInputMapper.nonIdentitySourceColumns(model.labelerInputFieldMappingList) +
        model.eventTemplateFieldMappingMap.values +
        model.requiredEntityKeyFieldMappingMap.values +
        model.optionalEntityKeyFieldMappingMap.values
    val protectedBuckets = columns.intersect(protectedColumns)
    require(protectedBuckets.isEmpty()) {
      "reference_buckets columns must be used only for user identities. " +
        "These columns also feed a non-identity input, event template, or entity key on " +
        "$modelLine for ${config.dataProvider}: $protectedBuckets"
    }
  }
}

/**
 * Minimum permitted [VidLabelingConfig.getStalenessThreshold].
 *
 * The Monitor treats a model line whose updateTime has been static past the staleness threshold as
 * stuck and republishes its recovery WorkItem. Too short a value risks racing a legitimate but slow
 * last-out (a large fan-out can take far longer than a few minutes), making the Monitor mistake
 * in-flight work for stuck work and run a duplicate last-out. A one-day floor keeps recovery
 * attempts safely spaced (and makes spacing successive recovery attempts days apart viable).
 */
val MINIMUM_STALENESS_THRESHOLD: Duration = Duration.ofHours(24)

/**
 * Fails fast (at Cloud Function boot / first tick) if [config]'s staleness_threshold is unset or
 * below [MINIMUM_STALENESS_THRESHOLD], so a misconfiguration surfaces immediately instead of
 * silently letting the Monitor race an in-flight last-out.
 */
fun requireValidStalenessThreshold(config: VidLabelingConfig) {
  require(config.hasStalenessThreshold()) {
    "staleness_threshold must be set for data provider: ${config.dataProvider}"
  }
  val stalenessThreshold: Duration = config.stalenessThreshold.toDuration()
  require(stalenessThreshold >= MINIMUM_STALENESS_THRESHOLD) {
    "staleness_threshold ($stalenessThreshold) must be at least $MINIMUM_STALENESS_THRESHOLD for " +
      "data provider: ${config.dataProvider}; a shorter threshold risks recovering an in-flight " +
      "last-out as if it were stuck"
  }
}

/**
 * Fails fast (at Cloud Function boot / first tick) if [config] omits max_file_batch_size_bytes,
 * which the memoized path would otherwise only reject inside the TEE at Phase-0.
 */
fun requireValidMaxFileBatchSizeBytes(config: VidLabelingConfig) {
  require(config.maxFileBatchSizeBytes > 0) {
    "max_file_batch_size_bytes must be set (> 0) for data provider: ${config.dataProvider}"
  }
}

/** Validates the bucket-relative raw-impression root used by the Monitor's storage crawl. */
fun requireValidRawImpressionsBlobPrefix(config: VidLabelingConfig) {
  val prefix = config.rawImpressionsBlobPrefix
  require(prefix.isNotEmpty()) {
    "raw_impressions_blob_prefix must be set for data provider: ${config.dataProvider}"
  }
  require(prefix == prefix.trim('/')) {
    "raw_impressions_blob_prefix must not start or end with '/' for data provider: " +
      config.dataProvider
  }
  require(!prefix.contains("://")) {
    "raw_impressions_blob_prefix must be a bucket-relative prefix, not a URI, " +
      "for data provider: ${config.dataProvider}"
  }
  require(prefix.split('/').none { it.isEmpty() || it == "." || it == ".." }) {
    "raw_impressions_blob_prefix must not contain empty, '.' or '..' path segments " +
      "for data provider: ${config.dataProvider}"
  }
}

/** Validates labeled-output routing shared by VID labeling and availability synchronization. */
object VidLabelingStorageConfigValidator {
  fun validate(
    dispatcherConfigs: VidLabelingConfigs,
    monitorConfigs: VidLabelingConfigs,
    dataAvailabilitySyncConfigs: DataAvailabilitySyncConfigs,
    dataWatcherConfig: DataWatcherConfig,
  ) {
    val dispatcherRoutes = routesByDataProvider(dispatcherConfigs)
    val monitorRoutes = routesByDataProvider(monitorConfigs)
    require(dispatcherRoutes == monitorRoutes) {
      "VID labeling dispatcher and monitor storage routes differ"
    }
    requireIsolatedRawRoutes(dispatcherRoutes)
    fun referenceBucketsByProvider(configs: VidLabelingConfigs): Map<String, Set<String>> =
      configs.configsList.associate {
        requireValidReferenceBuckets(it)
        it.dataProvider to it.referenceBuckets.columnsList.toSet()
      }
    require(
      referenceBucketsByProvider(dispatcherConfigs) == referenceBucketsByProvider(monitorConfigs)
    ) {
      "VID labeling dispatcher and monitor reference bucket declarations differ"
    }

    val syncConfigsByDataProvider =
      dataAvailabilitySyncConfigs.configsList.associateBy { it.dataProvider }
    require(syncConfigsByDataProvider.size == dataAvailabilitySyncConfigs.configsCount) {
      "DataAvailabilitySync config contains duplicate data providers"
    }

    for (vidConfig in dispatcherConfigs.configsList) {
      require(vidConfig.vidLabeledImpressionsStorageParams.hasGcs()) {
        "VID-labeled impression storage must use GCS for ${vidConfig.dataProvider}"
      }
      requireValidPath(
        vidConfig.edpImpressionPath,
        "edp_impression_path",
        "VID labeling",
        vidConfig.dataProvider,
      )
      val syncConfig =
        requireNotNull(syncConfigsByDataProvider[vidConfig.dataProvider]) {
          "Missing DataAvailabilitySync config for ${vidConfig.dataProvider}"
        }
      require(syncConfig.dataAvailabilityStorage.hasGcs()) {
        "DataAvailabilitySync storage must use GCS for ${vidConfig.dataProvider}"
      }
      requireValidPath(
        syncConfig.edpImpressionPath,
        "edp_impression_path",
        "DataAvailabilitySync",
        vidConfig.dataProvider,
      )

      val vidLabelingStorageRoot =
        "gs://${vidConfig.vidLabeledImpressionsStorageParams.gcs.bucketName}"
      val dataAvailabilityStorageRoot = "gs://${syncConfig.dataAvailabilityStorage.gcs.bucketName}"
      require(vidLabelingStorageRoot == dataAvailabilityStorageRoot) {
        "VID labeling and DataAvailabilitySync buckets differ for ${vidConfig.dataProvider}"
      }
      requireValidPath(
        syncConfig.vidLabeledImpressionPath,
        "vid_labeled_impression_path",
        "DataAvailabilitySync",
        vidConfig.dataProvider,
      )
      require(vidConfig.edpImpressionPath == syncConfig.vidLabeledImpressionPath) {
        "VID labeling edp_impression_path and DataAvailabilitySync " +
          "vid_labeled_impression_path differ for ${vidConfig.dataProvider}"
      }

      val labeledOutputPrefix = "$vidLabelingStorageRoot/${vidConfig.edpImpressionPath}/"
      val externalOutputPrefix = "$dataAvailabilityStorageRoot/${syncConfig.edpImpressionPath}/"
      require(
        !labeledOutputPrefix.startsWith(externalOutputPrefix) &&
          !externalOutputPrefix.startsWith(labeledOutputPrefix)
      ) {
        "External and VID-labeled impression paths overlap for ${vidConfig.dataProvider}"
      }
      require(
        dataWatcherConfig.watchedPathsList.none { watchedPath ->
          sourceRegexMayMatchPrefix(watchedPath.sourcePathRegex, labeledOutputPrefix)
        }
      ) {
        "DataWatcher matches the VidLabeler-managed output path for ${vidConfig.dataProvider}"
      }
    }
  }

  fun validate(
    dispatcherConfigs: VidLabelingConfigs,
    monitorConfigs: VidLabelingConfigs,
    dataAvailabilitySyncConfigs: DataAvailabilitySyncConfigs,
    dataWatcherConfig: DataWatcherConfig,
    dataAvailabilityMonitorConfigs: DataAvailabilityMonitorConfigs,
  ) {
    val dispatcherRoutes = routesByDataProvider(dispatcherConfigs)
    requireRecognizableAvailabilityRoutes(dataAvailabilitySyncConfigs, dataWatcherConfig)
    requireValidDataWatcherRoutes(
      dataAvailabilitySyncConfigs,
      dataWatcherConfig,
      dispatcherRoutes.keys,
    )
    requireValidExternalAvailabilityRoutes(
      dataAvailabilitySyncConfigs,
      dataAvailabilityMonitorConfigs,
      dispatcherRoutes.keys,
    )
    requireExternalMonitorOwnership(dispatcherRoutes, dataAvailabilityMonitorConfigs)

    validate(dispatcherConfigs, monitorConfigs, dataAvailabilitySyncConfigs, dataWatcherConfig)
  }

  private data class StorageRoutes(
    val labeledBucket: String,
    val labeledPrefix: String,
    val rawBucket: String,
    val rawPrefix: String,
    val rankRoot: String?,
  )

  private fun routesByDataProvider(configs: VidLabelingConfigs): Map<String, StorageRoutes> {
    val routes =
      configs.configsList.associate { config ->
        require(config.rawImpressionsStorageParams.hasGcs()) {
          "Raw-impression storage must use GCS for ${config.dataProvider}"
        }
        requireValidRawImpressionsBlobPrefix(config)
        val rankRoot =
          if (config.hasVidRankMapStorageParams() || config.vidRankMapBlobPrefix.isNotEmpty()) {
            require(
              config.vidRankMapStorageParams.hasGcs() &&
                config.vidRankMapStorageParams.gcs.bucketName.isNotEmpty()
            ) {
              "Rank map storage must specify a GCS bucket for ${config.dataProvider}"
            }
            VidLabelingFunctionHelpers.rankMapStorageRoot(config)
          } else {
            null
          }
        config.dataProvider to
          StorageRoutes(
            config.vidLabeledImpressionsStorageParams.gcs.bucketName,
            config.edpImpressionPath,
            config.rawImpressionsStorageParams.gcs.bucketName,
            config.rawImpressionsBlobPrefix,
            rankRoot,
          )
      }
    require(routes.size == configs.configsCount) {
      "VidLabeling config contains duplicate data providers"
    }
    return routes
  }

  private fun requireIsolatedRawRoutes(routes: Map<String, StorageRoutes>) {
    for ((rawDataProvider, rawRoute) in routes) {
      for ((labeledDataProvider, labeledRoute) in routes) {
        require(
          rawRoute.rawBucket != labeledRoute.labeledBucket ||
            (rawRoute.rawPrefix != labeledRoute.labeledPrefix &&
              !rawRoute.rawPrefix.startsWith("${labeledRoute.labeledPrefix}/"))
        ) {
          ("Raw-impression prefix for $rawDataProvider is within labeled output for " +
            labeledDataProvider)
        }
      }
    }
    val rawRoutes = routes.entries.toList()
    for (index in 0 until rawRoutes.lastIndex) {
      for (otherIndex in index + 1..rawRoutes.lastIndex) {
        val (dataProvider, route) = rawRoutes[index]
        val (otherDataProvider, otherRoute) = rawRoutes[otherIndex]
        require(
          route.rawBucket != otherRoute.rawBucket ||
            !pathsOverlap(route.rawPrefix, otherRoute.rawPrefix)
        ) {
          "Raw-impression prefixes overlap for $dataProvider and $otherDataProvider"
        }
      }
    }
  }

  private fun pathsOverlap(path: String, otherPath: String): Boolean =
    path == otherPath || path.startsWith("$otherPath/") || otherPath.startsWith("$path/")

  private fun requireValidExternalAvailabilityRoutes(
    syncConfigs: DataAvailabilitySyncConfigs,
    availabilityMonitorConfigs: DataAvailabilityMonitorConfigs,
    vidLabelingDataProviders: Set<String>,
  ) {
    for (syncConfig in syncConfigs.configsList) {
      val dataProvider = syncConfig.dataProvider
      val externalPath = syncConfig.externalImpressionPath.ifEmpty { syncConfig.edpImpressionPath }
      if (
        syncConfig.externalImpressionPath.isEmpty() && dataProvider !in vidLabelingDataProviders
      ) {
        continue
      }
      require(dataProvider.isNotEmpty()) {
        "DataAvailabilitySyncConfig.data_provider is missing for external_impression_path"
      }
      requireValidPath(
        externalPath,
        "DataAvailabilitySyncConfig.external_impression_path",
        dataProvider,
      )
      if (dataProvider in vidLabelingDataProviders) {
        require(!pathsOverlap(externalPath, syncConfig.vidLabeledImpressionPath)) {
          "DataAvailabilitySyncConfig.external_impression_path must differ from " +
            "vid_labeled_impression_path for $dataProvider"
        }
      }

      val providerMonitorConfigs =
        availabilityMonitorConfigs.configsList.filter { it.dataProviderName == dataProvider }
      require(providerMonitorConfigs.isNotEmpty()) {
        "DataAvailabilityMonitorConfigs.configs is missing data_provider_name for $dataProvider"
      }
      providerMonitorConfigs.forEach {
        requireValidPath(
          it.edpImpressionPath,
          "DataAvailabilityMonitorConfig.edp_impression_path",
          dataProvider,
        )
      }
      val pathMatches = providerMonitorConfigs.filter { it.edpImpressionPath == externalPath }
      require(pathMatches.isNotEmpty()) {
        "DataAvailabilityMonitorConfig.edp_impression_path must equal " +
          "DataAvailabilitySyncConfig.external_impression_path for $dataProvider"
      }

      val syncStorageRoot =
        storageRoot(
          syncConfig.dataAvailabilityStorage,
          "DataAvailabilitySyncConfig.data_availability_storage",
          dataProvider,
        )
      val storageMatches =
        pathMatches.filter {
          runCatching {
              storageRoot(it.storage, "DataAvailabilityMonitorConfig.storage", dataProvider)
            }
            .getOrNull() == syncStorageRoot
        }
      require(storageMatches.size == 1) {
        "DataAvailabilityMonitorConfig.storage must identify exactly one route matching " +
          "DataAvailabilitySyncConfig.data_availability_storage backend and root for $dataProvider"
      }
    }
  }

  private fun requireValidDataWatcherRoutes(
    syncConfigs: DataAvailabilitySyncConfigs,
    watcherConfig: DataWatcherConfig,
    vidLabelingDataProviders: Set<String>,
  ) {
    val validatedRoutes = mutableSetOf<WatchedPath>()
    for (syncConfig in syncConfigs.configsList) {
      val dataProvider = syncConfig.dataProvider
      require(dataProvider.isNotEmpty()) { "DataAvailabilitySyncConfig.data_provider is missing" }
      val externalPath = syncConfig.externalImpressionPath.ifEmpty { syncConfig.edpImpressionPath }
      val pathFieldName =
        if (syncConfig.externalImpressionPath.isNotEmpty()) {
          "DataAvailabilitySyncConfig.external_impression_path"
        } else {
          "DataAvailabilitySyncConfig.edp_impression_path"
        }
      requireValidPath(externalPath, pathFieldName, dataProvider)
      val syncStorageRoot =
        storageRoot(
          syncConfig.dataAvailabilityStorage,
          "DataAvailabilitySyncConfig.data_availability_storage",
          dataProvider,
        )
      val expectedSourcePathRegex =
        "^${escapeRegexLiteral("$syncStorageRoot/$externalPath")}/model-line/[^/]+/[^/]+/done$"
      val externalRoutes =
        watcherConfig.watchedPathsList.filter {
          routeTargetsExternalAvailability(it, syncConfig) ||
            it.sourcePathRegex == expectedSourcePathRegex
        }
      require(externalRoutes.size == 1) {
        "DataWatcherConfig.watched_paths must contain exactly one route for $pathFieldName for " +
          dataProvider
      }
      val externalRoute = externalRoutes.single()
      require(isExternalAvailabilityRoute(externalRoute)) {
        "DataWatcherConfig.watched_paths.identifier is invalid for $dataProvider"
      }
      require(externalRoute.sourcePathRegex == expectedSourcePathRegex) {
        "DataWatcherConfig.watched_paths.source_path_regex does not match $pathFieldName for " +
          dataProvider
      }
      if (externalRoute.identifier == VALIDATION_WATCHER_IDENTIFIER) {
        requireValidValidationSink(externalRoute, syncConfig)
      } else {
        requireValidDataAvailabilitySink(externalRoute, syncConfig)
      }
      validatedRoutes += externalRoute
    }

    val unclaimedReservedRoute =
      watcherConfig.watchedPathsList.firstOrNull {
        isExternalAvailabilityRoute(it) && it !in validatedRoutes
      }
    require(unclaimedReservedRoute == null) {
      val dataProvider = declaredDataProvider(unclaimedReservedRoute!!)
      val providerDescription = dataProvider?.let { " for $it" } ?: ""
      "DataWatcherConfig.watched_paths.identifier has no external " +
        "DataAvailabilitySyncConfig path$providerDescription"
    }
  }

  private fun requireRecognizableAvailabilityRoutes(
    syncConfigs: DataAvailabilitySyncConfigs,
    watcherConfig: DataWatcherConfig,
  ) {
    for (watchedPath in watcherConfig.watchedPathsList.filter(::isExternalAvailabilityRoute)) {
      val declaredDataProvider =
        declaredDataProvider(watchedPath)
          ?: inferDataProviderFromSourceRegex(watchedPath, syncConfigs.configsList)
      val providerDescription =
        declaredDataProvider?.let { " for $it" } ?: " with a missing data_provider"
      require(watchedPath.hasControlPlaneQueueSink() || watchedPath.hasHttpEndpointSink()) {
        "DataWatcherConfig.watched_paths.sink_config is missing$providerDescription"
      }
      val resolvedConfig = resolveDataAvailabilitySyncConfig(watchedPath, syncConfigs.configsList)
      require(resolvedConfig != null) {
        "DataWatcherConfig.watched_paths.app_params must resolve to " +
          "DataAvailabilitySyncConfig.data_provider$providerDescription"
      }
    }
  }

  private fun inferDataProviderFromSourceRegex(
    watchedPath: WatchedPath,
    syncConfigs: List<DataAvailabilitySyncConfig>,
  ): String? {
    return syncConfigs
      .singleOrNull { syncConfig ->
        val path = syncConfig.externalImpressionPath.ifEmpty { syncConfig.edpImpressionPath }
        val expectedRegex =
          runCatching {
              val storageRoot =
                storageRoot(
                  syncConfig.dataAvailabilityStorage,
                  "DataAvailabilitySyncConfig.data_availability_storage",
                  syncConfig.dataProvider,
                )
              "^${escapeRegexLiteral("$storageRoot/$path")}/model-line/[^/]+/[^/]+/done$"
            }
            .getOrNull()
        watchedPath.sourcePathRegex == expectedRegex
      }
      ?.dataProvider
  }

  private fun isExternalAvailabilityRoute(path: WatchedPath): Boolean =
    path.identifier == DATA_AVAILABILITY_WATCHER_IDENTIFIER ||
      path.identifier == VALIDATION_WATCHER_IDENTIFIER

  private fun routeTargetsExternalAvailability(
    watchedPath: WatchedPath,
    syncConfig: DataAvailabilitySyncConfig,
  ): Boolean {
    val declaredDataProvider = declaredDataProvider(watchedPath)
    if (
      (isExternalAvailabilityRoute(watchedPath) || watchedPath.hasControlPlaneQueueSink()) &&
        declaredDataProvider == syncConfig.dataProvider
    ) {
      return true
    }
    if (!watchedPath.hasHttpEndpointSink()) return false
    val fields = watchedPath.httpEndpointSink.appParams.fieldsMap
    // A provider-only HTTP payload also belongs to raw-upload dispatchers. Availability routes
    // declare their identifier, a typed payload, or the legacy full sync configuration.
    if (
      watchedPath.identifier != DATA_AVAILABILITY_WATCHER_IDENTIFIER &&
        "@type" !in fields &&
        "edpImpressionPath" !in fields &&
        "edp_impression_path" !in fields
    ) {
      return false
    }
    return resolveHttpDataAvailabilityConfig(watchedPath, listOf(syncConfig))?.dataProvider ==
      syncConfig.dataProvider
  }

  private fun declaredDataProvider(watchedPath: WatchedPath): String? {
    return when {
      watchedPath.hasHttpEndpointSink() ->
        watchedPath.httpEndpointSink.appParams.fieldsMap["dataProvider"]?.stringValue?.ifEmpty {
          null
        }
      watchedPath.hasControlPlaneQueueSink() &&
        watchedPath.controlPlaneQueueSink.appParams.`is`(
          ExternalDataAvailabilitySyncParams::class.java
        ) ->
        watchedPath.controlPlaneQueueSink.appParams
          .unpack(ExternalDataAvailabilitySyncParams::class.java)
          .dataProvider
          .ifEmpty { null }
      watchedPath.hasControlPlaneQueueSink() &&
        watchedPath.controlPlaneQueueSink.appParams.`is`(
          ValidateLabeledImpressionsParams::class.java
        ) ->
        watchedPath.controlPlaneQueueSink.appParams
          .unpack(ValidateLabeledImpressionsParams::class.java)
          .dataProvider
          .ifEmpty { null }
      else -> null
    }
  }

  private fun requireValidValidationSink(
    watchedPath: WatchedPath,
    config: DataAvailabilitySyncConfig,
  ) {
    val dataProvider = config.dataProvider
    require(config.hasExternalLabeledValidation()) {
      "Upload validation route requires a deployed proof policy for $dataProvider"
    }
    require(watchedPath.hasControlPlaneQueueSink()) {
      "Upload validation route requires a queue for $dataProvider"
    }
    val sink = watchedPath.controlPlaneQueueSink
    require(sink.queue == VALIDATION_QUEUE && sink.serializationKey.isEmpty()) {
      "Upload validation route has an invalid queue or serialization key for $dataProvider"
    }
    require(
      sink.appParams.`is`(ValidateLabeledImpressionsParams::class.java) &&
        declaredDataProvider(watchedPath) == dataProvider
    ) {
      "Upload validation route requires matching ValidateLabeledImpressionsParams for $dataProvider"
    }
  }

  private fun requireValidDataAvailabilitySink(
    watchedPath: WatchedPath,
    syncConfig: DataAvailabilitySyncConfig,
  ) {
    val dataProvider = syncConfig.dataProvider
    when {
      watchedPath.hasControlPlaneQueueSink() -> {
        val sink = watchedPath.controlPlaneQueueSink
        require(sink.queue == DataAvailabilitySyncWorkItems.QUEUE) {
          "DataWatcherConfig.watched_paths.control_plane_queue_sink.queue is invalid for " +
            dataProvider
        }
        require(sink.serializationKey == "data-availability:$dataProvider") {
          "DataWatcherConfig.watched_paths.control_plane_queue_sink.serialization_key is invalid " +
            "for $dataProvider"
        }
        require(sink.appParams.`is`(ExternalDataAvailabilitySyncParams::class.java)) {
          "DataWatcherConfig.watched_paths.control_plane_queue_sink.app_params must contain " +
            "ExternalDataAvailabilitySyncParams for $dataProvider"
        }
        require(
          sink.appParams.unpack(ExternalDataAvailabilitySyncParams::class.java).dataProvider ==
            dataProvider
        ) {
          "DataWatcherConfig.watched_paths.control_plane_queue_sink.app_params.data_provider " +
            "must equal DataAvailabilitySyncConfig.data_provider for $dataProvider"
        }
      }
      watchedPath.hasHttpEndpointSink() -> {
        require(resolveHttpDataAvailabilityConfig(watchedPath, listOf(syncConfig)) == syncConfig) {
          "DataWatcherConfig.watched_paths.http_endpoint_sink.app_params must resolve to " +
            "DataAvailabilitySyncConfig for $dataProvider"
        }
      }
      else ->
        throw IllegalArgumentException(
          "DataWatcherConfig.watched_paths sink is missing for $dataProvider"
        )
    }
  }

  private fun resolveHttpDataAvailabilityConfig(
    watchedPath: WatchedPath,
    syncConfigs: List<DataAvailabilitySyncConfig>,
  ): DataAvailabilitySyncConfig? {
    if (!watchedPath.hasHttpEndpointSink()) return null
    return runCatching {
        ConfigLoader.buildDataAvailabilitySyncConfig(
          JsonFormat.printer().print(watchedPath.httpEndpointSink.appParams),
          syncConfigs,
        )
      }
      .getOrNull()
  }

  private fun resolveDataAvailabilitySyncConfig(
    watchedPath: WatchedPath,
    syncConfigs: List<DataAvailabilitySyncConfig>,
  ): DataAvailabilitySyncConfig? {
    return when {
      watchedPath.hasControlPlaneQueueSink() ->
        syncConfigs.singleOrNull { it.dataProvider == declaredDataProvider(watchedPath) }
      watchedPath.hasHttpEndpointSink() ->
        resolveHttpDataAvailabilityConfig(watchedPath, syncConfigs)?.takeIf { it in syncConfigs }
      else -> null
    }
  }

  private fun requireExternalMonitorOwnership(
    vidLabelingRoutes: Map<String, StorageRoutes>,
    availabilityMonitorConfigs: DataAvailabilityMonitorConfigs,
  ) {
    for (monitorConfig in availabilityMonitorConfigs.configsList) {
      if (!monitorConfig.storage.hasGcs()) continue
      val internalOwner =
        vidLabelingRoutes.entries.firstOrNull { (_, internalRoute) ->
          internalRoute.labeledBucket == monitorConfig.storage.gcs.bucketName &&
            internalRoute.labeledPrefix == monitorConfig.edpImpressionPath
        }
      if (internalOwner != null && monitorConfig.dataProviderName.isNotEmpty()) {
        require(monitorConfig.dataProviderName == internalOwner.key) {
          "DataAvailabilityMonitorConfig.data_provider_name must equal ${internalOwner.key} " +
            "for its internal output path"
        }
      }
    }
  }

  private fun storageRoot(
    storageParams: StorageParams,
    fieldName: String,
    dataProvider: String,
  ): String {
    return when {
      storageParams.hasGcs() -> {
        require(storageParams.gcs.bucketName.isNotEmpty()) {
          "$fieldName.gcs.bucket_name is missing for $dataProvider"
        }
        "gs://${storageParams.gcs.bucketName}"
      }
      storageParams.hasFileSystem() -> "file://"
      else -> throw IllegalArgumentException("$fieldName is missing for $dataProvider")
    }
  }

  private fun escapeRegexLiteral(value: String): String = buildString {
    for (character in value) {
      if (character in ESCAPED_LITERAL_CHARACTERS) {
        append('\\')
      }
      append(character)
    }
  }

  private fun requireValidPath(path: String, fieldName: String, dataProvider: String) {
    require(path.isNotBlank()) { "$fieldName is missing for $dataProvider" }
    require(path == path.trim('/')) {
      "$fieldName must not start or end with '/' for $dataProvider"
    }
  }

  private fun requireValidPath(path: String, field: String, owner: String, dataProvider: String) {
    require(path.isNotBlank()) { "$owner $field is missing for $dataProvider" }
    require(path == path.trim('/')) {
      "$owner $field must not start or end with '/' for $dataProvider"
    }
  }

  /**
   * Returns whether [sourcePathRegex] can match a path under [managedPrefix].
   *
   * The maximal literal prefix is a conservative proof boundary: disjoint literal prefixes prove
   * that the languages cannot overlap, while an ancestor, descendant, or regex beginning before the
   * paths diverge is rejected. This intentionally rejects ambiguous regexes instead of trying
   * finitely many example paths.
   */
  private fun sourceRegexMayMatchPrefix(sourcePathRegex: String, managedPrefix: String): Boolean {
    val sourceLiteralPrefix = maximalLiteralPrefix(sourcePathRegex)
    return sourceLiteralPrefix.startsWith(managedPrefix) ||
      managedPrefix.startsWith(sourceLiteralPrefix)
  }

  private fun maximalLiteralPrefix(regex: String): String {
    if (hasUnescapedAlternation(regex)) return ""
    val prefix = StringBuilder()
    var index = if (regex.startsWith('^')) 1 else 0
    while (index < regex.length) {
      val character = regex[index]
      when {
        character == '\\' -> {
          if (index + 1 >= regex.length) return prefix.toString()
          val escaped = regex[index + 1]
          if (escaped !in ESCAPED_LITERAL_CHARACTERS) return prefix.toString()
          prefix.append(escaped)
          index += 2
        }
        character in REGEX_QUANTIFIERS -> {
          if (prefix.isNotEmpty()) prefix.deleteCharAt(prefix.lastIndex)
          return prefix.toString()
        }
        character in REGEX_META_CHARACTERS -> return prefix.toString()
        else -> {
          prefix.append(character)
          index++
        }
      }
    }
    return prefix.toString()
  }

  private fun hasUnescapedAlternation(regex: String): Boolean {
    var precedingBackslashes = 0
    for (character in regex) {
      if (character == '|' && precedingBackslashes % 2 == 0) return true
      precedingBackslashes = if (character == '\\') precedingBackslashes + 1 else 0
    }
    return false
  }

  private val ESCAPED_LITERAL_CHARACTERS =
    setOf('\\', '.', '^', '$', '|', '?', '*', '+', '(', ')', '[', ']', '{', '}')
  private val REGEX_QUANTIFIERS = setOf('?', '*', '+', '{')
  private val REGEX_META_CHARACTERS = setOf('.', '^', '$', '|', '(', ')', '[', ']', '}')
  private const val DATA_AVAILABILITY_WATCHER_IDENTIFIER = "data-availability"
  private const val VALIDATION_WATCHER_IDENTIFIER = "labeled-upload-validation"
  private const val VALIDATION_QUEUE = "labeled-impression-validation-queue"
}
