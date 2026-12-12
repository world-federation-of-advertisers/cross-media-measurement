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

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.protobuf.TextFormat
import java.io.File
import java.io.InputStream
import java.net.URI
import java.util.Properties
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfigs
import org.wfanet.measurement.edpaggregator.rawimpressions.LabelerInputMapper
import org.wfanet.measurement.edpaggregator.v1alpha.LabelerInputFieldMapping
import org.wfanet.measurement.storage.BlobUri
import org.wfanet.measurement.storage.SelectedStorageClient

private val identityFieldPath = Regex("""profile_info\.[^.]+\.(user_id|user_id_fingerprint)""")

/**
 * Derives eligible raw Parquet columns from the trusted dispatcher config. Protects columns used
 * for any other labeler field, event template, or entity key in any of the provider's model lines,
 * and historical event ID columns needed for rank-map cleanup.
 */
fun referenceBucketColumnsByProvider(
  config: VidLabelingConfigs,
  eventIdColumnsByProvider: Map<String, Set<String>>,
): Map<String, Set<String>> {
  val configsByProvider = config.configsList.groupBy { it.dataProvider }
  return eventIdColumnsByProvider.mapValues { (provider, eventIdColumns) ->
    val edpConfig =
      requireNotNull(configsByProvider[provider]?.singleOrNull()) {
        "Expected exactly one VID labeling configuration for $provider"
      }
    val identityColumns = mutableSetOf<String>()
    val protectedColumns = eventIdColumns.toMutableSet()
    for (model in edpConfig.modelLineConfigsMap.values) {
      val sources =
        LabelerInputMapper(model.labelerInputFieldMappingList).sourceColumnsByFieldPath()
      for ((path, columns) in sources) {
        if (identityFieldPath.matches(path)) {
          identityColumns += columns
        } else {
          protectedColumns += columns
        }
      }
      protectedColumns += model.eventTemplateFieldMappingMap.values
      protectedColumns += model.requiredEntityKeyFieldMappingMap.values
      protectedColumns += model.optionalEntityKeyFieldMappingMap.values
    }
    identityColumns.filterTo(mutableSetOf()) { it.isNotBlank() && it !in protectedColumns }
  }
}

/**
 * Scalar columns used by the ranker, keyed by provider and model line.
 *
 * TODO(world-federation-of-advertisers/cross-media-measurement#5089): Replace this preview lookup
 *   with the model line's configured account identity before any production rank maps are built.
 *   All retained maps in a rollout use the fixed mapping for their provider and model line.
 */
fun rankEventIdColumnsByProvider(config: VidLabelingConfigs): Map<String, Map<String, String>> =
  config.configsList.associate { provider ->
    val columnsByModelLine =
      provider.modelLineConfigsMap
        .mapNotNull { (modelLine, model) ->
          val mapping =
            model.labelerInputFieldMappingList.singleOrNull { it.fieldPath == "event_id.id" }
          val column =
            mapping
              ?.takeIf { it.sourceCase == LabelerInputFieldMapping.SourceCase.SCALAR }
              ?.scalar
              ?.column
          if (column.isNullOrBlank()) null else modelLine to column
        }
        .toMap()
    provider.dataProvider to columnsByModelLine
  }

/** Deployment-owned settings shared by the deletion worker and submission CLI. */
class ImpressionScrubConfiguration
private constructor(
  val properties: Properties,
  val eventIdColumnsByProvider: Map<String, Set<String>>,
  val referenceBucketColumns: Map<String, Set<String>>,
  val rankEventIdColumns: Map<String, Map<String, String>>,
  val maxFilesInParallel: Int,
  val metadataInventoryRequestsPerSecond: Int,
) {
  val inputPrefix: BlobUri
    get() {
      val configured = properties.getProperty("input-prefix")?.trim().orEmpty()
      val uri = URI.create(configured)
      val bucket = uri.host
      val key = uri.path.orEmpty().removePrefix("/").trimEnd('/')
      require(
        uri.scheme == "gs" &&
          !bucket.isNullOrBlank() &&
          key.isNotBlank() &&
          !key.startsWith('/') &&
          uri.userInfo == null &&
          uri.port == -1 &&
          uri.query == null &&
          uri.fragment == null
      ) {
        "The deletion worker's configured input-prefix must be a GCS bucket and object prefix"
      }
      return BlobUri("gs", bucket, key)
    }

  companion object {
    const val DEFAULT_METADATA_INVENTORY_REQUESTS_PER_SECOND = 10

    fun load(storage: Storage, uri: String): ImpressionScrubConfiguration {
      val properties = Properties()
      openConfiguration(storage, uri, 64L * 1024L).use { properties.load(it) }
      val providers = properties.tokens("providers")
      require(providers.isNotEmpty()) { "Scrub configuration must specify a DataProvider" }
      val eventIdColumnsByProvider =
        providers.associate { providerId ->
          val columns = properties.tokens("$providerId.event-id-columns")
          require(columns.isNotEmpty()) { "Raw storage must specify protected event ID columns" }
          "dataProviders/$providerId" to columns
        }
      val labelerConfigLocation = properties.getProperty("vid-labeling-config").orEmpty()
      require(labelerConfigLocation.isNotBlank()) {
        "Required scrub storage setting is missing: vid-labeling-config"
      }
      val labelerConfig = VidLabelingConfigs.newBuilder()
      openConfiguration(storage, labelerConfigLocation, 16L * 1024L * 1024L).bufferedReader().use {
        TextFormat.getParser().merge(it, labelerConfig)
      }
      val config = labelerConfig.build()
      return ImpressionScrubConfiguration(
        properties,
        eventIdColumnsByProvider,
        referenceBucketColumnsByProvider(config, eventIdColumnsByProvider),
        rankEventIdColumnsByProvider(config),
        properties.positiveInt("max-files-in-parallel", 10),
        properties.positiveInt(
          "metadata-inventory-requests-per-second",
          DEFAULT_METADATA_INVENTORY_REQUESTS_PER_SECOND,
        ),
      )
    }

    private fun Properties.positiveInt(key: String, default: Int): Int {
      val value = getProperty(key)?.trim() ?: return default
      return requireNotNull(value.toIntOrNull()?.takeIf { it > 0 }) {
        "$key must be a positive integer"
      }
    }

    private fun Properties.tokens(key: String): Set<String> =
      getProperty(key, "").split(Regex("[,\\s]+")).filter { it.isNotBlank() }.toSet()

    private fun openConfiguration(storage: Storage, uri: String, maxBytes: Long): InputStream {
      if (!uri.startsWith("gs://")) return File(uri).inputStream()
      val location = SelectedStorageClient.parseBlobUri(uri)
      require(location.key.isNotEmpty()) { "Scrub configuration must name one object" }
      val blob =
        requireNotNull(storage.get(BlobId.of(location.bucket, location.key))) {
          "Scrub configuration could not be read"
        }
      require(blob.size <= maxBytes) { "Scrub configuration is too large" }
      return storage
        .readAllBytes(blob.blobId, Storage.BlobSourceOption.generationMatch())
        .inputStream()
    }
  }
}
