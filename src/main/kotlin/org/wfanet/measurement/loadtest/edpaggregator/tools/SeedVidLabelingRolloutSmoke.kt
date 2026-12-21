/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.loadtest.edpaggregator.tools

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageOptions
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.protobuf.TextFormat
import java.io.File
import java.nio.file.Files
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.runBlocking
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.TestEvent
import org.wfanet.measurement.api.v2alpha.listModelLinesRequest
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfigs
import org.wfanet.measurement.loadtest.dataprovider.EntityKey
import org.wfanet.measurement.loadtest.dataprovider.EntityKeyedLabeledEventDateShard
import org.wfanet.measurement.loadtest.dataprovider.EntityKeysWithLabeledEvents
import org.wfanet.measurement.loadtest.dataprovider.LabeledEvent
import org.wfanet.measurement.loadtest.edpaggregator.testing.RawImpressionColumns
import org.wfanet.measurement.loadtest.edpaggregator.testing.RawImpressionsWriter
import org.wfanet.measurement.storage.parquetValue

/** Publishes a one-row, isolated fixture for the deployed zero-membership path. */
fun main(args: Array<String>) = runBlocking {
  require(args.size == 7) {
    "Expected dispatcher config, test data provider, model suite, Kingdom target, TLS directory, " +
      "raw impressions bucket, and synthetic publisher KEK URI."
  }
  val (dispatcherConfigFile, dataProvider, modelSuite, kingdomTarget, tlsDir) = args
  val bucket = args[5]
  val kekUri = args[6]
  val dispatcherConfig =
    File(dispatcherConfigFile).reader().use {
      val builder = VidLabelingConfigs.newBuilder()
      TextFormat.getParser().merge(it, builder)
      builder.build().configsList.single { config -> config.dataProvider == dataProvider }
    }
  check(dispatcherConfig.rawImpressionsBlobPrefix == "raw-impressions/edp/edp7") {
    "Smoke must use the synthetic publisher's raw-impression prefix."
  }
  check(dispatcherConfig.numberOfShards > 0)
  val configuredLines =
    getModelLines(modelSuite, kingdomTarget, File(tlsDir)).filter {
      it.name in dispatcherConfig.modelLineConfigsMap
    }
  val memoizedLine = configuredLines.single { it.displayName == "cloudtest-memoized" }
  val now = Instant.now()
  check(
    memoizedLine.type == ModelLine.Type.PROD &&
      memoizedLine.hasActiveStartTime() &&
      memoizedLine.activeStartTime.seconds <= now.epochSecond &&
      (!memoizedLine.hasActiveEndTime() || memoizedLine.activeEndTime.seconds > now.epochSecond)
  ) {
    "The configured synthetic memoized model line is not active."
  }

  // The dispatcher selects model lines active at upload time. An impression that predates those
  // windows still exercises upload registration and all shard jobs, but cannot enter any pool.
  val eventTime = Instant.parse("2000-01-01T12:00:00Z")
  check(configuredLines.size == dispatcherConfig.modelLineConfigsCount)
  check(
    configuredLines.all {
      it.hasActiveStartTime() && it.activeStartTime.seconds > eventTime.epochSecond
    }
  ) {
    "All synthetic model windows must start after the smoke impression."
  }
  val fixtureDirectory = "vid-rollout-smoke-${UUID.randomUUID()}"
  val fileName = "$fixtureDirectory.parquet"
  val fixturePrefix = "${dispatcherConfig.rawImpressionsBlobPrefix}/$fixtureDirectory"
  val localRoot = Files.createTempDirectory("vid-rollout-smoke-").toFile()
  val storage = StorageOptions.getDefaultInstance().service
  try {
    val writer =
      RawImpressionsWriter(
        blobKeyId = fileName,
        kekUri = kekUri,
        kmsClient = GcpKmsClient().withDefaultCredentials(),
        storageConfiguration = Configuration(),
        rootPath = Path(localRoot.toURI()),
      )
    val input =
      EntityKeyedLabeledEventDateShard(
        localDate = eventTime.atOffset(ZoneOffset.UTC).toLocalDate(),
        entityKeysWithLabeledEvents =
          sequenceOf(
            EntityKeysWithLabeledEvents(
              entityKeys =
                listOf(EntityKey(RawImpressionColumns.ENTITY_TYPE_PERSON, fixtureDirectory)),
              labeledEvents = sequenceOf(LabeledEvent(eventTime, 0, TestEvent.getDefaultInstance())),
            )
          ),
      )
    val localKey =
      writer
        .writeRawImpressions(sequenceOf(input), "raw") {
          mapOf(
            RawImpressionColumns.PERSON_GENDER to parquetValue { stringValue = "FEMALE" },
            RawImpressionColumns.PERSON_AGE_GROUP to
              parquetValue { stringValue = "YEARS_35_TO_54" },
            RawImpressionColumns.VIDEO_COMPLETED_FRACTION to parquetValue { doubleValue = 1.0 },
          )
        }
        .single()
    // Use exactly one path segment below the publisher prefix, as required by the watcher in Head.
    storage.create(
      BlobInfo.newBuilder(BlobId.of(bucket, "$fixturePrefix/$fileName")).build(),
      File(localRoot, localKey).readBytes(),
      Storage.BlobTargetOption.doesNotExist(),
    )
    val doneKey = "$fixturePrefix/done"
    val done =
      storage.create(
        BlobInfo.newBuilder(BlobId.of(bucket, doneKey)).build(),
        ByteArray(0),
        Storage.BlobTargetOption.doesNotExist(),
      )
    println("done-uri=gs://$bucket/$doneKey")
    println("done-generation=${checkNotNull(done.generation)}")
    println("model-line=${memoizedLine.name}")
    println("expected-shards=${dispatcherConfig.numberOfShards}")
  } finally {
    localRoot.deleteRecursively()
  }
}

private suspend fun getModelLines(
  modelSuite: String,
  target: String,
  tlsDir: File,
): List<ModelLine> {
  val certs =
    SigningCerts.fromPemFiles(
      tlsDir.resolve("mp1_tls.pem"),
      tlsDir.resolve("mp1_tls.key"),
      tlsDir.resolve("kingdom_root.pem"),
    )
  val channel = buildMutualTlsChannel(target, certs, "localhost")
  try {
    val stub = ModelLinesCoroutineStub(channel)
    return buildList {
      var token = ""
      do {
        val response =
          stub
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .listModelLines(
              listModelLinesRequest {
                parent = modelSuite
                pageToken = token
              }
            )
        addAll(response.modelLinesList)
        token = response.nextPageToken
      } while (token.isNotEmpty())
    }
  } finally {
    channel.shutdown()
  }
}
