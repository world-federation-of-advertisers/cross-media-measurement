/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.edpaggregator.service.v1alpha

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import java.time.ZoneOffset
import kotlin.test.assertFailsWith
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilityBlobs
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilitySync
import org.wfanet.measurement.edpaggregator.service.v1alpha.VidLabelingPipelineTestHarness.Companion.DIRECT_MODEL_LINE
import org.wfanet.measurement.edpaggregator.service.v1alpha.VidLabelingPipelineTestHarness.Companion.EVENT_DATE
import org.wfanet.measurement.edpaggregator.service.v1alpha.VidLabelingPipelineTestHarness.Companion.MEMOIZED_MODEL_LINE
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.blobDetails
import org.wfanet.measurement.edpaggregator.vidlabeling.DataAvailabilitySyncWorkItems
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.ensureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.storage.BlobChangedException
import org.wfanet.measurement.storage.ConditionalOperationStorageClient

internal class VidLabelingAvailabilityIntegrationTest : VidLabelingPipelineTestHarness() {
  @Test
  fun `concurrent ensure creates and publishes one WorkItem`() = runBlocking {
    val request = ensureWorkItemRequest {
      workItemId = "atomic-ensure"
      workItem = workItem {
        queue = "queues/contract-test"
        serializationKey = "contract-key"
      }
    }

    val results =
      List(32) {
          async(Dispatchers.Default) { runCatching { workItemsStub.ensureWorkItem(request) } }
        }
        .awaitAll()

    assertThat(results.all { it.isSuccess }).isTrue()
    assertThat(results.map { it.getOrThrow().name }.toSet())
      .containsExactly("workItems/atomic-ensure")
    assertThat(workItemTransport.workItemsForQueue("queues/contract-test")).hasSize(1)
    assertThat(workItemTransport.publishedCount).isEqualTo(1)
  }

  @Test
  fun `rapid file overwrites have unique generations and reject stale reads`() = runBlocking {
    val key = "$rootKey/generation-contract/probe"
    val first = fileStorage.writeBlob(key, flowOf(ByteString.copyFromUtf8("first")))
    val generations = mutableSetOf(checkNotNull(fileStorage.getFreshnessToken(key)))

    repeat(100) { index ->
      fileStorage.writeBlob(key, flowOf(ByteString.copyFromUtf8("version-$index")))
      assertThat(generations.add(checkNotNull(fileStorage.getFreshnessToken(key)))).isTrue()
    }

    assertFailsWith<BlobChangedException> { first.read().toList() }
    Unit
  }

  @Test
  fun `high-cardinality availability metadata is persisted in mutation-bounded batches`() =
    runBlocking {
      setVisibleModelLines(DIRECT_MODEL_LINE)
      withholdNextAvailabilityPublications()
      val inputFiles =
        (0 until 25).map { fileIndex ->
          writeRawFile(
            "high-cardinality",
            "input-$fileIndex.parquet",
            (0 until 1_064).map { entityIndex -> "person-$fileIndex-$entityIndex" },
          )
        }
      val generation = finalizeRawUpload("high-cardinality")
      workItemTransport.awaitIdle()
      val upload = listUploads().single { it.doneBlobGeneration == generation }

      val sidecarEntityKeyCounts =
        inputFiles.map { inputFile ->
          val sidecarKey = blobKey(sidecarUri(inputFile, DIRECT_MODEL_LINE, EVENT_DATE))
          BlobDetails.parseFrom(checkNotNull(fileStorage.getBlob(sidecarKey)).read().flatten())
            .entityKeysList
            .sumOf { it.entityIdsCount }
        }
      assertThat(sidecarEntityKeyCounts).containsExactlyElementsIn(List(25) { 1_064 })
      assertThat(sidecarEntityKeyCounts.sum()).isEqualTo(26_600)
      assertThat(listMetadata()).isEmpty()

      republishQueuedAvailability()
      awaitPipelineIdle()

      assertThat(listAvailabilityTasks(upload.name).single().state)
        .isEqualTo(WorkItem.State.SUCCEEDED)
      val metadata = listMetadata().filter { it.rawImpressionUpload == upload.name }
      assertThat(metadata).hasSize(25)
      assertThat(metadata.sumOf { it.entityKeysCount }).isEqualTo(26_600)
      assertThat(listModelLines(upload.name).single().state)
        .isEqualTo(RawImpressionUploadModelLine.State.COMPLETED)
      assertThat(listUploads().single { it.name == upload.name }.state)
        .isEqualTo(RawImpressionUpload.State.COMPLETED)
    }

  @Test
  fun `missing WorkItem publication is retried without relabeling`() = runBlocking {
    workItemTransport.dropNextPublications(DataAvailabilitySyncWorkItems.QUEUE, count = 2)
    writeRawFile("day-1", "input.parquet", listOf("person-1"))
    finalizeRawUpload("day-1")
    workItemTransport.awaitIdle()
    val upload = listUploads().single()

    assertThat(listAvailabilityTasks(upload.name).map { it.state }.toSet())
      .containsExactly(WorkItem.State.QUEUED)
    assertThat(listMetadata()).isEmpty()

    workItemTransport.republishQueuedWorkItems(DataAvailabilitySyncWorkItems.QUEUE)
    awaitPipelineIdle()

    assertThat(listAvailabilityTasks(upload.name).map { it.state }.toSet())
      .containsExactly(WorkItem.State.SUCCEEDED)
    assertThat(listMetadata()).hasSize(2)
    assertReadablePeople(MEMOIZED_MODEL_LINE, setOf("person-1"))
    assertReadablePeople(DIRECT_MODEL_LINE, setOf("person-1"))
  }

  @Test
  fun `lost WorkItem publication response is idempotent`() =
    runBlocking<Unit> {
      workItemTransport.loseNextPublicationResponse(DataAvailabilitySyncWorkItems.QUEUE)
      writeRawFile("day-1", "input.parquet", listOf("person-1"))
      finalizeRawUpload("day-1")
      awaitPipelineIdle()
      val upload = listUploads().single()

      assertThat(listAvailabilityTasks(upload.name).map { it.state }.toSet())
        .containsExactly(WorkItem.State.SUCCEEDED)
      assertThat(workItemTransport.lostResponseWorkItemNames()).hasSize(1)
      assertThat(listMetadata()).hasSize(2)
    }

  @Test
  fun `lost WorkItem success response redelivers without repeating the result`() = runBlocking {
    setVisibleModelLines(DIRECT_MODEL_LINE)
    workItemRpcFaults.armAfterCommit(
      "wfa.measurement.securecomputation.controlplane.v1alpha.WorkItemAttempts/" +
        "CompleteWorkItemAttempt"
    )

    writeRawFile("lost-success-response", "input.parquet", listOf("person"))
    val generation = finalizeRawUpload("lost-success-response")
    awaitPipelineIdle()
    val upload = listUploads().single { it.doneBlobGeneration == generation }

    assertThat(vidLabelerWorkItems()).hasSize(1)
    val labelingWork = vidLabelerWorkItems().single()
    assertThat(labelingWork.state).isEqualTo(WorkItem.State.SUCCEEDED)
    assertThat(workItemTransport.deliveryCount(labelingWork.name)).isAtLeast(2)
    assertThat(listAvailabilityTasks(upload.name).single().state)
      .isEqualTo(WorkItem.State.SUCCEEDED)
    assertThat(listMetadata()).hasSize(1)
    assertReadablePeople(DIRECT_MODEL_LINE, setOf("person"))
  }

  @Test
  fun `WorkItem failure before metadata creation recovers by redelivery`() = runBlocking {
    workItemTransport.dropNextPublications(DataAvailabilitySyncWorkItems.QUEUE, count = 2)
    val inputFile = writeRawFile("day-1", "input.parquet", listOf("person-1"))
    finalizeRawUpload("day-1")
    workItemTransport.awaitIdle()
    val upload = listUploads().single()
    val directTask =
      listAvailabilityTasks(upload.name).single { it.cmmsModelLine == DIRECT_MODEL_LINE }
    val directSidecarKey = blobKey(sidecarUri(inputFile, DIRECT_MODEL_LINE, EVENT_DATE))
    val validSidecar = checkNotNull(fileStorage.getBlob(directSidecarKey)).read().flatten()
    fileStorage.writeBlob(directSidecarKey, flowOf(ByteString.copyFromUtf8("invalid sidecar")))
    workItemTransport.beforeNextRedelivery {
      fileStorage.writeBlob(directSidecarKey, flowOf(validSidecar))
    }
    workItemTransport.republishQueuedWorkItems(DataAvailabilitySyncWorkItems.QUEUE)
    awaitPipelineIdle()

    val recoveredTask =
      listAvailabilityTasks(upload.name).single { it.cmmsModelLine == DIRECT_MODEL_LINE }
    assertThat(recoveredTask.state).isEqualTo(WorkItem.State.SUCCEEDED)
    assertThat(recoveredTask.attemptCount).isEqualTo(2)
    assertThat(listMetadata().any { it.modelLine == DIRECT_MODEL_LINE }).isTrue()
  }

  @Test
  fun `WorkItem is terminally failed after redelivery exhaustion`() = runBlocking {
    workItemTransport.dropNextPublications(DataAvailabilitySyncWorkItems.QUEUE, count = 2)
    val inputFile = writeRawFile("day-1", "input.parquet", listOf("person-1"))
    finalizeRawUpload("day-1")
    workItemTransport.awaitIdle()
    val upload = listUploads().single()
    val directTask =
      listAvailabilityTasks(upload.name).single { it.cmmsModelLine == DIRECT_MODEL_LINE }
    val sidecarKey = blobKey(sidecarUri(inputFile, DIRECT_MODEL_LINE, EVENT_DATE))
    fileStorage.writeBlob(sidecarKey, flowOf(ByteString.copyFromUtf8("invalid sidecar")))

    workItemTransport.republishWorkItem(directTask.name)
    workItemTransport.awaitIdle(allowFailures = true)

    val failedTask = listAvailabilityTasks(upload.name).single { it.name == directTask.name }
    assertThat(failedTask.state).isEqualTo(WorkItem.State.FAILED)
    assertThat(failedTask.attemptCount).isEqualTo(pipelineConfig.maxDeliveryAttempts)
    assertThat(listMetadata().none { it.modelLine == DIRECT_MODEL_LINE }).isTrue()
  }

  @Test
  fun `WorkItem with only stale sidecars retries after its output is restored`() = runBlocking {
    writeRawFile("day-1", "initial.parquet", listOf("person-1"))
    finalizeRawUpload("day-1")
    awaitPipelineIdle()

    workItemTransport.dropNextPublications(DataAvailabilitySyncWorkItems.QUEUE, count = 2)
    val additiveFile = writeRawFile("day-1", "additive.parquet", listOf("person-2"))
    val additiveDoneGeneration = finalizeRawUpload("day-1")
    workItemTransport.awaitIdle()
    val additiveUpload = listUploads().single { it.doneBlobGeneration == additiveDoneGeneration }
    val directTask =
      listAvailabilityTasks(additiveUpload.name).single { it.cmmsModelLine == DIRECT_MODEL_LINE }
    val sidecarKey = blobKey(sidecarUri(additiveFile, DIRECT_MODEL_LINE, EVENT_DATE))
    val sidecarBytes = checkNotNull(fileStorage.getBlob(sidecarKey)).read().flatten()
    checkNotNull(fileStorage.getBlob(sidecarKey)).delete()
    workItemTransport.beforeNextRedelivery {
      fileStorage.writeBlob(sidecarKey, flowOf(sidecarBytes))
    }
    workItemTransport.republishQueuedWorkItems(DataAvailabilitySyncWorkItems.QUEUE)
    awaitPipelineIdle()

    val recoveredTask =
      listAvailabilityTasks(additiveUpload.name).single { it.cmmsModelLine == DIRECT_MODEL_LINE }
    assertThat(recoveredTask.state).isEqualTo(WorkItem.State.SUCCEEDED)
    assertThat(recoveredTask.attemptCount).isEqualTo(2)
    assertThat(
        listMetadata().any {
          it.rawImpressionUpload == additiveUpload.name && it.modelLine == DIRECT_MODEL_LINE
        }
      )
      .isTrue()
  }

  @Test
  fun `missing labeled data retries after its exact output is restored`() = runBlocking {
    workItemTransport.dropNextPublications(DataAvailabilitySyncWorkItems.QUEUE, count = 2)
    val inputFile = writeRawFile("missing-data", "input.parquet", listOf("person-1"))
    finalizeRawUpload("missing-data")
    workItemTransport.awaitIdle()
    val upload = listUploads().single()
    val directTask =
      listAvailabilityTasks(upload.name).single { it.cmmsModelLine == DIRECT_MODEL_LINE }
    val sidecarKey = blobKey(sidecarUri(inputFile, DIRECT_MODEL_LINE, EVENT_DATE))
    val details =
      BlobDetails.parseFrom(checkNotNull(fileStorage.getBlob(sidecarKey)).read().flatten())
    val dataKey = blobKey(details.blobUri)
    val dataBytes = checkNotNull(fileStorage.getBlob(dataKey)).read().flatten()
    checkNotNull(fileStorage.getBlob(dataKey)).delete()
    workItemTransport.beforeNextRedelivery { fileStorage.writeBlob(dataKey, flowOf(dataBytes)) }

    workItemTransport.republishQueuedWorkItems(DataAvailabilitySyncWorkItems.QUEUE)
    awaitPipelineIdle()

    val recovered = listAvailabilityTasks(upload.name).single { it.name == directTask.name }
    assertThat(recovered.state).isEqualTo(WorkItem.State.SUCCEEDED)
    assertThat(recovered.attemptCount).isEqualTo(2)
    assertThat(
        listMetadata().any {
          it.rawImpressionUpload == upload.name && it.modelLine == DIRECT_MODEL_LINE
        }
      )
      .isTrue()
  }

  @Test
  fun `lost availability publication response retries one logical update`() = runBlocking {
    setVisibleModelLines(DIRECT_MODEL_LINE)
    workItemTransport.dropNextPublications(DataAvailabilitySyncWorkItems.QUEUE)
    writeRawFile("publication-response", "input.parquet", listOf("person-1"))
    finalizeRawUpload("publication-response")
    workItemTransport.awaitIdle()
    val upload = listUploads().single()
    dataProvidersService.loseNextResponseAfterCommit()

    workItemTransport.republishQueuedWorkItems(DataAvailabilitySyncWorkItems.QUEUE)
    awaitPipelineIdle()

    val task = listAvailabilityTasks(upload.name).single()
    assertThat(task.state).isEqualTo(WorkItem.State.SUCCEEDED)
    assertThat(task.attemptCount).isEqualTo(2)
    assertThat(dataProvidersService.requests).hasSize(2)
    assertThat(dataProvidersService.requests.toSet()).hasSize(1)
    assertThat(listMetadata()).hasSize(1)
    assertAvailabilityPublished(setOf(DIRECT_MODEL_LINE), setOf(EVENT_DATE))
  }

  @Test
  fun `overlapping WorkItem delivery does not reclaim a running attempt`() = runBlocking {
    workItemTransport.dropNextPublications(DataAvailabilitySyncWorkItems.QUEUE, count = 2)
    writeRawFile("day-1", "input.parquet", listOf("person-1"))
    finalizeRawUpload("day-1")
    workItemTransport.awaitIdle()
    val upload = listUploads().single()
    val directTask =
      listAvailabilityTasks(upload.name).single { it.cmmsModelLine == DIRECT_MODEL_LINE }
    metadataStorage.pauseNextSyncStart()

    val firstDelivery = async(Dispatchers.Default) { processAvailabilityTask(directTask) }
    metadataStorage.awaitPausedSyncStart()
    val duplicateResult =
      async(Dispatchers.Default) { runCatching { processAvailabilityTask(directTask) } }
    val running = listAvailabilityTasks(upload.name).single { it.name == directTask.name }
    assertThat(running.state).isEqualTo(WorkItem.State.RUNNING)
    assertThat(running.attemptCount).isEqualTo(1)

    metadataStorage.releasePausedSyncStart()
    firstDelivery.await()
    assertThat(duplicateResult.await().isSuccess).isTrue()
    workItemTransport.republishQueuedWorkItems(DataAvailabilitySyncWorkItems.QUEUE)
    awaitPipelineIdle()

    val succeeded = listAvailabilityTasks(upload.name).single { it.name == directTask.name }
    assertThat(succeeded.state).isEqualTo(WorkItem.State.SUCCEEDED)
    assertThat(succeeded.attemptCount).isEqualTo(1)
    val doneKey = blobKey(succeeded.doneBlobUri)
    val doneBlob = checkNotNull(metadataStorage.getBlob(doneKey))
    assertThat(DataAvailabilityBlobs.isSynced(doneBlob)).isTrue()
    assertThat(DataAvailabilityBlobs.isDataAvailabilityPublished(doneBlob)).isTrue()
  }

  @Test
  fun `healing fence drains an active synchronization and blocks a new one`() = runBlocking {
    workItemTransport.dropNextPublications(DataAvailabilitySyncWorkItems.QUEUE, count = 2)
    writeRawFile("fence-race", "input.parquet", listOf("old-person"))
    finalizeRawUpload("fence-race")
    workItemTransport.awaitIdle()
    val upload = listUploads().single()
    val directTask =
      listAvailabilityTasks(upload.name).single { it.cmmsModelLine == DIRECT_MODEL_LINE }
    metadataStorage.pauseNextSyncStart()

    val processing =
      async(Dispatchers.Default) { runCatching { processAvailabilityTask(directTask) } }
    metadataStorage.awaitPausedSyncStart()
    writeRawFile("fence-race", "input.parquet", listOf("corrected-person"))
    finalizeRawUpload("fence-race")
    workItemTransport.awaitIdle()
    assertThat(listCorrectionCandidates()).hasSize(1)

    metadataStorage.releasePausedSyncStart()
    assertThat(processing.await().isSuccess).isTrue()
    assertThat(listMetadata().map { it.modelLine }).containsExactly(DIRECT_MODEL_LINE)

    val memoizedTask =
      listAvailabilityTasks(upload.name).single { it.cmmsModelLine == MEMOIZED_MODEL_LINE }
    assertThat(runCatching { processAvailabilityTask(memoizedTask) }.isFailure).isTrue()
    assertThat(listMetadata().none { it.modelLine == MEMOIZED_MODEL_LINE }).isTrue()
  }

  @Test
  fun `external WorkItem rejects a mutable snapshot and a newer done generation converges`() =
    runBlocking {
      val datePrefix = "$externalOutputPrefix/model-line/direct/$EVENT_DATE"
      val dataAUri = "$datePrefix/external-a.riegeli"
      val sidecarAUri = "$dataAUri.metadata.binpb"
      val dataBUri = "$datePrefix/external-b.riegeli"
      val sidecarBUri = "$dataBUri.metadata.binpb"
      outputEventStorage.writeBlob(blobKey(dataAUri), flowOf(ByteString.copyFromUtf8("a-v1")))
      outputEventStorage.writeBlob(
        blobKey(sidecarAUri),
        flowOf(externalBlobDetails(dataAUri, "external-a").toByteString()),
      )
      val pause =
        pauseNextExternalAvailabilityStage(DataAvailabilitySync.Stage.METADATA_PERSISTENCE)
      val doneKey = blobKey("$datePrefix/done")
      val firstDone =
        outputEventStorage.writeBlob(doneKey, flowOf(ByteString.EMPTY))
          as ConditionalOperationStorageClient.Blob

      pause.awaitReached()
      outputEventStorage.writeBlob(blobKey(dataAUri), flowOf(ByteString.copyFromUtf8("a-v2")))
      outputEventStorage.writeBlob(blobKey(dataBUri), flowOf(ByteString.copyFromUtf8("b")))
      outputEventStorage.writeBlob(
        blobKey(sidecarBUri),
        flowOf(externalBlobDetails(dataBUri, "external-b").toByteString()),
      )
      pause.release()
      workItemTransport.awaitIdle(allowFailures = true)

      assertThat(listMetadata()).isEmpty()
      assertThat(dataProvidersService.requests).isEmpty()
      val firstTask =
        listExternalAvailabilityTasks().single {
          it.doneBlobGeneration == firstDone.freshnessToken.toLong()
        }
      assertThat(firstTask.state).isEqualTo(WorkItem.State.FAILED)
      assertThat(firstTask.attemptCount).isEqualTo(pipelineConfig.maxDeliveryAttempts)

      val secondDone =
        outputEventStorage.writeBlob(doneKey, flowOf(ByteString.EMPTY))
          as ConditionalOperationStorageClient.Blob
      workItemTransport.awaitIdle(allowFailures = true)

      assertThat(listMetadata().map { it.blobUri }).containsExactly(sidecarAUri, sidecarBUri)
      assertThat(dataProvidersService.requests).hasSize(1)
      val secondTask =
        listExternalAvailabilityTasks().single {
          it.doneBlobGeneration == secondDone.freshnessToken.toLong()
        }
      assertThat(secondTask.state).isEqualTo(WorkItem.State.SUCCEEDED)

      processExternalAvailabilityTask(firstTask)
      assertThat(listMetadata()).hasSize(2)
      assertThat(dataProvidersService.requests).hasSize(1)
    }

  @Test
  fun `external append without metadata fails and refinalized repair registers once`(): Unit =
    runBlocking {
      val prefix = "$externalOutputPrefix/model-line/direct/$EVENT_DATE"
      for (name in listOf("a", "b", "c")) {
        val dataUri = "$prefix/$name"
        outputEventStorage.writeBlob(blobKey(dataUri), flowOf(ByteString.copyFromUtf8(name)))
        outputEventStorage.writeBlob(
          blobKey("$dataUri.metadata.binpb"),
          flowOf(externalBlobDetails(dataUri, name).toByteString()),
        )
      }
      val doneKey = blobKey("$prefix/done")
      outputEventStorage.writeBlob(doneKey, flowOf(ByteString.EMPTY))
      workItemTransport.awaitIdle()
      endpointFailure.getAndSet(null)?.let {
        throw AssertionError("Initial external upload failed", it)
      }
      val originalMetadata = listMetadata().associateBy { it.blobUri }
      assertThat(originalMetadata).hasSize(3)
      val originalPublications = dataProvidersService.requests.toList()

      val addedUri = "$prefix/d"
      outputEventStorage.writeBlob(blobKey(addedUri), flowOf(ByteString.copyFromUtf8("d")))
      val incompleteDone =
        outputEventStorage.writeBlob(doneKey, flowOf(ByteString.EMPTY))
          as ConditionalOperationStorageClient.Blob
      workItemTransport.awaitIdle(allowFailures = true)
      val failed =
        listExternalAvailabilityTasks().single {
          it.doneBlobGeneration == incompleteDone.freshnessToken.toLong()
        }
      assertThat(failed.state).isEqualTo(WorkItem.State.FAILED)
      assertThat(failed.attemptCount).isEqualTo(pipelineConfig.maxDeliveryAttempts)
      assertThat(listMetadata().associateBy { it.blobUri }).isEqualTo(originalMetadata)
      assertThat(dataProvidersService.requests)
        .containsExactlyElementsIn(originalPublications)
        .inOrder()
      val incompleteMarker = checkNotNull(outputEventStorage.getBlob(doneKey))
      assertThat(DataAvailabilityBlobs.isSynced(incompleteMarker)).isFalse()
      assertThat(DataAvailabilityBlobs.isDataAvailabilityPublished(incompleteMarker)).isFalse()
      endpointFailure.getAndSet(null)

      outputEventStorage.writeBlob(
        blobKey("$addedUri.metadata.binpb"),
        flowOf(externalBlobDetails(addedUri, "d").toByteString()),
      )
      val repairedDone =
        outputEventStorage.writeBlob(doneKey, flowOf(ByteString.EMPTY))
          as ConditionalOperationStorageClient.Blob
      workItemTransport.awaitIdle(allowFailures = true)
      endpointFailure.getAndSet(null)?.let {
        throw AssertionError("Repaired external upload failed", it)
      }
      val repaired =
        listExternalAvailabilityTasks().single {
          it.doneBlobGeneration == repairedDone.freshnessToken.toLong()
        }
      assertThat(repaired.state).isEqualTo(WorkItem.State.SUCCEEDED)
      val finalMetadata = listMetadata().associateBy { it.blobUri }
      assertThat(finalMetadata).hasSize(4)
      for ((uri, metadata) in originalMetadata) {
        assertThat(finalMetadata.getValue(uri).name).isEqualTo(metadata.name)
      }
      assertThat(finalMetadata.keys).contains("$addedUri.metadata.binpb")
      val publicationsAfterRepair = dataProvidersService.requests.toList()
      processExternalAvailabilityTask(repaired)
      processExternalAvailabilityTask(failed)
      assertThat(listMetadata().associateBy { it.blobUri }).isEqualTo(finalMetadata)
      assertThat(dataProvidersService.requests)
        .containsExactlyElementsIn(publicationsAfterRepair)
        .inOrder()
    }

  private fun externalBlobDetails(dataUri: String, eventGroupReferenceId: String): BlobDetails =
    blobDetails {
      blobUri = dataUri
      this.eventGroupReferenceId = eventGroupReferenceId
      modelLine = DIRECT_MODEL_LINE
      interval =
        com.google.type.interval {
          startTime = EVENT_DATE.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
          endTime = EVENT_DATE.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
        }
    }

  @Test
  fun `external watched path uses DataWatcher while internal output uses WorkItems`() =
    runBlocking {
      setVisibleModelLines(DIRECT_MODEL_LINE)
      writeRawFile("internal-owned", "input.parquet", listOf("internal-person"))
      val internalGeneration = finalizeRawUpload("internal-owned")
      awaitPipelineIdle()
      val internalUpload = listUploads().single { it.doneBlobGeneration == internalGeneration }
      assertThat(listModelLines(internalUpload.name).single().state)
        .isEqualTo(RawImpressionUploadModelLine.State.COMPLETED)
      assertThat(listAvailabilityTasks(internalUpload.name).single().state)
        .isEqualTo(WorkItem.State.SUCCEEDED)
      assertReadablePeople(DIRECT_MODEL_LINE, setOf("internal-person"))
      assertThat(externalAvailabilityDeliveries.get()).isEqualTo(0)

      val externalDataUri =
        "$externalOutputPrefix/model-line/direct/$EVENT_DATE/external-output.riegeli"
      val externalSidecarUri = "$externalDataUri.metadata.binpb"
      outputEventStorage.writeBlob(blobKey(externalDataUri), flowOf(ByteString.EMPTY))
      outputEventStorage.writeBlob(
        blobKey(externalSidecarUri),
        flowOf(
          blobDetails {
              blobUri = externalDataUri
              eventGroupReferenceId = "external-event-group"
              modelLine = DIRECT_MODEL_LINE
              interval =
                com.google.type.interval {
                  startTime = EVENT_DATE.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
                  endTime =
                    EVENT_DATE.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
                }
            }
            .toByteString()
        ),
      )
      val externalDoneKey = blobKey("$externalOutputPrefix/model-line/direct/$EVENT_DATE/done")
      outputEventStorage.writeBlob(externalDoneKey, flowOf(ByteString.EMPTY))
      workItemTransport.awaitIdle()
      endpointFailure.getAndSet(null)?.let {
        throw AssertionError("External finalized-object delivery failed", it)
      }

      assertThat(externalAvailabilityDeliveries.get()).isEqualTo(1)
      val metadata = listMetadata().single { it.rawImpressionUpload.isEmpty() }
      assertThat(metadata.modelLine).isEqualTo(DIRECT_MODEL_LINE)
      assertThat(metadata.rawImpressionUpload).isEmpty()
      assertThat(metadata.state).isEqualTo(ImpressionMetadata.State.ACTIVE)
    }
}
