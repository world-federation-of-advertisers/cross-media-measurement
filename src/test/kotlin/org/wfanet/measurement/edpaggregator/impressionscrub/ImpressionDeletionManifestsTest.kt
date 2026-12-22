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

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import java.util.Properties
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.eq
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.StagedReplacement
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.StagingState
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionBatchReceipt

class ImpressionDeletionManifestsTest {
  @Test
  fun `refuses a sealed plan from before registered-file planning`() =
    runBlocking<Unit> {
      val objects = MemoryImpressionDeletionManifestObjects()
      // A preview plan with planner attempt, batch count, lane count, and inventory count all 1.
      objects.create("plan.pb", byteArrayOf(0x08, 1, 0x10, 1, 0x18, 1, 0x20, 1))
      val failure =
        assertFailsWith<IllegalStateException> { ImpressionDeletionManifests(objects).getPlan() }
      assertThat(failure).hasMessageThat().contains("before registered-file planning")
    }

  @Test
  fun `refuses a receipt from a worker that only cleared the matching column`() =
    runBlocking<Unit> {
      val objects = MemoryImpressionDeletionManifestObjects()
      val manifests = ImpressionDeletionManifests(objects)
      val family = family(1)
      val plan = manifests.seal(1, ImpressionDeletionBatchConfiguration(), flowOf(family))
      val batch = manifests.loadBatch(plan, 0)
      objects.create(
        "attempt-1/receipts/0.pb",
        ImpressionDeletionBatchReceipt.getDefaultInstance().toByteArray(),
      )
      val failure = assertFailsWith<IllegalStateException> { manifests.loadReceipt(plan, batch) }
      assertThat(failure).hasMessageThat().contains("without clearing all configured identities")
    }

  @Test
  fun `writer registration retries a create race without losing the older attempt`() =
    runBlocking<Unit> {
      val storage: Storage = mock()
      val existing: Blob = mock()
      val builder: Blob.Builder = mock()
      val updated: Blob = mock()
      val key = "attempt-1/writers/0"
      val prefix = ObjectPrefix("private", "deletion-manifests/request")
      val id = BlobId.of(prefix.bucket, "${prefix.key}/$key")
      whenever(storage.get(id)).thenReturn(null, existing)
      whenever(
          storage.create(
            any<BlobInfo>(),
            any<ByteArray>(),
            eq(Storage.BlobTargetOption.doesNotExist()),
          )
        )
        .thenThrow(StorageException(412, "Another writer created the gate"))
      whenever(existing.metadata)
        .thenReturn(
          mapOf("latest-attempt" to "1", "outstanding-attempts" to "1", "closed" to "false")
        )
      whenever(existing.toBuilder()).thenReturn(builder)
      whenever(builder.setMetadata(any())).thenReturn(builder)
      whenever(builder.build()).thenReturn(updated)

      val objects = GcsImpressionDeletionManifestObjects(storage, prefix)
      val state =
        objects.updateStagingState(key) {
          it.copy(latestAttempt = 2, outstandingAttempts = it.outstandingAttempts + 2)
        }

      assertThat(state.outstandingAttempts).containsExactly(1, 2)
      val createInfo = argumentCaptor<BlobInfo>()
      verify(storage)
        .create(createInfo.capture(), any<ByteArray>(), eq(Storage.BlobTargetOption.doesNotExist()))
      assertThat(createInfo.firstValue.metadata).doesNotContainKey("recoverable-attempts")
      val metadata = argumentCaptor<Map<String, String?>>()
      verify(builder).setMetadata(metadata.capture())
      assertThat(metadata.firstValue)
        .containsExactly(
          "latest-attempt",
          "2",
          "outstanding-attempts",
          "1,2",
          "closed",
          "false",
          "session-record-format",
          "per-upload",
          "recoverable-attempts",
          null,
        )
      verify(storage)
        .update(
          updated,
          Storage.BlobTargetOption.generationMatch(),
          Storage.BlobTargetOption.metagenerationMatch(),
        )
    }

  @Test
  fun `clearing the last recoverable writer removes the metadata key`() =
    runBlocking<Unit> {
      val storage: Storage = mock()
      val blob: Blob = mock()
      val builder: Blob.Builder = mock()
      val key = "attempt-1/writers/0"
      val prefix = ObjectPrefix("private", "deletion-manifests/request")
      val id = BlobId.of(prefix.bucket, "${prefix.key}/$key")
      val cloudMetadata =
        mutableMapOf(
          "latest-attempt" to "1",
          "outstanding-attempts" to "1",
          "recoverable-attempts" to "1",
          "session-record-format" to "per-upload",
          "closed" to "false",
        )
      whenever(storage.get(id)).thenReturn(blob)
      whenever(blob.metadata).thenAnswer { cloudMetadata.toMap() }
      whenever(blob.toBuilder()).thenReturn(builder)
      val patch = argumentCaptor<Map<String, String?>>()
      whenever(builder.setMetadata(patch.capture())).thenReturn(builder)
      whenever(builder.build()).thenReturn(blob)
      whenever(
          storage.update(
            eq(blob),
            eq(Storage.BlobTargetOption.generationMatch()),
            eq(Storage.BlobTargetOption.metagenerationMatch()),
          )
        )
        .thenAnswer {
          for ((name, value) in patch.firstValue) {
            if (value == null) cloudMetadata.remove(name) else cloudMetadata[name] = value
          }
          blob
        }

      val objects = GcsImpressionDeletionManifestObjects(storage, prefix)
      val settled =
        objects.updateStagingState(key) {
          it.copy(outstandingAttempts = emptySet(), recoverableAttempts = emptySet())
        }
      assertThat(patch.firstValue).containsEntry("recoverable-attempts", null)
      assertThat(cloudMetadata).doesNotContainKey("recoverable-attempts")
      assertThat(objects.readStagingState(key)).isEqualTo(settled)
    }

  @Test
  fun `stale recovery metadata is ignored for a settled attempt`() =
    runBlocking<Unit> {
      val storage: Storage = mock()
      val blob: Blob = mock()
      val key = "attempt-1/writers/0"
      val prefix = ObjectPrefix("private", "deletion-manifests/request")
      whenever(storage.get(BlobId.of(prefix.bucket, "${prefix.key}/$key"))).thenReturn(blob)
      whenever(blob.metadata)
        .thenReturn(
          mapOf(
            "latest-attempt" to "1",
            "outstanding-attempts" to "",
            "recoverable-attempts" to "1",
            "session-record-format" to "per-upload",
            "closed" to "false",
          )
        )
      val objects = GcsImpressionDeletionManifestObjects(storage, prefix)
      assertThat(objects.readStagingState(key)).isEqualTo(StagingState(latestAttempt = 1))
    }

  @Test
  fun `recovery refuses an outstanding gate written by the previous resumable upload format`() =
    runBlocking<Unit> {
      val storage: Storage = mock()
      val oldGate: Blob = mock()
      val key = "attempt-1/writers/0"
      val prefix = ObjectPrefix("private", "deletion-manifests/request")
      whenever(storage.get(BlobId.of(prefix.bucket, "${prefix.key}/$key"))).thenReturn(oldGate)
      whenever(oldGate.metadata)
        .thenReturn(
          mapOf(
            "latest-attempt" to "1",
            "outstanding-attempts" to "1",
            "recoverable-attempts" to "1",
            "closed" to "false",
          )
        )

      val objects = GcsImpressionDeletionManifestObjects(storage, prefix)
      val failure =
        assertFailsWith<IllegalStateException> {
          objects.updateStagingState(key) { it.copy(closed = true) }
        }
      assertThat(failure).hasMessageThat().contains("unsupported record format")
    }

  @Test
  fun `new finalizer verifies a lost upload before it starts and fences enrollment by the old attempt`() =
    runBlocking<Unit> {
      val objects = MemoryImpressionDeletionManifestObjects()
      val session = StagingUploadSession("gs://fixture/staging/first", "session-1")
      val running = CompletableDeferred<Unit>()
      val resumed = CompletableDeferred<Unit>()
      val settled = mutableListOf<String>()
      val manifests =
        ImpressionDeletionManifests(objects) {
          assertThat(it.destinationUri).isEqualTo(session.destinationUri)
          settled += it.sessionUri
        }
      val plan = manifests.seal(1, configuration(lanes = 1), emptyFlow())
      val first = async {
        assertFailsWith<IllegalStateException> {
          manifests.withStagingAttempt(plan, null, 1) { uploads ->
            uploads.register(session)
            running.complete(Unit)
            resumed.await()
            // This worker still has a lease locally, but its read of the writer gate is stale.
            uploads.register(StagingUploadSession("gs://fixture/staging/late", "session-late"))
          }
        }
      }
      running.await()
      manifests.withStagingAttempt(plan, null, 2) {
        assertThat(settled).containsExactly(session.sessionUri)
        resumed.complete(Unit)
        first.await()
      }
      manifests.withStagingAttempt(plan, null, 3) {
        assertThat(settled).containsExactly(session.sessionUri)
      }
    }

  @Test
  fun `a lost enrollment response does not prevent the next finalizer from starting`() =
    runBlocking<Unit> {
      val backing = MemoryImpressionDeletionManifestObjects()
      var lastState = StagingState()
      var loseResponse = true
      val objects =
        object : ImpressionDeletionManifests.Objects by backing {
          override suspend fun updateStagingState(
            key: String,
            update: (StagingState) -> StagingState,
          ): StagingState {
            val persisted = backing.updateStagingState(key, update)
            lastState = persisted
            if (loseResponse && persisted.outstandingAttempts == setOf(1)) {
              loseResponse = false
              error("Storage saved the enrollment but its response was lost")
            }
            return persisted
          }
        }
      val manifests =
        ImpressionDeletionManifests(objects) {
          error("The first attempt could not start a session")
        }
      val plan = manifests.seal(1, configuration(lanes = 1), emptyFlow())
      val failure =
        assertFailsWith<IllegalStateException> {
          manifests.withStagingAttempt(plan, null, 1) { error("The first attempt started writing") }
        }
      assertThat(failure).hasMessageThat().contains("response was lost")
      assertThat(lastState.recoverableAttempts).containsExactly(1)
      assertThat(backing.listKeys("attempt-1/writers/apply-sessions/1/").toList()).isEmpty()

      manifests.withStagingAttempt(plan, null, 2) {
        assertThat(lastState.outstandingAttempts).containsExactly(2)
      }
      assertThat(lastState.outstandingAttempts).isEmpty()
    }

  @Test
  fun `a record created after staging closes cannot authorize an upload`() =
    runBlocking<Unit> {
      val backing = MemoryImpressionDeletionManifestObjects()
      val beforeCreate = CompletableDeferred<Unit>()
      val resumeCreate = CompletableDeferred<Unit>()
      val prefix = "attempt-1/writers/0-sessions/1/"
      val objects =
        object : ImpressionDeletionManifests.Objects by backing {
          override suspend fun create(key: String, value: ByteArray): ByteArray {
            if (key.startsWith(prefix)) {
              beforeCreate.complete(Unit)
              resumeCreate.await()
            }
            return backing.create(key, value)
          }
        }
      val manifests =
        ImpressionDeletionManifests(objects) { error("No upload was authorized before closure") }
      val plan = manifests.seal(1, configuration(lanes = 1), flowOf(family(1)))
      val stale = async {
        assertFailsWith<IllegalStateException> {
          manifests.withStagingAttempt(plan, 0, 1) { uploads ->
            uploads.register(StagingUploadSession("gs://fixture/staging/late", "session-late"))
            error("The old worker was authorized to send bytes")
          }
        }
      }
      beforeCreate.await()
      manifests.closeBatchStaging(plan, 0)
      resumeCreate.complete(Unit)
      assertThat(stale.await()).hasMessageThat().contains("no longer belongs")
      assertThat(backing.listKeys(prefix).toList()).hasSize(1)
      manifests.closeBatchStaging(plan, 0)
    }

  @Test
  fun `overlapping uploads do not update the gate and cleanup retries only unconfirmed uploads`() =
    runBlocking<Unit> {
      val backing = MemoryImpressionDeletionManifestObjects()
      var gateUpdates = 0
      val objects =
        object : ImpressionDeletionManifests.Objects by backing {
          override suspend fun updateStagingState(
            key: String,
            update: (StagingState) -> StagingState,
          ): StagingState {
            gateUpdates++
            return backing.updateStagingState(key, update)
          }
        }
      val lookedUp = mutableListOf<String>()
      var storageUnavailable = true
      val manifests =
        ImpressionDeletionManifests(objects) {
          lookedUp += it.sessionUri
          check(!storageUnavailable || lookedUp.size == 1) { "Storage could not verify the upload" }
        }
      val plan = manifests.seal(1, configuration(lanes = 1), flowOf(family(1)))

      assertFailsWith<IllegalStateException> {
        manifests.withStagingAttempt(plan, 0, 1) { uploads ->
          val acknowledge = coroutineScope {
            (0 until 240)
              .map { i ->
                async {
                  uploads.register(StagingUploadSession("gs://fixture/staging/$i", "session-$i"))
                }
              }
              .awaitAll()
          }
          for (settle in acknowledge.dropLast(2)) settle()
        }
      }
      assertThat(gateUpdates).isEqualTo(1)

      assertFailsWith<IllegalStateException> { manifests.closeBatchStaging(plan, 0) }
      assertThat(lookedUp).containsExactly("session-238", "session-239")
      val unconfirmed = lookedUp.last()
      lookedUp.clear()
      storageUnavailable = false

      manifests.closeBatchStaging(plan, 0)
      assertThat(lookedUp).containsExactly(unconfirmed)
    }

  @Test
  fun `batch cleanup remains blocked until storage confirms the interrupted upload ended`() =
    runBlocking<Unit> {
      val objects = MemoryImpressionDeletionManifestObjects()
      val session = StagingUploadSession("gs://fixture/staging/batch", "session-2")
      var confirmed = false
      val manifests =
        ImpressionDeletionManifests(objects) {
          assertThat(it.sessionUri).isEqualTo(session.sessionUri)
          check(confirmed) { "Storage could not verify the upload" }
        }
      val plan = manifests.seal(1, configuration(lanes = 1), flowOf(family(1)))
      assertFailsWith<IllegalStateException> {
        manifests.withStagingAttempt(plan, 0, 1) { uploads ->
          uploads.register(session)
          error("Attempt shut down")
        }
      }
      assertFailsWith<IllegalStateException> { manifests.closeBatchStaging(plan, 0) }
      assertFailsWith<IllegalStateException> { manifests.withStagingAttempt(plan, 0, 2) {} }
      confirmed = true
      manifests.closeBatchStaging(plan, 0)
    }

  @Test
  fun `interrupted planning does not expose unfinished batches`() =
    runBlocking<Unit> {
      val storage = MemoryImpressionDeletionManifestObjects()
      val manifests = ImpressionDeletionManifests(storage)
      val config = configuration(lanes = 3)
      assertFailsWith<IllegalStateException> {
        manifests.seal(
          1,
          config,
          flow {
            emit(family(1))
            error("Metadata Storage listing interrupted")
          },
        )
      }
      assertThat(manifests.getPlan()).isNull()

      val plan = manifests.seal(2, config, flowOf(family(2), family(3)))
      assertThat(plan.attempt).isEqualTo(2)
      assertThat(plan.dispatch.maxConcurrentBatches).isEqualTo(3)
      assertThat(manifests.loadBatch(plan, 0).files).containsExactly(family(2).version)
      assertThat(manifests.loadBatch(plan, 1).files).containsExactly(family(3).version)
      val retry = manifests.seal(3, configuration(lanes = 4), emptyFlow())
      assertThat(retry).isEqualTo(plan)
      assertThat(
          (0 until retry.dispatch.batchCount).flatMap { manifests.loadBatch(retry, it).files }
        )
        .containsExactly(family(2).version, family(3).version)
        .inOrder()
    }

  @Test
  fun `manifests preserve two exact generations with the same URI`() =
    runBlocking<Unit> {
      val manifests = ImpressionDeletionManifests(MemoryImpressionDeletionManifestObjects())
      val a = family(1)
      val b = family(2).copy(version = a.version.copy(generation = 2))
      val plan = manifests.seal(1, ImpressionDeletionBatchConfiguration(), flowOf(a, b))
      assertThat(manifests.loadBatch(plan, 0).files).containsExactly(a.version, b.version).inOrder()
    }

  @Test
  fun `empty receipts are durable and retained with all completed batches`() =
    runBlocking<Unit> {
      val storage = MemoryImpressionDeletionManifestObjects()
      val manifests = ImpressionDeletionManifests(storage)
      val plan =
        manifests.seal(1, configuration(lanes = 2), flowOf(family(1), family(2), family(3)))
      val first = manifests.loadBatch(plan, 0)
      val second = manifests.loadBatch(plan, 1)
      val tail = manifests.loadBatch(plan, 2)
      assertThat(manifests.loadReceipt(plan, first)).isNull()
      assertFailsWith<IllegalStateException> { manifests.recordReceipt(plan, tail, emptyList()) }

      manifests.recordReceipt(plan, first, emptyList())
      assertThat(manifests.allStaged(plan)).isFalse()
      assertThat(manifests.loadReceipt(plan, first)).isEmpty()

      val replacement =
        StagedReplacement(
          family(3).version,
          ScrubObjectVersion("gs://staging/verified.parquet", 10),
        )
      assertFailsWith<IllegalStateException> {
        manifests.recordReceipt(plan, tail, listOf(replacement, replacement))
      }
      manifests.recordReceipt(plan, tail, listOf(replacement))
      assertThat(manifests.recordReceipt(plan, tail, emptyList())).containsExactly(replacement)
      // The highest-index receipt is present, but the other lane is still unfinished.
      assertThat(manifests.allStaged(plan)).isFalse()

      manifests.recordReceipt(plan, second, emptyList())
      storage.readKeys.clear()
      assertThat(manifests.allStaged(plan)).isTrue()
      assertThat(storage.readKeys.filter { "/receipts/" in it })
        .containsExactly("attempt-1/receipts/1.pb", "attempt-1/receipts/2.pb")
    }

  @Test
  fun `staging checks predecessor presence but receipt creation validates it`() =
    runBlocking<Unit> {
      val storage = MemoryImpressionDeletionManifestObjects()
      val manifests = ImpressionDeletionManifests(storage)
      val plan = manifests.seal(1, configuration(lanes = 1), flowOf(family(1), family(2)))
      val batch = manifests.loadBatch(plan, 1)
      storage.readKeys.clear()

      assertFailsWith<IllegalStateException> { manifests.assertPredecessorRecorded(plan, 1) }

      // This object passes the metadata check but cannot prove that its batch completed.
      storage.create(
        "attempt-1/receipts/0.pb",
        ImpressionDeletionBatchReceipt.newBuilder().setIndex(7).build().toByteArray(),
      )
      manifests.assertPredecessorRecorded(plan, 1)
      assertThat(storage.readKeys).isEmpty()

      assertFailsWith<IllegalStateException> { manifests.recordReceipt(plan, batch, emptyList()) }
      assertThat(manifests.loadReceipt(plan, batch)).isNull()
    }

  @Test
  fun `rejects a receipt for a batch that differs from the sealed inventory`() =
    runBlocking<Unit> {
      val manifests = ImpressionDeletionManifests(MemoryImpressionDeletionManifestObjects())
      val plan = manifests.seal(1, configuration(lanes = 1), flowOf(family(1)))
      val batch = manifests.loadBatch(plan, 0)
      val failure =
        assertFailsWith<IllegalStateException> {
          manifests.recordReceipt(plan, batch.copy(files = emptyList()), emptyList())
        }
      assertThat(failure).hasMessageThat().contains("does not match the sealed batch")
      assertThat(manifests.loadReceipt(plan, batch)).isNull()
      assertThat(manifests.allStaged(plan)).isFalse()
    }

  @Test
  fun `rejects a tail receipt for a different batch`() =
    runBlocking<Unit> {
      val storage = MemoryImpressionDeletionManifestObjects()
      val manifests = ImpressionDeletionManifests(storage)
      val plan = manifests.seal(1, configuration(lanes = 1), flowOf(family(1)))
      storage.create(
        "attempt-1/receipts/0.pb",
        ImpressionDeletionBatchReceipt.newBuilder().setIndex(7).build().toByteArray(),
      )
      assertFailsWith<IllegalStateException> { manifests.allStaged(plan) }
    }

  @Test
  fun `rejects a different generation at the same source URI as staging`() {
    val source = family(1).version
    assertFailsWith<IllegalArgumentException> {
      StagedReplacement(source, source.copy(generation = 2L))
    }
  }

  @Test
  fun `uses registered file sizes to plan exact versions`() =
    runBlocking<Unit> {
      val manifests = ImpressionDeletionManifests(MemoryImpressionDeletionManifestObjects())
      val first = family(1).copy(sizeBytes = 120)
      val second = family(2)
      val config =
        ImpressionDeletionBatchConfiguration(ImpressionScrubBatchLimits(maxBytesPerBatch = 200))

      val plan = manifests.seal(1, config, flowOf(first, second))

      assertThat(plan.dispatch.batchCount).isEqualTo(2)
      assertThat(manifests.loadBatch(plan, 0).files).containsExactly(first.version)
      assertThat(manifests.loadBatch(plan, 1).files).containsExactly(second.version)
    }

  @Test
  fun `reads deployment limits for files bytes and workers`() {
    val properties =
      Properties().apply {
        setProperty("max-files-per-batch", "2")
        setProperty("max-bytes-per-batch", "100")
        setProperty("max-concurrent-batches", "5")
      }
    assertThat(ImpressionDeletionBatchConfiguration.fromProperties(properties))
      .isEqualTo(ImpressionDeletionBatchConfiguration(ImpressionScrubBatchLimits(2, 100), 5))
    properties.setProperty("max-concurrent-batches", "0")
    assertFailsWith<IllegalArgumentException> {
      ImpressionDeletionBatchConfiguration.fromProperties(properties)
    }
  }

  private companion object {
    fun family(index: Long) =
      RegisteredImpressionFile(ScrubObjectVersion("gs://fixture/raw/$index.parquet", index), 100)

    fun configuration(lanes: Int) =
      ImpressionDeletionBatchConfiguration(ImpressionScrubBatchLimits(maxFilesPerBatch = 1), lanes)
  }
}
