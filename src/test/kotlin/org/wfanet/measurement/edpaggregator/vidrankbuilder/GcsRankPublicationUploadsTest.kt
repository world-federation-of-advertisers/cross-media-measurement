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

package org.wfanet.measurement.edpaggregator.vidrankbuilder

import com.google.cloud.WriteChannel
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.ByteBuffer
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.eq
import org.mockito.kotlin.inOrder
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.verifyNoInteractions
import org.mockito.kotlin.whenever
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.StorageClient

class GcsRankPublicationUploadsTest {
  private val snapshotBytes = ByteArrayOutputStream()
  private val dayOnlyBytes = ByteArrayOutputStream()
  private val snapshot = recordingChannel(snapshotBytes)
  private val dayOnly = recordingChannel(dayOnlyBytes)
  private val delegate = mock<ConditionalOperationStorageClient>()
  private val storage = mock<Storage>()
  private val uploads = GcsRankPublicationUploads(storage, BUCKET)

  init {
    whenever(storage.writer(any<BlobInfo>(), eq(Storage.BlobWriteOption.doesNotExist())))
      .thenAnswer { call ->
        when (val key = call.getArgument<BlobInfo>(0).name) {
          SNAPSHOT_KEY -> snapshot
          DAY_ONLY_KEY -> dayOnly
          else -> error("Unexpected rank destination: $key")
        }
      }
  }

  @Test
  fun preparesBothDestinationsAndFinalizesEachBeforeLookup() =
    runBlocking<Unit> {
      val publishedSnapshot = mock<StorageClient.Blob>()
      val publishedDayOnly = mock<StorageClient.Blob>()
      whenever(delegate.getBlob(SNAPSHOT_KEY)).thenReturn(publishedSnapshot)
      whenever(delegate.getBlob(DAY_ONLY_KEY)).thenReturn(publishedDayOnly)

      val prepared = prepare()

      val destinations = argumentCaptor<BlobInfo>()
      verify(storage, times(2))
        .writer(destinations.capture(), eq(Storage.BlobWriteOption.doesNotExist()))
      assertThat(destinations.allValues.map { it.bucket to it.name })
        .containsExactly(BUCKET to SNAPSHOT_KEY, BUCKET to DAY_ONLY_KEY)
      verifyNoInteractions(snapshot, dayOnly, delegate)

      assertThat(
          prepared.writeBlobIfNotFound(SNAPSHOT_KEY, flowOf(ByteString.copyFromUtf8("snapshot")))
        )
        .isSameInstanceAs(publishedSnapshot)
      assertThat(
          prepared.writeBlobIfNotFound(DAY_ONLY_KEY, flowOf(ByteString.copyFromUtf8("day only")))
        )
        .isSameInstanceAs(publishedDayOnly)
      assertThat(snapshotBytes.toString(Charsets.UTF_8)).isEqualTo("snapshot")
      assertThat(dayOnlyBytes.toString(Charsets.UTF_8)).isEqualTo("day only")
      inOrder(snapshot, dayOnly, delegate) {
        verify(snapshot).write(any())
        verify(snapshot).close()
        verify(delegate).getBlob(SNAPSHOT_KEY)
        verify(dayOnly).write(any())
        verify(dayOnly).close()
        verify(delegate).getBlob(DAY_ONLY_KEY)
      }
    }

  @Test
  fun inputFailureDoesNotFinalizeOrLookUpTheObject() =
    runBlocking<Unit> {
      val prepared = prepare()

      assertFailsWith<IOException> {
        prepared.writeBlobIfNotFound(
          SNAPSHOT_KEY,
          flow {
            emit(ByteString.copyFromUtf8("prefix"))
            throw IOException("input failed")
          },
        )
      }

      assertThat(snapshotBytes.toString(Charsets.UTF_8)).isEqualTo("prefix")
      verify(snapshot, never()).close()
      verifyNoInteractions(dayOnly, delegate)
    }

  @Test
  fun failedFinalizationPreconditionDoesNotLookUpTheObject() =
    runBlocking<Unit> {
      val prepared = prepare()
      whenever(snapshot.close()).thenThrow(StorageException(412, "object already exists"))

      val failure =
        assertFailsWith<StorageException> {
          prepared.writeBlobIfNotFound(SNAPSHOT_KEY, flowOf(ByteString.copyFromUtf8("snapshot")))
        }

      assertThat(failure.code).isEqualTo(412)
      verify(snapshot).close()
      verifyNoInteractions(dayOnly, delegate)
    }

  @Test
  fun cancellationDuringPartialWritePreventsAnotherWrite() =
    checkCancellationDuringWrite(firstWriteBytes = 1)

  @Test
  fun cancellationDuringFinalWritePreventsFinalization() =
    checkCancellationDuringWrite(firstWriteBytes = CONTENT.size())

  private fun checkCancellationDuringWrite(firstWriteBytes: Int) =
    runBlocking<Unit> {
      val prepared = prepare()
      val enteredWrite = CompletableDeferred<Unit>()
      val releaseWrite = CountDownLatch(1)
      whenever(snapshot.write(any())).thenAnswer { call ->
        val buffer = call.getArgument<ByteBuffer>(0)
        val count =
          if (enteredWrite.complete(Unit)) {
            check(releaseWrite.await(10, TimeUnit.SECONDS)) { "Test did not release the write" }
            firstWriteBytes
          } else {
            buffer.remaining()
          }
        buffer.position(buffer.position() + count)
        count
      }

      val upload = launch { prepared.writeBlobIfNotFound(SNAPSHOT_KEY, flowOf(CONTENT)) }
      try {
        withTimeout(10_000) { enteredWrite.await() }
        upload.cancel()
      } finally {
        releaseWrite.countDown()
      }
      withTimeout(10_000) { upload.join() }

      verify(snapshot).write(any())
      verify(snapshot, never()).close()
      verifyNoInteractions(dayOnly, delegate)
    }

  private suspend fun prepare() = uploads.prepare(delegate, listOf(SNAPSHOT_KEY, DAY_ONLY_KEY))

  private fun recordingChannel(bytes: ByteArrayOutputStream) =
    mock<WriteChannel> {
      on { write(any()) } doAnswer
        { call ->
          val buffer = call.getArgument<ByteBuffer>(0)
          val chunk = ByteArray(buffer.remaining())
          buffer.get(chunk)
          bytes.write(chunk)
          chunk.size
        }
    }

  companion object {
    private const val BUCKET = "test-bucket"
    private const val SNAPSHOT_KEY = "ranks/snapshot/pool"
    private const val DAY_ONLY_KEY = "ranks/day-only/pool"
    private val CONTENT = ByteString.copyFromUtf8("data")
  }
}
