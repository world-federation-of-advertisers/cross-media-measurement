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

package org.wfanet.measurement.duchy.mill.trustee.v2

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertFailsWith
import kotlinx.coroutines.ExecutorCoroutineDispatcher
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

@RunWith(JUnit4::class)
class ByteStringFlowInputStreamTest {
  @Test
  fun `readAllBytes returns every chunk in order`() {
    val chunks: List<ByteString> = (0 until 10).map { chunkOf(start = it * 7, size = 7) }

    val bytes: ByteArray = ByteStringFlowInputStream(chunks.asFlow()).use { it.readAllBytes() }

    assertThat(bytes).isEqualTo(ByteArray(70) { it.toByte() })
  }

  @Test
  fun `readNBytes reads across chunk boundaries`() {
    val chunks: List<ByteString> = listOf(chunkOf(0, 3), chunkOf(3, 5), chunkOf(8, 2))

    ByteStringFlowInputStream(chunks.asFlow(), bufferedChunks = 1).use { stream ->
      assertThat(stream.readNBytes(4)).isEqualTo(byteArrayOf(0, 1, 2, 3))
      assertThat(stream.readNBytes(6)).isEqualTo(byteArrayOf(4, 5, 6, 7, 8, 9))
      assertThat(stream.read()).isEqualTo(-1)
    }
  }

  @Test
  fun `read returns unsigned bytes`() {
    val chunk: ByteString = ByteString.copyFrom(byteArrayOf(-1, -128, 127))

    ByteStringFlowInputStream(listOf(chunk).asFlow()).use { stream ->
      assertThat(stream.read()).isEqualTo(255)
      assertThat(stream.read()).isEqualTo(128)
      assertThat(stream.read()).isEqualTo(127)
      assertThat(stream.read()).isEqualTo(-1)
    }
  }

  @Test
  fun `read returns end of stream for empty content`() {
    ByteStringFlowInputStream(emptyFlow()).use { stream -> assertThat(stream.read()).isEqualTo(-1) }
  }

  @Test
  fun `read rethrows the content's exception after the chunks before it`() {
    val content: Flow<ByteString> = flow {
      emit(chunkOf(0, 2))
      throw IllegalStateException("storage failure")
    }

    ByteStringFlowInputStream(content).use { stream ->
      assertThat(stream.readNBytes(2)).isEqualTo(byteArrayOf(0, 1))
      val exception = assertFailsWith<IllegalStateException> { stream.read() }
      assertThat(exception).hasMessageThat().isEqualTo("storage failure")
    }
  }

  @Test
  fun `stream collects at most bufferedChunks ahead of the reader`() {
    val emitted = AtomicInteger()
    val content: Flow<ByteString> = flow {
      repeat(1000) {
        emit(chunkOf(0, 1))
        emitted.incrementAndGet()
      }
    }

    ByteStringFlowInputStream(content, bufferedChunks = 2).use { stream ->
      assertThat(stream.read()).isEqualTo(0)
      // Give the collector time to run ahead if it could.
      Thread.sleep(500)

      // One chunk read, two buffered and at most one more waiting to be buffered.
      assertThat(emitted.get()).isAtMost(4)
    }
  }

  @Test
  fun `close stops collecting unbounded content`() {
    val stopped = CountDownLatch(1)
    val content: Flow<ByteString> = flow {
      try {
        while (true) {
          emit(chunkOf(0, 1))
        }
      } finally {
        stopped.countDown()
      }
    }

    val stream = ByteStringFlowInputStream(content)
    assertThat(stream.read()).isEqualTo(0)
    stream.close()

    assertThat(stopped.await(10, TimeUnit.SECONDS)).isTrue()
  }

  @Test
  fun `streams make progress when there are more streams than dispatcher threads`() {
    val ioThread: ExecutorCoroutineDispatcher =
      Executors.newSingleThreadExecutor().asCoroutineDispatcher()
    val reader: ExecutorService = Executors.newSingleThreadExecutor()
    val streams: List<ByteStringFlowInputStream> =
      (0 until 3).map { index ->
        val chunks: List<ByteString> =
          (0 until 5).map { chunkOf(start = index * 10 + it, size = 1) }
        ByteStringFlowInputStream(chunks.asFlow(), ioThread, bufferedChunks = 1)
      }
    try {
      // The other streams fill their buffers first. Reading the last one needs its collector to run
      // on the only thread while they wait.
      val bytes: ByteArray =
        reader.submit<ByteArray> { streams.last().readAllBytes() }.get(10, TimeUnit.SECONDS)

      assertThat(bytes).isEqualTo(byteArrayOf(20, 21, 22, 23, 24))
    } finally {
      streams.forEach { it.close() }
      reader.shutdownNow()
      ioThread.close()
    }
  }

  companion object {
    /** Returns a chunk of [size] bytes counting up from [start]. */
    private fun chunkOf(start: Int, size: Int): ByteString =
      ByteString.copyFrom(ByteArray(size) { (start + it).toByte() })
  }
}
