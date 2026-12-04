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

import com.google.protobuf.ByteString
import java.io.InputStream
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.BlockingQueue
import java.util.concurrent.TimeUnit
import kotlin.coroutines.cancellation.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.launch

/**
 * A blocking [InputStream] over the chunks of [content].
 *
 * [content] is collected on [dispatcher], which must allow blocking, at most [bufferedChunks]
 * chunks ahead of the reader, so the stream holds a bounded number of chunks rather than the whole
 * content. An exception from [content] is rethrown to the reader. Closing the stream stops the
 * collection.
 */
class ByteStringFlowInputStream(
  content: Flow<ByteString>,
  dispatcher: CoroutineDispatcher = Dispatchers.IO,
  bufferedChunks: Int = 2,
) : InputStream() {
  private sealed interface Item {
    class Chunk(val bytes: ByteString) : Item

    data object End : Item

    class Failure(val cause: Throwable) : Item
  }

  private val items: BlockingQueue<Item> = ArrayBlockingQueue(bufferedChunks)
  private val scope = CoroutineScope(dispatcher + Job())

  /** The unread part of the current chunk. */
  private var current: InputStream = nullInputStream()
  private var done = false

  init {
    require(bufferedChunks > 0) { "bufferedChunks must be positive" }
    scope.launch {
      // Blocks only on the queue, with periodic cancellation checks, on a dispatcher for blocking.
      fun put(item: Item) {
        while (!items.offer(item, PUT_POLL_MILLIS, TimeUnit.MILLISECONDS)) {
          ensureActive()
        }
      }
      val last: Item =
        try {
          content.collect { put(Item.Chunk(it)) }
          Item.End
        } catch (e: CancellationException) {
          throw e
        } catch (e: Throwable) {
          // Any failure must reach the reader, which otherwise waits for an item forever.
          Item.Failure(e)
        }
      put(last)
    }
  }

  override fun read(): Int {
    val byte = ByteArray(1)
    return if (read(byte, 0, 1) == -1) -1 else byte[0].toInt() and 0xFF
  }

  override fun read(b: ByteArray, off: Int, len: Int): Int {
    if (len == 0) {
      return 0
    }
    while (true) {
      val read: Int = current.read(b, off, len)
      if (read != -1) {
        return read
      }
      if (done) {
        return -1
      }
      when (val item: Item = items.take()) {
        is Item.Chunk -> current = item.bytes.newInput()
        Item.End -> {
          done = true
          return -1
        }
        is Item.Failure -> {
          done = true
          throw item.cause
        }
      }
    }
  }

  override fun close() {
    done = true
    current = nullInputStream()
    scope.cancel()
    items.clear()
  }

  companion object {
    private const val PUT_POLL_MILLIS = 100L
  }
}
