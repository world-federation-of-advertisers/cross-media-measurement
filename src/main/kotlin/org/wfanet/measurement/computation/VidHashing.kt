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

package org.wfanet.measurement.computation

import com.google.common.hash.Hashing
import com.google.protobuf.ByteString
import it.unimi.dsi.fastutil.Arrays as FastUtilArrays
import it.unimi.dsi.fastutil.Swapper
import it.unimi.dsi.fastutil.ints.IntComparator
import java.nio.ByteOrder
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.Future
import org.wfanet.measurement.common.toByteString

/**
 * The salted VID hash whose rank orders a population's VIDs into frequency vector indexes.
 *
 * A VID's global frequency vector index is the rank of its hash among the hashes of every VID in
 * the population, ties broken by VID.
 */
object VidHashing {
  private const val MIN_VIDS_PER_THREAD = 1024

  /** Default salt. */
  val SALT: ByteString = (1_618_033L + 20_240_417L).toByteString(ByteOrder.BIG_ENDIAN)

  /** Returns the FarmHash fingerprint of [vid], big-endian, followed by [salt]. */
  fun hash(vid: Long, salt: ByteString = SALT): Long {
    val hashInput = vid.toByteString(ByteOrder.BIG_ENDIAN).concat(salt)
    return Hashing.farmHashFingerprint64().hashBytes(hashInput.toByteArray()).asLong()
  }

  /**
   * Sorts [vids], every VID of a population, into rank order, so that each VID's frequency vector
   * index is its position.
   *
   * @param parallelism the maximum number of threads that hash the VIDs, at least 1
   * @param hashFunction the hash of a VID under a salt. Only tests pass another than [hash].
   */
  fun sortByRank(
    vids: IntArray,
    parallelism: Int,
    hashFunction: (Long, ByteString) -> Long = ::hash,
  ) {
    require(parallelism >= 1) { "parallelism must be at least 1, got $parallelism" }
    val hashes = LongArray(vids.size)
    // Each thread hashes at least MIN_VIDS_PER_THREAD VIDs, so that small populations don't start
    // more threads than the work is worth.
    val threads: Int =
      minOf(parallelism, (vids.size + MIN_VIDS_PER_THREAD - 1) / MIN_VIDS_PER_THREAD)
    hashInParallel(vids, hashes, threads, hashFunction)
    FastUtilArrays.parallelQuickSort(
      0,
      vids.size,
      IntComparator { a, b ->
        val byHash = hashes[a].compareTo(hashes[b])
        if (byHash != 0) byHash else vids[a].compareTo(vids[b])
      },
      Swapper { a, b ->
        hashes[a] = hashes[b].also { hashes[b] = hashes[a] }
        vids[a] = vids[b].also { vids[b] = vids[a] }
      },
    )
  }

  /** Sets each of [hashes] to the hash of the VID at the same position of [vids]. */
  private fun hashInParallel(
    vids: IntArray,
    hashes: LongArray,
    parallelism: Int,
    hashFunction: (Long, ByteString) -> Long,
  ) {
    if (parallelism <= 1) {
      for (i in vids.indices) {
        hashes[i] = hashFunction(vids[i].toLong(), SALT)
      }
      return
    }
    val partitionSize: Int = (vids.size + parallelism - 1) / parallelism
    val executor: ExecutorService = Executors.newFixedThreadPool(parallelism)
    try {
      val partitions: List<Future<*>> =
        (0 until vids.size step partitionSize).map { start ->
          executor.submit(
            Runnable {
              for (i in start until minOf(start + partitionSize, vids.size)) {
                hashes[i] = hashFunction(vids[i].toLong(), SALT)
              }
            }
          )
        }
      for (partition in partitions) {
        try {
          partition.get()
        } catch (e: ExecutionException) {
          throw e.cause ?: e
        }
      }
    } finally {
      executor.shutdownNow()
    }
  }
}
