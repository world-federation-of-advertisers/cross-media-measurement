// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.computation

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

@RunWith(JUnit4::class)
class VidHashingTest {
  @Test
  fun `hash returns the salted FarmHash fingerprint that orders frequency vectors`() {
    // Golden values: DataProviders and the TrusTEE v2 Mill must order VIDs identically.
    assertThat(VidHashing.hash(1L)).isEqualTo(7291877513898648417L)
    assertThat(VidHashing.hash(12345L)).isEqualTo(-589574862140868813L)
  }

  @Test
  fun `sortByRank orders VIDs by hash`() {
    val vids = IntArray(1000) { it + 1 }

    VidHashing.sortByRank(vids, parallelism = 1)

    val hashes = vids.map { VidHashing.hash(it.toLong()) }
    assertThat(hashes).isInStrictOrder()
    assertThat(vids.sorted()).isEqualTo((1..1000).toList())
  }

  @Test
  fun `sortByRank breaks hash collisions by VID`() {
    val vids = intArrayOf(5, 2, 4, 1, 3)

    VidHashing.sortByRank(vids, parallelism = 1) { vid, _ -> vid % 2 }

    // Even VIDs hash to 0 and odd ones to 1.
    assertThat(vids.toList()).containsExactly(2, 4, 1, 3, 5).inOrder()
  }

  @Test
  fun `sortByRank returns the same order for any parallelism`() {
    val serial = IntArray(10_001) { it + 1 }.also { VidHashing.sortByRank(it, parallelism = 1) }

    for (parallelism in listOf(2, 3, 8, 20_000)) {
      val parallel = IntArray(10_001) { it + 1 }

      VidHashing.sortByRank(parallel, parallelism)

      assertThat(parallel.toList()).isEqualTo(serial.toList())
    }
  }

  @Test
  fun `sortByRank throws when parallelism is not positive`() {
    assertFailsWith<IllegalArgumentException> {
      VidHashing.sortByRank(intArrayOf(1), parallelism = 0)
    }
  }

  @Test
  fun `hash depends on the salt`() {
    assertThat(VidHashing.hash(1L, ByteString.copyFromUtf8("other salt")))
      .isNotEqualTo(VidHashing.hash(1L))
  }
}
