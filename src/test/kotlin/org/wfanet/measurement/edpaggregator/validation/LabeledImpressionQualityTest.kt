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

package org.wfanet.measurement.edpaggregator.validation

import com.google.common.truth.Truth.assertThat
import org.junit.Test

class LabeledImpressionQualityTest {
  private val baseline =
    LabeledImpressionQuality.Baseline(1, 1600, 2000, 0.03, List(16) { 1.0 / 16 })

  @Test
  fun `unconfigured and small samples produce no signal`() {
    val diagnostic = LabeledImpressionQuality(baseline)
    repeat(999) { diagnostic.add(1) }
    assertThat(diagnostic.compare()).isEqualTo(LabeledImpressionQuality.Signals())
    val noBaseline = LabeledImpressionQuality(null)
    repeat(2000) { noBaseline.add(1) }
    assertThat(noBaseline.compare()).isEqualTo(LabeledImpressionQuality.Signals())
  }

  @Test
  fun `only anomalous upload emits concentration and range shift signals`() {
    val healthy = LabeledImpressionQuality(baseline)
    for (vid in 1L..1600L) healthy.add(vid)
    assertThat(healthy.compare()).isEqualTo(LabeledImpressionQuality.Signals())
    val shifted = LabeledImpressionQuality(baseline)
    repeat(2000) { shifted.add(1) }
    assertThat(shifted.compare()).isEqualTo(LabeledImpressionQuality.Signals(true, true))
  }
}
