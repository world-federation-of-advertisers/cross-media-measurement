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
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

@RunWith(JUnit4::class)
class GaussianMechanismTest {
  @Test
  fun `sigma returns the analytic Gaussian standard deviation`() {
    assertThat(GaussianMechanism.sigma(DifferentialPrivacyParams(1.0, 1E-12)))
      .isWithin(TOLERANCE)
      .of(6.55780908203125)
  }

  @Test
  fun `rho scales with the square of the sensitivity`() {
    val params = DifferentialPrivacyParams(1.0, 1E-12)
    val sigma = GaussianMechanism.sigma(params)

    assertThat(GaussianMechanism.rho(params, 1.0)).isWithin(TOLERANCE).of(0.5 / (sigma * sigma))
    assertThat(GaussianMechanism.rho(params, 2.0))
      .isWithin(TOLERANCE)
      .of(4 * GaussianMechanism.rho(params, 1.0))
  }

  companion object {
    private const val TOLERANCE = 1E-10
  }
}
