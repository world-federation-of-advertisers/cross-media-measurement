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

import java.util.concurrent.ConcurrentHashMap
import kotlin.math.exp
import kotlin.math.pow
import org.apache.commons.math3.analysis.solvers.BisectionSolver
import org.apache.commons.math3.distribution.NormalDistribution

/**
 * The analytic Gaussian mechanism: the smallest Gaussian noise that satisfies (epsilon, delta)-DP
 * for a query of unit L2 sensitivity (Theorem 8 of https://arxiv.org/pdf/1805.06530.pdf).
 */
object GaussianMechanism {
  private const val MAX_EVAL = 10000
  private val standardNormalDistribution = NormalDistribution(0.0, 1.0)
  private val sigmas = ConcurrentHashMap<DifferentialPrivacyParams, Double>()

  /** Returns the standard deviation of the noise for [privacyParams] at unit L2 sensitivity. */
  fun sigma(privacyParams: DifferentialPrivacyParams): Double =
    sigmas.getOrPut(privacyParams) { solveSigma(privacyParams.epsilon, privacyParams.delta) }

  /**
   * Returns the zero-concentrated DP charge rho of the noise for [privacyParams] applied to a query
   * of L2 [sensitivity].
   */
  fun rho(privacyParams: DifferentialPrivacyParams, sensitivity: Double): Double =
    0.5 / (sigma(privacyParams) / sensitivity).pow(2)

  /**
   * Solves the standard deviation for [epsilon] and [delta] at unit sensitivity.
   *
   * The exact solution satisfies `solveDelta(epsilon, sigma) = delta`, a transcendental equation
   * whose left-hand side decreases in sigma, so it brackets sigma and then bisects.
   */
  private fun solveSigma(epsilon: Double, delta: Double, startingSigma: Double = 1e-3): Double {
    var sigma = startingSigma
    while (solveDelta(epsilon, sigma) < delta) {
      sigma /= 2
    }
    while (solveDelta(epsilon, sigma) > delta) {
      sigma *= 2
    }
    return BisectionSolver()
      .solve(MAX_EVAL, { x: Double -> solveDelta(epsilon, x) - delta }, sigma / 2, sigma)
  }

  /**
   * Returns delta for [epsilon] and [sigma] at unit sensitivity.
   *
   * With `x = sigma * epsilon + 1 / (2 sigma)`, delta is `sf(x - 1 / sigma) - exp(epsilon) sf(x)`,
   * where `sf` is the survival function of the standard normal distribution.
   */
  private fun solveDelta(epsilon: Double, sigma: Double): Double {
    val x = sigma * epsilon + 1 / (2 * sigma)
    return (1 - standardNormalDistribution.cumulativeProbability(x - 1 / sigma)) -
      exp(epsilon) * (1 - standardNormalDistribution.cumulativeProbability(x))
  }
}
