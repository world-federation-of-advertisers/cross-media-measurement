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

import com.google.privacy.differentialprivacy.GaussianNoise
import java.nio.ByteBuffer
import java.security.MessageDigest
import kotlin.math.min

/**
 * Applies noise to the quantities a reach/frequency computation releases.
 *
 * [ReachAndFrequencyComputations] owns the scaling, capping and thresholding; the mechanism owns
 * the draws. Each released quantity has its own method so a mechanism can calibrate it to that
 * quantity's sensitivity.
 */
interface ResultNoiser {
  /** Returns the in-sample reach with noise applied. Callers clamp and scale the result. */
  fun noiseReach(reachInSample: Long): Long

  /**
   * Returns the noised impression count that gates `min_impressions`. The mechanism derives the
   * count itself, since the per-user cap it applies sets the sensitivity it noises against.
   */
  fun noiseImpressionsFromFrequencyHistogram(frequencyHistogram: LongArray): Long

  /**
   * Returns [impressions] with the noise of the impression count applied.
   *
   * The draw is the one [noiseImpressionsFromFrequencyHistogram] adds, calibrated to the same
   * per-user cap, for a caller that holds the impression total itself rather than a histogram.
   */
  fun noiseImpressions(impressions: Long): Long

  /**
   * Returns the count for the frequency bucket at [index] with noise.
   *
   * @param openEnded whether the bucket counts frequency `index + 1` or more rather than exactly
   *   `index + 1`
   */
  fun noiseFrequencyBucket(index: Int, count: Long, openEnded: Boolean): Long
}

/** A [ResultNoiser] that releases the raw values. */
object NoNoise : ResultNoiser {
  override fun noiseReach(reachInSample: Long): Long = reachInSample

  override fun noiseImpressionsFromFrequencyHistogram(frequencyHistogram: LongArray): Long =
    frequencyHistogram.weightedSum(cap = null)

  override fun noiseImpressions(impressions: Long): Long = impressions

  override fun noiseFrequencyBucket(index: Int, count: Long, openEnded: Boolean): Long = count
}

/**
 * A [ResultNoiser] drawing continuous Gaussian noise.
 *
 * Reach and the impression threshold draw from [reachDpParams]; frequency buckets draw from
 * [frequencyDpParams]. A reach-only measurement has a single set of params and never draws a
 * bucket, so it may pass the same value for both.
 */
class GaussianResultNoiser(
  private val reachDpParams: DifferentialPrivacyParams,
  private val frequencyDpParams: DifferentialPrivacyParams,
  private val maxFrequencyPerUser: Int = 1,
) : ResultNoiser {
  private val noise = GaussianNoise()

  override fun noiseReach(reachInSample: Long): Long =
    noise.addNoise(
      reachInSample,
      L0_SENSITIVITY,
      L_INFINITE_SENSITIVITY,
      reachDpParams.epsilon,
      reachDpParams.delta,
    )

  override fun noiseImpressionsFromFrequencyHistogram(frequencyHistogram: LongArray): Long =
    noiseImpressions(frequencyHistogram.weightedSum(cap = maxFrequencyPerUser))

  override fun noiseImpressions(impressions: Long): Long =
    noise.addNoise(
      impressions,
      L0_SENSITIVITY,
      maxFrequencyPerUser.toLong(),
      reachDpParams.epsilon,
      reachDpParams.delta,
    )

  override fun noiseFrequencyBucket(index: Int, count: Long, openEnded: Boolean): Long =
    noise
      .addNoise(
        count,
        L0_SENSITIVITY,
        L_INFINITE_SENSITIVITY,
        frequencyDpParams.epsilon,
        frequencyDpParams.delta,
      )
      .coerceAtLeast(0L)
}

/**
 * A [ResultNoiser] drawing deterministic truncated-Laplace noise.
 *
 * Each draw is a pure function of the seed and an output label. Reach uses [REACH_LABEL], the
 * impression threshold uses [IMPRESSION_LABEL], the bucket of exactly frequency `f` uses `f`, and
 * the bucket of frequency `f` or more uses `-f`, except that frequency 1 or more is reach and uses
 * [REACH_LABEL]. A count therefore draws the same noise whichever `max_frequency` it is released
 * under, and no two different counts share a draw.
 */
class DeterministicTruncatedLaplaceResultNoiser
private constructor(private val fingerprint: ByteArray, private val maxFrequencyPerUser: Int) :
  ResultNoiser {
  constructor(
    combinedFrequencyVector: IntArray,
    contributionCount: Int,
    maxFrequencyPerUser: Int = 1,
  ) : this(fingerprint(combinedFrequencyVector, contributionCount), maxFrequencyPerUser)

  /** Seeds deterministic noise from per-VID frequencies encoded as unsigned bytes. */
  constructor(
    combinedFrequencyVector: ByteArray,
    contributionCount: Int,
    maxFrequencyPerUser: Int = 1,
  ) : this(fingerprint(combinedFrequencyVector, contributionCount), maxFrequencyPerUser)

  // One sampler per released quantity, each calibrated to that quantity's L1 sensitivity: reach and
  // each frequency bucket move by 1 per VID, the capped impression count by maxFrequencyPerUser.
  private val reachSampler by lazy { sampler(UNIT_SENSITIVITY) }
  private val frequencySampler by lazy { sampler(UNIT_SENSITIVITY) }
  private val impressionSampler by lazy { sampler(maxFrequencyPerUser.toDouble()) }

  private fun sampler(sensitivity: Double) =
    DeterministicTruncatedLaplaceNoiseSampler.forDifferentialPrivacy(
      DeterministicTruncatedLaplaceParams.EPSILON,
      DeterministicTruncatedLaplaceParams.DELTA,
      sensitivity,
    )

  override fun noiseReach(reachInSample: Long): Long =
    reachInSample + reachSampler.sampleRounded(fingerprint, label(REACH_LABEL))

  override fun noiseImpressionsFromFrequencyHistogram(frequencyHistogram: LongArray): Long =
    // One draw calibrated to the capped count's sensitivity, mirroring the Gaussian mechanism.
    // Deriving this from the bucket draws instead would weight each by its frequency, giving the
    // threshold a noise magnitude that is not calibrated to any sensitivity.
    noiseImpressions(frequencyHistogram.weightedSum(cap = maxFrequencyPerUser))

  override fun noiseImpressions(impressions: Long): Long =
    impressions + impressionSampler.sampleRounded(fingerprint, label(IMPRESSION_LABEL))

  override fun noiseFrequencyBucket(index: Int, count: Long, openEnded: Boolean): Long {
    val frequency: Int = index + 1
    val bucketLabel: Int =
      when {
        !openEnded -> frequency
        frequency == 1 -> REACH_LABEL
        else -> -frequency
      }
    return (count + frequencySampler.sampleRounded(fingerprint, label(bucketLabel))).coerceAtLeast(
      0L
    )
  }

  private fun label(value: Int): ByteArray =
    ByteBuffer.allocate(Int.SIZE_BYTES).putInt(value).array()

  companion object {
    private const val REACH_LABEL = 0
    private const val IMPRESSION_LABEL = -1
    private const val UNIT_SENSITIVITY = 1.0
    private const val FINGERPRINT_BUFFER_SIZE_BYTES = 64 * 1024

    /**
     * Returns a noiser whose draws are seeded directly by [seed], for a caller that derives its own
     * seed rather than fingerprinting a combined frequency vector.
     *
     * @param seed the noise seed, e.g. a SHA-256 digest of the inputs the noise must depend on
     */
    fun fromSeed(
      seed: ByteArray,
      maxFrequencyPerUser: Int,
    ): DeterministicTruncatedLaplaceResultNoiser {
      require(seed.isNotEmpty()) { "seed must not be empty" }
      return DeterministicTruncatedLaplaceResultNoiser(
        fingerprint = seed.copyOf(),
        maxFrequencyPerUser = maxFrequencyPerUser,
      )
    }

    /**
     * The noise seed: SHA-256 over the combined frequency vector and [contributionCount], which is
     * the count after input suppression.
     */
    fun fingerprint(combinedFrequencyVector: IntArray, contributionCount: Int): ByteArray =
      fingerprint(combinedFrequencyVector.size, contributionCount) { combinedFrequencyVector[it] }

    /** Hashes unsigned byte frequencies using the same four-byte integer encoding. */
    fun fingerprint(combinedFrequencyVector: ByteArray, contributionCount: Int): ByteArray =
      fingerprint(combinedFrequencyVector.size, contributionCount) {
        combinedFrequencyVector[it].toInt() and 0xFF
      }

    private inline fun fingerprint(
      size: Int,
      contributionCount: Int,
      frequencyAt: (Int) -> Int,
    ): ByteArray {
      val fingerprinter = Fingerprinter(size, contributionCount)
      for (position in 0 until size) {
        fingerprinter.add(position, frequencyAt(position))
      }
      return fingerprinter.finish()
    }
  }

  /**
   * Computes [fingerprint] over a combined frequency vector of [size] positions that is given one
   * nonzero position at a time, in increasing position order. Positions not added have frequency
   * zero.
   *
   * @param contributionCount the number of frequency vectors combined, after input suppression
   */
  class Fingerprinter(private val size: Int, contributionCount: Int) {
    private val digest: MessageDigest = MessageDigest.getInstance("SHA-256")
    private val buffer: ByteBuffer = ByteBuffer.allocate(FINGERPRINT_BUFFER_SIZE_BYTES)
    /** The position the next frequency is written at. */
    private var nextPosition = 0
    private var finished = false

    init {
      require(size >= 0) { "size must not be negative, got $size" }
      buffer.putInt(contributionCount)
    }

    /**
     * Adds [frequency] at [position].
     *
     * @throws IllegalArgumentException if [position] is not after the last position added or is not
     *   in `0 until size`
     * @throws IllegalStateException if [finish] has been called
     */
    fun add(position: Int, frequency: Int) {
      check(!finished) { "The fingerprint has already been finished" }
      require(position in nextPosition until size) {
        "Position $position is not in $nextPosition until $size"
      }
      writeZerosUntil(position)
      write(frequency)
    }

    /**
     * Returns the fingerprint, with every position not added as zero.
     *
     * @throws IllegalStateException if [finish] has already been called
     */
    fun finish(): ByteArray {
      check(!finished) { "The fingerprint has already been finished" }
      finished = true
      writeZerosUntil(size)
      digest.update(buffer.array(), 0, buffer.position())
      return digest.digest()
    }

    private fun writeZerosUntil(position: Int) {
      while (nextPosition < position) {
        if (buffer.remaining() < Int.SIZE_BYTES) {
          flush()
        }
        val count: Int = minOf(position - nextPosition, buffer.remaining() / Int.SIZE_BYTES)
        val end: Int = buffer.position() + count * Int.SIZE_BYTES
        buffer.array().fill(0, buffer.position(), end)
        buffer.position(end)
        nextPosition += count
      }
    }

    private fun write(frequency: Int) {
      if (buffer.remaining() < Int.SIZE_BYTES) {
        flush()
      }
      buffer.putInt(frequency)
      nextPosition++
    }

    private fun flush() {
      digest.update(buffer.array(), 0, buffer.position())
      buffer.clear()
    }
  }
}

private const val L0_SENSITIVITY = 1
private const val L_INFINITE_SENSITIVITY = 1L

/**
 * Returns `sum(frequency * count)` over the histogram, with each contribution capped at [cap] when
 * it is non-null.
 */
private fun LongArray.weightedSum(cap: Int?): Long =
  withIndex().sumOf { (index, count) ->
    val frequency = if (cap == null) index + 1L else min(cap, index + 1).toLong()
    frequency * count
  }
