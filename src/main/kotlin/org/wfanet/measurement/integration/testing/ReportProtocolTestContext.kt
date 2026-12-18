/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.integration.testing

import io.grpc.Status
import java.util.logging.Logger
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.wfanet.measurement.api.v2alpha.DataProvider
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineStub
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.Protocol.ProtocolCase
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.getDataProviderRequest
import org.wfanet.measurement.api.v2alpha.replaceDataProviderCapabilitiesRequest

/** Protocol setup for an isolated cloud-report run on synthetic DataProviders. */
class ReportProtocolTestContext(private val clients: Map<String, DataProvidersCoroutineStub>) {
  /**
   * Runs [test] with the requested cross-publisher protocol capabilities.
   *
   * HMSS temporarily disables TrusTEE, which Kingdom otherwise prefers. Run it without concurrent
   * report creation on these DataProviders. The reporting workflow holds an environment-wide lock;
   * direct Bazel runs must also reserve the environment. Existing Measurements keep their protocol.
   * Operators must not update these synthetic participants' capabilities during the reserved run:
   * the capabilities RPC has no conditional-write field, so its read/restore pair is not atomic.
   *
   * A forcibly terminated JVM cannot run cleanup. Before running the default suites after such a
   * termination, manually restore each participant using the original capabilities in the test log.
   * A later HMSS run does not recover an abandoned override or establish the original settings.
   */
  suspend fun <T> run(protocol: ProtocolCase, test: suspend () -> T): T {
    require(
      protocol == ProtocolCase.TRUS_TEE ||
        protocol == ProtocolCase.TRUS_TEE_V2 ||
        protocol == ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE
    )
    val originals =
      clients.mapValues { (name, client) ->
        client.getDataProvider(getDataProviderRequest { this.name = name }).capabilities
      }
    for ((name, capabilities) in originals) {
      check(
        when (protocol) {
          ProtocolCase.TRUS_TEE -> capabilities.trusTeeSupported
          ProtocolCase.TRUS_TEE_V2 -> capabilities.trusTeeV2Supported
          else -> capabilities.honestMajorityShareShuffleSupported
        }
      ) {
        "$name does not support $protocol"
      }
    }
    if (protocol != ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) return test()

    val requested =
      originals.mapValues { (_, capabilities) ->
        capabilities.copy {
          trusTeeSupported = false
          trusTeeV2Supported = false
        }
      }
    // Keep a recovery snapshot in the uploaded test log even if the process is forcibly stopped.
    for ((name, capabilities) in originals) logger.info(
      "Original capabilities for $name: $capabilities"
    )
    // TODO(world-federation-of-advertisers/cross-media-measurement#5205):
    // Recover abandoned HMSS overrides after a forcibly terminated runner.
    val attempted = mutableListOf<String>()
    var failure: Throwable? = null
    try {
      for ((name, capabilities) in requested) {
        if (capabilities == originals.getValue(name)) continue
        // Record before the RPC: a lost acknowledgement can still leave a committed update.
        attempted += name
        val updated =
          clients
            .getValue(name)
            .replaceDataProviderCapabilities(
              replaceDataProviderCapabilitiesRequest {
                this.name = name
                this.capabilities = capabilities
              }
            )
        check(updated.capabilities == capabilities) {
          "$name did not accept the requested capabilities"
        }
      }
      return test()
    } catch (e: Throwable) {
      failure = e
      throw e
    } finally {
      val cleanupFailures = mutableListOf<Throwable>()
      try {
        withContext(NonCancellable) {
          withTimeout(RESTORE_BUDGET) {
            for (name in attempted.asReversed()) {
              try {
                // Reserve a share for every attempted participant so repeated failures restoring
                // the first cannot consume the whole cleanup budget and strand the others.
                withTimeout(RESTORE_BUDGET / attempted.size) {
                  restore(name, originals.getValue(name), requested.getValue(name))
                }
              } catch (e: Exception) {
                cleanupFailures += e
              }
            }
          }
        }
      } catch (e: Exception) {
        cleanupFailures += e
      }
      if (cleanupFailures.isNotEmpty()) {
        val cleanupFailure = IllegalStateException("Unable to restore cloud-test capabilities")
        cleanupFailures.forEach(cleanupFailure::addSuppressed)
        if (failure == null) throw cleanupFailure else failure.addSuppressed(cleanupFailure)
      }
    }
  }

  private suspend fun restore(
    name: String,
    original: DataProvider.Capabilities,
    requested: DataProvider.Capabilities,
  ) {
    val client = clients.getValue(name)
    for (attempt in 1..MAX_RESTORE_ATTEMPTS) {
      try {
        // Re-read on every attempt: an ambiguous write may already have restored the original.
        val current =
          client.getDataProvider(getDataProviderRequest { this.name = name }).capabilities
        if (current == original) return
        // The RPC has no etag. Preserve the exclusive-use requirement and visible-change guard.
        // TODO(world-federation-of-advertisers/cross-media-measurement#5206):
        // Protect the read/restore pair against concurrent capability updates.
        check(current == requested) {
          "$name capabilities changed concurrently; cannot restore the test snapshot"
        }
        val restored =
          client.replaceDataProviderCapabilities(
            replaceDataProviderCapabilitiesRequest {
              this.name = name
              capabilities = original
            }
          )
        check(restored.capabilities == original) {
          "$name did not restore its original capabilities"
        }
        return
      } catch (error: Exception) {
        if (
          Status.fromThrowable(error).code !in TRANSIENT_RESTORE_CODES ||
            attempt == MAX_RESTORE_ATTEMPTS
        ) {
          throw error
        }
        delay(attempt.seconds)
      }
    }
  }

  companion object {
    private val RESTORE_BUDGET = 3.minutes
    private const val MAX_RESTORE_ATTEMPTS = 3
    private val TRANSIENT_RESTORE_CODES =
      setOf(Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED, Status.Code.RESOURCE_EXHAUSTED)
    private val logger = Logger.getLogger(ReportProtocolTestContext::class.java.simpleName)
  }
}
