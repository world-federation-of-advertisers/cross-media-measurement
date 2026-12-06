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

import java.util.logging.Logger
import kotlin.time.Duration.Companion.minutes
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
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
      protocol == ProtocolCase.TRUS_TEE || protocol == ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE
    )
    val originals =
      clients.mapValues { (name, client) ->
        client.getDataProvider(getDataProviderRequest { this.name = name }).capabilities
      }
    for ((name, capabilities) in originals) {
      check(
        if (protocol == ProtocolCase.TRUS_TEE) capabilities.trusTeeSupported
        else capabilities.honestMajorityShareShuffleSupported
      ) {
        "$name does not support $protocol"
      }
    }
    if (protocol == ProtocolCase.TRUS_TEE) return test()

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
          // Each of three participants needs a read and replace with 20-second RPC deadlines.
          // Leave room for all six calls so a slow first participant cannot strand the others.
          withTimeout(3.minutes) {
            for (name in attempted.asReversed()) {
              try {
                val client = clients.getValue(name)
                val current =
                  client.getDataProvider(getDataProviderRequest { this.name = name }).capabilities
                val original = originals.getValue(name)
                if (current == original) continue
                // This RPC has no etag. Refuse to overwrite an unexpected concurrent owner update.
                check(current == requested.getValue(name)) {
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

  companion object {
    private val logger = Logger.getLogger(ReportProtocolTestContext::class.java.simpleName)
  }
}
