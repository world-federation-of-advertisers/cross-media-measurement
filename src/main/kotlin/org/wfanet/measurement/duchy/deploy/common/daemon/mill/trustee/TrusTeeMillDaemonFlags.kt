// Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.duchy.deploy.common.daemon.mill.trustee

import java.io.File
import java.time.Duration
import org.wfanet.measurement.duchy.deploy.common.CommonDuchyFlags
import org.wfanet.measurement.duchy.deploy.common.ComputationsServiceFlags
import org.wfanet.measurement.duchy.deploy.common.SystemApiFlags
import org.wfanet.measurement.duchy.mill.MillFlags
import picocli.CommandLine

class TrusTeeMillFlags : MillFlags() {
  @CommandLine.Mixin
  lateinit var duchy: CommonDuchyFlags
    private set

  @CommandLine.Mixin
  lateinit var systemApiFlags: SystemApiFlags
    private set

  @CommandLine.Mixin
  lateinit var computationsServiceFlags: ComputationsServiceFlags
    private set

  @CommandLine.Option(
    names = ["--attestation-token-file"],
    description = ["The file of attestation token for KMS credential."],
    required = true,
  )
  lateinit var attestationTokenFile: File
    private set

  @CommandLine.Option(
    names = ["--polling-interval"],
    defaultValue = "2s",
    description =
      ["How long to wait after an empty claim or an exception escaping work processing."],
  )
  lateinit var pollingInterval: Duration
    private set

  @CommandLine.ArgGroup(exclusive = false, multiplicity = "0..1")
  var workItems: WorkItemFlags? = null
    private set

  class WorkItemFlags {
    @CommandLine.Option(names = ["--trustee-work-item-subscription"], required = true)
    lateinit var subscription: String
      private set

    @CommandLine.Option(names = ["--trustee-work-item-api-target"], required = true)
    lateinit var target: String
      private set

    @CommandLine.Option(names = ["--trustee-work-item-api-cert-host"])
    var certHost: String? = null
      private set

    @CommandLine.Option(names = ["--trustee-work-item-tls-cert-file"], required = true)
    lateinit var certFile: File
      private set

    @CommandLine.Option(names = ["--trustee-work-item-tls-key-file"], required = true)
    lateinit var keyFile: File
      private set

    @CommandLine.Option(names = ["--trustee-work-item-cert-collection-file"], required = true)
    lateinit var certCollectionFile: File
      private set

    @CommandLine.Option(names = ["--trustee-work-item-max-runtime"], defaultValue = "3m")
    lateinit var maxRuntime: Duration
      private set

    @CommandLine.Option(names = ["--trustee-work-item-stop-grace"], defaultValue = "15s")
    lateinit var stopGrace: Duration
      private set

    /** Rejects incomplete or unsafe queue configuration before loading remote credentials. */
    fun validate(lockDuration: Duration) {
      require(
        SUBSCRIPTION_ID.matches(subscription) &&
          !subscription.startsWith("goog") &&
          target.isNotBlank()
      ) {
        "A valid Pub/Sub subscription ID and WorkItem API target are required"
      }
      require(listOf(certFile, keyFile, certCollectionFile).all { it.path.isNotBlank() }) {
        "WorkItem TLS file paths must not be blank"
      }
      require(
        maxRuntime in Duration.ofMillis(1)..Duration.ofHours(1) &&
          stopGrace in Duration.ofMillis(1)..Duration.ofHours(1) &&
          lockDuration <= Duration.ofHours(1) &&
          lockDuration > maxRuntime.plus(stopGrace).plusSeconds(10)
      ) {
        "TrusTEE's work lock must cover the WorkItem runtime, stop grace, and a ten-second margin"
      }
    }

    private companion object {
      val SUBSCRIPTION_ID = Regex("[A-Za-z][A-Za-z0-9._~+%\\-]{2,254}")
    }
  }
}
