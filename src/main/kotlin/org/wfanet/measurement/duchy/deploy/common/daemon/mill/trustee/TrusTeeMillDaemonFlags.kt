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

import com.google.protobuf.DescriptorProtos
import com.google.protobuf.Descriptors
import com.google.protobuf.ExtensionRegistry
import java.io.File
import java.time.Duration
import kotlin.properties.Delegates
import org.wfanet.measurement.api.v2alpha.EventAnnotationsProto
import org.wfanet.measurement.common.ProtoReflection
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

  @set:CommandLine.Option(
    names = ["--trus-tee-v2-enabled"],
    description = ["Whether to also run the TrusTEE multimeasurement (v2) Mill."],
    defaultValue = "false",
  )
  var trusTeeV2Enabled: Boolean by Delegates.notNull()
    private set

  @CommandLine.Mixin
  lateinit var trusTeeV2: TrusTeeV2MillFlags
    private set
}

class TrusTeeV2MillFlags {
  /** The event message type, which `--trus-tee-v2-enabled` requires. */
  @CommandLine.ArgGroup(exclusive = false, multiplicity = "0..1")
  var eventDescriptor: EventDescriptorFlags? = null
    private set

  @set:CommandLine.Option(
    names = ["--trus-tee-v2-hash-rank-order-cache-max-vids"],
    description =
      [
        "Most VIDs, summed over PopulationSpecs, whose hash rank orders are kept between " +
          "computations. Each VID takes 1 byte for up to 256 subpopulations."
      ],
    defaultValue = "400000000",
  )
  var hashRankOrderCacheMaxVids: Long by Delegates.notNull()
    private set

  @CommandLine.Option(
    names = ["--trus-tee-v2-work-lock-duration"],
    description =
      [
        "How long to hold work locks on TrusTEE v2 computations. A computation over 360M VIDs " +
          "takes about 16 minutes, so the default leaves headroom above that."
      ],
    defaultValue = "30m",
  )
  lateinit var workLockDuration: Duration
    private set

  class EventDescriptorFlags {
    @CommandLine.Option(
      names = ["--trus-tee-v2-event-descriptor-set"],
      description =
        [
          "Serialized FileDescriptorSet of the event message type that PopulationSpec " +
            "subpopulation attributes are written against."
        ],
      required = true,
    )
    lateinit var descriptorSetFile: File
      private set

    @CommandLine.Option(
      names = ["--trus-tee-v2-event-message-type"],
      description = ["Full name of the event message type within the descriptor set."],
      required = true,
    )
    lateinit var eventMessageType: String
      private set

    /**
     * Returns the descriptor of [eventMessageType] read from [descriptorSetFile].
     *
     * @throws IllegalArgumentException if [eventMessageType] is not in [descriptorSetFile]
     */
    fun loadEventMessageDescriptor(): Descriptors.Descriptor {
      // The event annotations on the descriptors' options are read as extensions rather than
      // unknown fields.
      val descriptorSet: DescriptorProtos.FileDescriptorSet =
        descriptorSetFile.inputStream().use {
          DescriptorProtos.FileDescriptorSet.parseFrom(it, EXTENSION_REGISTRY)
        }
      return requireNotNull(
        ProtoReflection.buildDescriptors(listOf(descriptorSet)).find {
          it.fullName == eventMessageType
        }
      ) {
        "--trus-tee-v2-event-message-type $eventMessageType is not in " +
          "--trus-tee-v2-event-descriptor-set"
      }
    }

    companion object {
      private val EXTENSION_REGISTRY: ExtensionRegistry =
        ExtensionRegistry.newInstance()
          .also { EventAnnotationsProto.registerAllExtensions(it) }
          .unmodifiable
    }
  }
}
