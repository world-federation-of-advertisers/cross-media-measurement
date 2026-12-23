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

package org.wfanet.measurement.duchy.deploy.common.daemon.mill.trustee

import com.google.common.truth.Truth.assertThat
import java.time.Duration
import kotlin.test.assertFailsWith
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.EventTemplates
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.common.ProtoReflection
import org.wfanet.measurement.common.toDuration
import picocli.CommandLine

@RunWith(JUnit4::class)
class TrusTeeV2MillFlagsTest {
  @get:Rule val tempDirectory = TemporaryFolder()

  @Test
  fun `parse defaults the cache VID budget without an event descriptor`() {
    val flags: TrusTeeV2MillFlags = parse()

    assertThat(flags.hashRankOrderCacheMaxVids).isEqualTo(400_000_000L)
    assertThat(flags.eventDescriptor).isNull()
  }

  @Test
  fun `parse reads the cache VID budget and event descriptor`() {
    val flags: TrusTeeV2MillFlags =
      parse(
        "--trus-tee-v2-hash-rank-order-cache-max-vids=3000",
        "--trus-tee-v2-event-descriptor-set=/descriptors.pb",
        "--trus-tee-v2-event-message-type=wfa.Event",
      )

    assertThat(flags.hashRankOrderCacheMaxVids).isEqualTo(3000L)
    val descriptor = checkNotNull(flags.eventDescriptor)
    assertThat(descriptor.descriptorSetFile.path).isEqualTo("/descriptors.pb")
    assertThat(descriptor.eventMessageType).isEqualTo("wfa.Event")
  }

  @Test
  fun `parse throws when half of the event descriptor is set`() {
    assertFailsWith<CommandLine.ParameterException> {
      parse("--trus-tee-v2-event-message-type=wfa.Event")
    }
  }

  @Test
  fun `parse rejects privacy params, which are compiled in`() {
    assertFailsWith<CommandLine.ParameterException> { parse("--trus-tee-v2-min-users=1") }
    assertFailsWith<CommandLine.ParameterException> { parse("--trus-tee-v2-noise-mechanism=NONE") }
  }

  @Test
  fun `loadEventMessageDescriptor reads the event message type with its event annotations`() {
    val flags: TrusTeeV2MillFlags =
      parse(
        "--trus-tee-v2-event-descriptor-set=${writeTestEventDescriptorSet()}",
        "--trus-tee-v2-event-message-type=${TestEvent.getDescriptor().fullName}",
      )

    val descriptor = checkNotNull(flags.eventDescriptor).loadEventMessageDescriptor()

    assertThat(descriptor.fullName).isEqualTo(TestEvent.getDescriptor().fullName)
    assertThat(EventTemplates.getPopulationFieldsByTemplateType(descriptor)).isNotEmpty()
  }

  @Test
  fun `loadEventMessageDescriptor throws when the type is not in the descriptor set`() {
    val flags: TrusTeeV2MillFlags =
      parse(
        "--trus-tee-v2-event-descriptor-set=${writeTestEventDescriptorSet()}",
        "--trus-tee-v2-event-message-type=wfa.NotAnEvent",
      )

    assertFailsWith<IllegalArgumentException> {
      checkNotNull(flags.eventDescriptor).loadEventMessageDescriptor()
    }
  }

  /** Writes the [TestEvent] `FileDescriptorSet` to a temporary file and returns its path. */
  private fun writeTestEventDescriptorSet(): String {
    val file = tempDirectory.newFile("event_descriptor_set.pb")
    file.outputStream().use {
      ProtoReflection.buildFileDescriptorSet(TestEvent.getDescriptor()).writeTo(it)
    }
    return file.path
  }

  /** A command holding only the TrusTEE v2 flags, as [TrusTeeMillFlags] mixes them in. */
  class TestCommand {
    @CommandLine.Mixin lateinit var trusTeeV2: TrusTeeV2MillFlags
  }

  private fun parse(vararg args: String): TrusTeeV2MillFlags {
    val command = TestCommand()
    // Registers the Duration converter that commandLineMain registers for the daemon.
    val commandLine = CommandLine(command)
    commandLine.registerConverter(Duration::class.java) { it.toDuration() }
    commandLine.parseArgs(*args)
    return command.trusTeeV2
  }
}
