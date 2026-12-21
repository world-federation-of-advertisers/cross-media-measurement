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

package org.wfanet.measurement.duchy.utils

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.ByteString
import com.google.protobuf.InvalidProtocolBufferException
import com.google.protobuf.kotlin.toByteStringUtf8
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.EncryptionPublicKey
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.multiMeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.reach
import org.wfanet.measurement.api.v2alpha.encryptionPublicKey
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.system.v1alpha.Computation
import org.wfanet.measurement.system.v1alpha.computation

@RunWith(JUnit4::class)
class ComputationConversionsTest {
  @Test
  fun `toKingdomComputationDetails copies measurement public key`() {
    val computation =
      buildComputation(
        measurementSpec {
            measurementPublicKey = MEASUREMENT_PUBLIC_KEY.pack()
            reach = reach {}
          }
          .toByteString()
      )

    val details = computation.toKingdomComputationDetails()

    assertThat(details.measurementPublicKey)
      .isEqualTo(MEASUREMENT_PUBLIC_KEY.toDuchyEncryptionPublicKey())
  }

  @Test
  fun `toKingdomComputationDetails throws when reach measurement has no public key`() {
    val computation = buildComputation(measurementSpec { reach = reach {} }.toByteString())

    assertFailsWith<InvalidProtocolBufferException> { computation.toKingdomComputationDetails() }
  }

  @Test
  fun `toKingdomComputationDetails leaves public key unset for multi-measurement`() {
    val computation =
      buildComputation(measurementSpec { multi = multiMeasurementSpec {} }.toByteString())

    val details = computation.toKingdomComputationDetails()

    assertThat(details.hasMeasurementPublicKey()).isFalse()
    assertThat(details.measurementSpec).isEqualTo(computation.measurementSpec)
  }

  companion object {
    private val MEASUREMENT_PUBLIC_KEY: EncryptionPublicKey = encryptionPublicKey {
      format = EncryptionPublicKey.Format.TINK_KEYSET
      data = "measurement-public-key".toByteStringUtf8()
    }

    private fun buildComputation(serializedMeasurementSpec: ByteString): Computation = computation {
      name = "computations/1"
      publicApiVersion = "v2alpha"
      measurementSpec = serializedMeasurementSpec
    }
  }
}
