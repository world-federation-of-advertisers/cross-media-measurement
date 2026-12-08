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

package org.wfanet.measurement.duchy.mill.trustee

import com.google.api.client.http.HttpHeaders
import com.google.api.client.http.HttpResponseException
import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.BinaryKeysetWriter
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.StreamingAead
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.PredefinedStreamingAeadParameters
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.protobuf.ByteString
import com.google.protobuf.kotlin.toByteString
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.nio.file.Paths
import java.security.GeneralSecurityException
import kotlin.test.assertFailsWith
import org.junit.BeforeClass
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.crypto.tink.ConfidentialSpaceToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.GCloudToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.GCloudWifCredentials
import org.wfanet.measurement.common.crypto.tink.KmsClientFactory
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients.PermanentErrorException
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients.TransientErrorException
import org.wfanet.measurement.internal.duchy.RequisitionDetails.RequisitionProtocol.TrusTee.DataFormat
import org.wfanet.measurement.internal.duchy.RequisitionDetailsKt.RequisitionProtocolKt.trusTee

@RunWith(JUnit4::class)
class TrusTeeRequisitionDecryptorTest {
  private val fakeKmsClient = FakeKmsClient().also { it.setAead(KEK_URI, KEK_AEAD) }
  private var getAeadCalls = 0
  private val kmsClient: KmsClient =
    object : KmsClient by fakeKmsClient {
      override fun getAead(keyUri: String): Aead {
        getAeadCalls++
        return fakeKmsClient.getAead(keyUri)
      }
    }
  private val decryptor =
    TrusTeeRequisitionDecryptor(
      gcloudKmsClientFactory =
        object : KmsClientFactory<GCloudWifCredentials> {
          override fun getKmsClient(config: GCloudWifCredentials): KmsClient = kmsClient
        },
      gcloudToAwsKmsClientFactory =
        object : KmsClientFactory<GCloudToAwsWifCredentials> {
          override fun getKmsClient(config: GCloudToAwsWifCredentials): KmsClient = kmsClient
        },
      confidentialSpaceToAwsKmsClientFactory =
        object : KmsClientFactory<ConfidentialSpaceToAwsWifCredentials> {
          override fun getKmsClient(config: ConfidentialSpaceToAwsWifCredentials): KmsClient =
            kmsClient
        },
      attestationTokenPath = Paths.get("/dev/null"),
    )

  @Test
  fun `readFrequencyVector returns an unencrypted vector as is`() {
    val protocol = trusTee { dataFormat = DataFormat.FREQUENCY_VECTOR }

    val vector = decryptor.readFrequencyVector(protocol, VECTOR.toByteString())

    assertThat(vector).isEqualTo(VECTOR)
  }

  @Test
  fun `readFrequencyVector decrypts an encrypted vector`() {
    val dek = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM_HKDF_4KB"))
    val protocol = trusTee {
      dataFormat = DataFormat.ENCRYPTED_FREQUENCY_VECTOR
      encryptedDekCiphertext = dek.encryptedWith(KEK_AEAD)
      kmsKekUri = KEK_URI
      workloadIdentityProvider = "workloadIdentityProvider"
      impersonatedServiceAccount = "serviceAccount"
    }

    val vector = decryptor.readFrequencyVector(protocol, encrypt(dek, VECTOR))

    assertThat(vector).isEqualTo(VECTOR)
  }

  @Test
  fun `readFrequencyVector throws PermanentErrorException for a vector under another key`() {
    val dek = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM_HKDF_4KB"))
    val otherDek = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM_HKDF_4KB"))
    val protocol = trusTee {
      dataFormat = DataFormat.ENCRYPTED_FREQUENCY_VECTOR
      encryptedDekCiphertext = dek.encryptedWith(KEK_AEAD)
      kmsKekUri = KEK_URI
    }

    assertFailsWith<PermanentErrorException> {
      decryptor.readFrequencyVector(protocol, encrypt(otherDek, VECTOR))
    }
  }

  @Test
  fun `readFrequencyVector throws for an unspecified data format`() {
    val protocol = trusTee { dataFormat = DataFormat.DATA_FORMAT_UNSPECIFIED }

    assertFailsWith<IllegalArgumentException> {
      decryptor.readFrequencyVector(protocol, VECTOR.toByteString())
    }
  }

  @Test
  fun `openFrequencyVector decrypts an encrypted vector across many small reads`() {
    val dek = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM_HKDF_4KB"))
    val ciphertext: ByteString = encrypt(dek, LARGE_VECTOR)

    val source = decryptor.openFrequencyVector(encryptedProtocol(dek)) { ciphertext.newInput() }

    assertThat(source.open().use { readInChunks(it, chunkSize = 7) }).isEqualTo(LARGE_VECTOR)
  }

  @Test
  fun `openFrequencyVector reopens from the first position with the DEK resolved once`() {
    val dek = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM_HKDF_4KB"))
    val ciphertext: ByteString = encrypt(dek, LARGE_VECTOR)
    var opens = 0

    val source =
      decryptor.openFrequencyVector(encryptedProtocol(dek)) {
        opens++
        ciphertext.newInput()
      }
    val firstPrefix = source.open().use { stream -> ByteArray(100).also { stream.read(it) } }
    val second = source.open().use { readInChunks(it, chunkSize = 4096) }

    assertThat(firstPrefix).isEqualTo(LARGE_VECTOR.copyOf(100))
    assertThat(second).isEqualTo(LARGE_VECTOR)
    assertThat(opens).isEqualTo(2)
    assertThat(getAeadCalls).isEqualTo(1)
  }

  @Test
  fun `openFrequencyVector reads an unencrypted vector as is`() {
    val protocol = trusTee { dataFormat = DataFormat.FREQUENCY_VECTOR }

    val source = decryptor.openFrequencyVector(protocol) { LARGE_VECTOR.inputStream() }

    assertThat(source.open().use { readInChunks(it, chunkSize = 7) }).isEqualTo(LARGE_VECTOR)
  }

  @Test
  fun `openFrequencyVector stream throws PermanentErrorException for a vector under another key`() {
    val dek = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM_HKDF_4KB"))
    val otherDek = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM_HKDF_4KB"))
    val ciphertext: ByteString = encrypt(otherDek, LARGE_VECTOR)

    val source = decryptor.openFrequencyVector(encryptedProtocol(dek)) { ciphertext.newInput() }

    assertFailsWith<PermanentErrorException> {
      source.open().use { readInChunks(it, chunkSize = 4096) }
    }
  }

  @Test
  fun `readFrequencyVector reports transient KMS HTTP failures`() {
    val dek = KeysetHandle.generateNew(PredefinedStreamingAeadParameters.AES128_GCM_HKDF_4KB)
    val protocol = encryptedProtocol(dek)
    val ciphertext = encrypt(dek, VECTOR)

    for (statusCode in listOf(429, 500, 502, 503, 504)) {
      failKmsDecryption(statusCode)

      assertFailsWith<TransientErrorException> {
        decryptor.readFrequencyVector(protocol, ciphertext)
      }
    }
  }

  @Test
  fun `readFrequencyVector succeeds on retry after KMS HTTP 503`() {
    val dek = KeysetHandle.generateNew(PredefinedStreamingAeadParameters.AES128_GCM_HKDF_4KB)
    val protocol = encryptedProtocol(dek)
    val ciphertext = encrypt(dek, VECTOR)
    failKmsDecryption(503)

    assertFailsWith<TransientErrorException> { decryptor.readFrequencyVector(protocol, ciphertext) }
    fakeKmsClient.setAead(KEK_URI, KEK_AEAD)

    assertThat(decryptor.readFrequencyVector(protocol, ciphertext)).isEqualTo(VECTOR)
  }

  @Test
  fun `readFrequencyVector reports permanent KMS HTTP failures`() {
    val dek = KeysetHandle.generateNew(PredefinedStreamingAeadParameters.AES128_GCM_HKDF_4KB)
    val protocol = encryptedProtocol(dek)
    val ciphertext = encrypt(dek, VECTOR)

    for (statusCode in listOf(400, 401, 403, 404)) {
      failKmsDecryption(statusCode)

      assertFailsWith<PermanentErrorException> {
        decryptor.readFrequencyVector(protocol, ciphertext)
      }
    }
  }

  private fun failKmsDecryption(statusCode: Int) {
    fakeKmsClient.setAead(
      KEK_URI,
      object : Aead by KEK_AEAD {
        override fun decrypt(ciphertext: ByteArray, associatedData: ByteArray): ByteArray {
          // The GCP KMS AEAD wraps HTTP errors in a GeneralSecurityException.
          throw GeneralSecurityException(
            "decryption failed",
            HttpResponseException.Builder(statusCode, "KMS failure", HttpHeaders()).build(),
          )
        }
      },
    )
  }

  private fun encryptedProtocol(dek: KeysetHandle) = trusTee {
    dataFormat = DataFormat.ENCRYPTED_FREQUENCY_VECTOR
    encryptedDekCiphertext = dek.encryptedWith(KEK_AEAD)
    kmsKekUri = KEK_URI
    workloadIdentityProvider = "workloadIdentityProvider"
    impersonatedServiceAccount = "serviceAccount"
  }

  companion object {
    /** Spans several 4 KB ciphertext segments, with every byte value. */
    private val LARGE_VECTOR = ByteArray(10_000) { it.toByte() }

    /** Reads [input] to its end in reads of at most [chunkSize] bytes. */
    private fun readInChunks(input: InputStream, chunkSize: Int): ByteArray {
      val output = ByteArrayOutputStream()
      val buffer = ByteArray(chunkSize)
      while (true) {
        val read = input.read(buffer, 0, chunkSize)
        if (read < 0) break
        output.write(buffer, 0, read)
      }
      return output.toByteArray()
    }

    private const val KEK_URI = FakeKmsClient.KEY_URI_PREFIX + "kek"
    private val VECTOR = byteArrayOf(0, 1, 2, 127, 200.toByte())

    private lateinit var KEK_AEAD: Aead

    @JvmStatic
    @BeforeClass
    fun initTink() {
      AeadConfig.register()
      StreamingAeadConfig.register()
      val kekHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      KEK_AEAD = kekHandle.getPrimitive(Aead::class.java)
    }

    private fun KeysetHandle.encryptedWith(kekAead: Aead): ByteString {
      val outputStream = ByteArrayOutputStream()
      write(BinaryKeysetWriter.withOutputStream(outputStream), kekAead)
      return outputStream.toByteArray().toByteString()
    }

    private fun encrypt(dek: KeysetHandle, data: ByteArray): ByteString {
      val outputStream = ByteArrayOutputStream()
      val streamingAead = dek.getPrimitive(StreamingAead::class.java)
      streamingAead.newEncryptingStream(outputStream, byteArrayOf()).use { it.write(data) }
      return outputStream.toByteArray().toByteString()
    }
  }
}
