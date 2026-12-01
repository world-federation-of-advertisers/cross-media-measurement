// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.deploy.common.server

import com.google.common.truth.Truth.assertThat
import io.grpc.ServerInterceptors
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.grpc.netty.NettyServerBuilder
import io.netty.handler.ssl.ClientAuth
import java.io.File
import java.math.BigInteger
import java.security.KeyPairGenerator
import java.security.MessageDigest
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Date
import java.util.HexFormat
import java.util.concurrent.TimeUnit
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.bouncycastle.asn1.x500.X500Name
import org.bouncycastle.asn1.x509.BasicConstraints
import org.bouncycastle.asn1.x509.ExtendedKeyUsage
import org.bouncycastle.asn1.x509.Extension
import org.bouncycastle.asn1.x509.KeyPurposeId
import org.bouncycastle.asn1.x509.KeyUsage
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter
import org.bouncycastle.cert.jcajce.JcaX509ExtensionUtils
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.crypto.readCertificate
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.grpc.toServerTlsContext
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequest as PublicListRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsResponse as PublicListResponse
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt as PublicUploads
import org.wfanet.measurement.internal.edpaggregator.CreateRawImpressionUploadRequest
import org.wfanet.measurement.internal.edpaggregator.ListRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.ListRankIndexBlobsResponse
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsRequest
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsResponse
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub

class ImpressionScrubMetadataRelayTest {
  @get:Rule val temp = TemporaryFolder()

  @Test
  fun authenticatedRelayOnlyForwardsAllowedMethodsForAllowedProvider() =
    runBlocking<Unit> {
      val workerCert = clientCertificate("scrub-worker", 1)
      val otherCert = clientCertificate("other-client", 2)
      val workerDigest =
        HexFormat.of()
          .formatHex(MessageDigest.getInstance("SHA-256").digest(workerCert.certificate.encoded))
      val allowlist = temp.newFile().apply { writeText("$workerDigest fixture-provider\n") }
      val peer = ScrubPublicationPeerInterceptor.fromFile(allowlist)
      val edpaRoot = readCertificate(certificateFile("edp_aggregator_root.pem"))
      val serverKey =
        SigningCerts.fromPemFiles(
            certificateFile("edp_aggregator_tls.pem"),
            certificateFile("edp_aggregator_tls.key"),
          )
          .privateKeyHandle
      val serverCerts =
        SigningCerts(serverKey, listOf(edpaRoot, workerCert.certificate, otherCert.certificate))
      val backendName = InProcessServerBuilder.generateName()
      val calls = mutableListOf<String>()
      val backend =
        InProcessServerBuilder.forName(backendName)
          .directExecutor()
          .addService(
            object : RawImpressionUploadServiceCoroutineImplBase() {
              override suspend fun listRawImpressionUploads(
                request: ListRawImpressionUploadsRequest
              ): ListRawImpressionUploadsResponse {
                calls.add(request.dataProviderResourceId)
                return ListRawImpressionUploadsResponse.getDefaultInstance()
              }
            }
          )
          .addService(
            object : RankIndexBlobServiceCoroutineImplBase() {
              override suspend fun listRankIndexBlobs(
                request: ListRankIndexBlobsRequest
              ): ListRankIndexBlobsResponse {
                calls.add("rank:" + request.dataProviderResourceId)
                return ListRankIndexBlobsResponse.getDefaultInstance()
              }
            }
          )
          .build()
          .start()
      val backendChannel = InProcessChannelBuilder.forName(backendName).directExecutor().build()
      val publicUploads =
        object : PublicUploads.RawImpressionUploadServiceCoroutineImplBase() {
          override suspend fun listRawImpressionUploads(
            request: PublicListRequest
          ): PublicListResponse = PublicListResponse.getDefaultInstance()
        }
      val relay = ImpressionScrubMetadataRelay(backendChannel, EmptyCoroutineContext, peer)
      val server =
        NettyServerBuilder.forPort(0)
          .sslContext(serverCerts.toServerTlsContext(ClientAuth.REQUIRE))
          .apply { relay.services().forEach { addService(it) } }
          .addService(ServerInterceptors.intercept(publicUploads, peer.denyWorkerPeers()))
          .build()
          .start()
      val address = "localhost:" + server.port
      val workerChannel = buildMutualTlsChannel(address, SigningCerts(workerCert, listOf(edpaRoot)))
      val otherChannel = buildMutualTlsChannel(address, SigningCerts(otherCert, listOf(edpaRoot)))
      try {
        val worker =
          RawImpressionUploadServiceCoroutineStub(workerChannel)
            .withDeadlineAfter(10, TimeUnit.SECONDS)
        val other =
          RawImpressionUploadServiceCoroutineStub(otherChannel)
            .withDeadlineAfter(10, TimeUnit.SECONDS)
        val allowed =
          ListRawImpressionUploadsRequest.newBuilder()
            .setDataProviderResourceId("fixture-provider")
            .build()
        assertThat(worker.listRawImpressionUploads(allowed))
          .isEqualTo(ListRawImpressionUploadsResponse.getDefaultInstance())
        assertDenied {
          worker.listRawImpressionUploads(
            allowed.toBuilder().setDataProviderResourceId("other-provider").build()
          )
        }
        assertDenied { other.listRawImpressionUploads(allowed) }
        val unregistered =
          assertFailsWith<StatusException> {
            worker.createRawImpressionUpload(CreateRawImpressionUploadRequest.getDefaultInstance())
          }
        assertThat(unregistered.status.code).isEqualTo(Status.Code.UNIMPLEMENTED)
        assertDenied {
          PublicUploads.RawImpressionUploadServiceCoroutineStub(workerChannel)
            .withDeadlineAfter(10, TimeUnit.SECONDS)
            .listRawImpressionUploads(PublicListRequest.getDefaultInstance())
        }
        assertThat(
            PublicUploads.RawImpressionUploadServiceCoroutineStub(otherChannel)
              .withDeadlineAfter(10, TimeUnit.SECONDS)
              .listRawImpressionUploads(PublicListRequest.getDefaultInstance())
          )
          .isEqualTo(PublicListResponse.getDefaultInstance())
        val workerRanks =
          RankIndexBlobServiceCoroutineStub(workerChannel).withDeadlineAfter(10, TimeUnit.SECONDS)
        val otherRanks =
          RankIndexBlobServiceCoroutineStub(otherChannel).withDeadlineAfter(10, TimeUnit.SECONDS)
        val allowedRanks =
          ListRankIndexBlobsRequest.newBuilder()
            .setDataProviderResourceId("fixture-provider")
            .build()
        assertThat(workerRanks.listRankIndexBlobs(allowedRanks))
          .isEqualTo(ListRankIndexBlobsResponse.getDefaultInstance())
        assertDenied {
          workerRanks.listRankIndexBlobs(
            allowedRanks.toBuilder().setDataProviderResourceId("other-provider").build()
          )
        }
        assertDenied { otherRanks.listRankIndexBlobs(allowedRanks) }
        assertThat(calls).containsExactly("fixture-provider", "rank:fixture-provider")
      } finally {
        workerChannel.shutdownNow()
        otherChannel.shutdownNow()
        server.shutdownNow()
        backendChannel.shutdownNow()
        backend.shutdownNow()
      }
    }

  private suspend fun assertDenied(call: suspend () -> Unit) {
    assertThat(assertFailsWith<StatusException> { call() }.status.code)
      .isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  // Match the dedicated, self-signed TLS leaves used by the dev worker.
  private fun clientCertificate(name: String, serial: Long): SigningKeyHandle {
    val subject = X500Name("CN=$name")
    val keyPair = KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair()
    val now = Instant.now()
    val cert =
      JcaX509v3CertificateBuilder(
          subject,
          BigInteger.valueOf(serial),
          Date.from(now.minus(1, ChronoUnit.DAYS)),
          Date.from(now.plus(1, ChronoUnit.DAYS)),
          subject,
          keyPair.public,
        )
        .addExtension(
          Extension.subjectKeyIdentifier,
          false,
          JcaX509ExtensionUtils().createSubjectKeyIdentifier(keyPair.public),
        )
        .addExtension(Extension.basicConstraints, true, BasicConstraints(false))
        .addExtension(Extension.keyUsage, true, KeyUsage(KeyUsage.digitalSignature))
        .addExtension(
          Extension.extendedKeyUsage,
          false,
          ExtendedKeyUsage(KeyPurposeId.id_kp_clientAuth),
        )
        .build(JcaContentSignerBuilder("SHA256withRSA").build(keyPair.private))
    return SigningKeyHandle(JcaX509CertificateConverter().getCertificate(cert), keyPair.private)
  }

  private fun certificateFile(name: String) = File("src/main/k8s/testing/secretfiles", name)
}
