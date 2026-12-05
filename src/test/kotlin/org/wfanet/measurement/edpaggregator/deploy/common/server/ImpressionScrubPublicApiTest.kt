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
import com.google.protobuf.ByteString
import com.google.protobuf.Empty
import com.google.rpc.ErrorInfo
import io.grpc.ServerInterceptors
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.grpc.netty.NettyServerBuilder
import io.netty.handler.ssl.ClientAuth
import java.io.File
import java.math.BigInteger
import java.security.KeyPair
import java.security.KeyPairGenerator
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Date
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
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
import org.junit.Test
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.crypto.readCertificate
import org.wfanet.measurement.common.grpc.asRuntimeException
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.common.grpc.toServerTlsContext
import org.wfanet.measurement.edpaggregator.service.v1alpha.ImpressionDeletionService
import org.wfanet.measurement.edpaggregator.service.v1alpha.ImpressionScrubPublicationService
import org.wfanet.measurement.edpaggregator.service.v1alpha.Services
import org.wfanet.measurement.edpaggregator.v1alpha.AdvanceImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.CreateImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.GetImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublication
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.PreparedImpressionScrubPublication.Target
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.finalizeImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.lookupPendingImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.prepareImpressionScrubPublicationRequest
import org.wfanet.measurement.internal.edpaggregator.CommitImpressionScrubPublicationRequest as InternalCommitRequest
import org.wfanet.measurement.internal.edpaggregator.CreateImpressionDeletionRequest as InternalCreateDeletionRequest
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineImplBase as InternalDeletionService
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub as InternalDeletionStub
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineImplBase as InternalPublicationService
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub as InternalPublicationStub
import org.wfanet.measurement.internal.edpaggregator.ListRankIndexBlobsRequest as InternalListRanksRequest
import org.wfanet.measurement.internal.edpaggregator.ListRankIndexBlobsResponse as InternalListRanksResponse
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsRequest as InternalListRequest
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsResponse as InternalListResponse
import org.wfanet.measurement.internal.edpaggregator.LookupPendingImpressionScrubPublicationRequest as InternalLookupRequest
import org.wfanet.measurement.internal.edpaggregator.LookupPendingImpressionScrubPublicationResponse as InternalLookupResponse
import org.wfanet.measurement.internal.edpaggregator.PrepareImpressionScrubPublicationRequest as InternalPrepareRequest
import org.wfanet.measurement.internal.edpaggregator.PrepareImpressionScrubPublicationResponse as InternalPrepareResponse
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineImplBase as InternalRanksService
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineImplBase as InternalUploadsService
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub as InternalUploadsStub

class ImpressionScrubPublicApiTest {
  @Test
  fun `the operator uses one certificate for ordinary calls and publications across providers`() =
    runBlocking<Unit> {
      val operatorCert = certificateFile("edpa_tee_app_tls.pem")
      val workerCert =
        SigningCerts.fromPemFiles(operatorCert, certificateFile("edpa_tee_app_tls.key"))
          .privateKeyHandle
      val otherCert = clientCertificate("other-client", 2)
      val peer = ScrubPublicationPeerInterceptor(readCertificate(operatorCert))
      val edpaRoot = readCertificate(certificateFile("edp_aggregator_root.pem"))
      val serverKey =
        SigningCerts.fromPemFiles(
            certificateFile("edp_aggregator_tls.pem"),
            certificateFile("edp_aggregator_tls.key"),
          )
          .privateKeyHandle
      val secureComputationRoot = readCertificate(certificateFile("secure_computation_root.pem"))
      val serverCerts =
        SigningCerts(serverKey, listOf(edpaRoot, secureComputationRoot, otherCert.certificate))
      val token = "T".repeat(43)
      val listedProviders = CopyOnWriteArrayList<String>()
      val rankLists = CopyOnWriteArrayList<InternalListRanksRequest>()
      val prepared = AtomicReference<InternalPrepareRequest?>(null)
      val committed = AtomicReference<InternalCommitRequest?>(null)
      val backend =
        NettyServerBuilder.forPort(0)
          .sslContext(serverCerts.toServerTlsContext(ClientAuth.REQUIRE))
          .addService(
            object : InternalUploadsService() {
              override suspend fun listRawImpressionUploads(
                request: InternalListRequest
              ): InternalListResponse {
                listedProviders += request.dataProviderResourceId
                return InternalListResponse.getDefaultInstance()
              }
            }
          )
          .addService(
            object : InternalRanksService() {
              override suspend fun listRankIndexBlobs(
                request: InternalListRanksRequest
              ): InternalListRanksResponse {
                rankLists += request
                return InternalListRanksResponse.getDefaultInstance()
              }
            }
          )
          .addService(
            ServerInterceptors.intercept(
              object : InternalPublicationService() {
                override suspend fun prepareImpressionScrubPublication(
                  request: InternalPrepareRequest
                ): InternalPrepareResponse {
                  prepared.set(request)
                  committed.set(null)
                  return InternalPrepareResponse.newBuilder().setPublicationToken(token).build()
                }

                override suspend fun lookupPendingImpressionScrubPublication(
                  request: InternalLookupRequest
                ): InternalLookupResponse {
                  val response = InternalLookupResponse.newBuilder()
                  prepared.get()?.let {
                    if (request.operation != it.operation) {
                      throw Status.FAILED_PRECONDITION.withDescription("Internal journal detail")
                        .asRuntimeException(
                          ErrorInfo.newBuilder()
                            .setDomain("edpaggregator.halo-cmm.org")
                            .setReason("FENCE_NOT_READY")
                            .putMetadata("private", "journal data")
                            .build()
                        )
                    }
                    if (committed.get() == null)
                      response.setPublication(it.publication).setPublicationToken(token)
                  }
                  return response.build()
                }

                override suspend fun commitImpressionScrubPublication(
                  request: InternalCommitRequest
                ): Empty {
                  committed.set(request)
                  return Empty.getDefaultInstance()
                }
              },
              ScrubPublicationPeerInterceptor(serverKey.certificate),
            )
          )
          .build()
          .start()
      val backendAddress = "localhost:" + backend.port
      val backendChannel =
        buildMutualTlsChannel(backendAddress, SigningCerts(serverKey, listOf(edpaRoot)))
      val workerBackendChannel =
        buildMutualTlsChannel(backendAddress, SigningCerts(workerCert, listOf(edpaRoot)))
      val server =
        NettyServerBuilder.forPort(0)
          .sslContext(serverCerts.toServerTlsContext(ClientAuth.REQUIRE))
          .addService(
            ServerInterceptors.intercept(
              ImpressionScrubPublicationService(InternalPublicationStub(backendChannel)),
              peer,
            )
          )
          .addService(Services.build(backendChannel).rawImpressionUpload)
          .addService(Services.build(backendChannel).rankIndexBlob)
          .build()
          .start()
      val address = "localhost:" + server.port
      val workerChannel = buildMutualTlsChannel(address, SigningCerts(workerCert, listOf(edpaRoot)))
      val otherChannel = buildMutualTlsChannel(address, SigningCerts(otherCert, listOf(edpaRoot)))
      try {
        val worker =
          ImpressionScrubPublicationServiceCoroutineStub(workerChannel)
            .withDeadlineAfter(10, TimeUnit.SECONDS)
        val other =
          ImpressionScrubPublicationServiceCoroutineStub(otherChannel)
            .withDeadlineAfter(10, TimeUnit.SECONDS)
        val workerUploads =
          RawImpressionUploadServiceCoroutineStub(workerChannel)
            .withDeadlineAfter(10, TimeUnit.SECONDS)
        val otherUploads =
          RawImpressionUploadServiceCoroutineStub(otherChannel)
            .withDeadlineAfter(10, TimeUnit.SECONDS)
        val operation = UUID.randomUUID().toString()
        val parent = "dataProviders/fixture-provider"
        val lookup = lookupPendingImpressionScrubPublicationRequest {
          this.parent = parent
          evictionOperationId = operation
          etag = "fence-etag"
        }
        assertThat(worker.lookupPendingImpressionScrubPublication(lookup).hasPublication())
          .isFalse()
        val directWorker =
          InternalPublicationStub(workerBackendChannel).withDeadlineAfter(10, TimeUnit.SECONDS)
        assertDenied {
          directWorker.lookupPendingImpressionScrubPublication(
            InternalLookupRequest.getDefaultInstance()
          )
        }
        assertDenied { other.lookupPendingImpressionScrubPublication(lookup) }
        val otherParent = "dataProviders/other-provider"
        assertThat(
            worker
              .lookupPendingImpressionScrubPublication(
                lookup.toBuilder().setParent(otherParent).build()
              )
              .hasPublication()
          )
          .isFalse()
        val list = listRawImpressionUploadsRequest { this.parent = parent }
        val otherList = list.toBuilder().setParent(otherParent).build()
        workerUploads.listRawImpressionUploads(list)
        workerUploads.listRawImpressionUploads(otherList)
        otherUploads.listRawImpressionUploads(otherList)
        val version = ImpressionScrubPublication.ObjectVersion.newBuilder()
        val replacement =
          ImpressionScrubPublication.newBuilder()
            .setOriginal(version.setUri("gs://source/raw.parquet").setGeneration(7))
            .setStaged(version.setUri("gs://stage/verified.parquet").setGeneration(12))
            .setRaw(ImpressionScrubPublication.Raw.getDefaultInstance())
            .build()
        val preparation =
          worker.prepareImpressionScrubPublication(
            prepareImpressionScrubPublicationRequest {
              this.parent = parent
              evictionOperationId = operation
              etag = "fence-etag"
              publication = replacement
            }
          )
        assertThat(prepared.get()!!.operation.dataProviderResourceId).isEqualTo("fixture-provider")
        assertThat(prepared.get()!!.operation.operationId).isEqualTo(operation)
        assertThat(prepared.get()!!.operation.etag).isEqualTo("fence-etag")
        assertThat(preparation.publicationToken).isEqualTo(token)
        val pending = worker.lookupPendingImpressionScrubPublication(lookup).publication
        assertThat(pending.publicationToken).isEqualTo(token)
        assertThat(pending.original).isEqualTo(replacement.original)
        assertThat(pending.staged).isEqualTo(replacement.staged)
        assertThat(pending.target).isEqualTo(Target.RAW_IMPRESSION_FILE)
        val failed =
          assertFailsWith<StatusException> {
            worker.lookupPendingImpressionScrubPublication(
              lookup.toBuilder().setEvictionOperationId(UUID.randomUUID().toString()).build()
            )
          }
        assertThat(failed.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
        assertThat(failed.status.description).doesNotContain("Internal journal detail")
        assertThat(failed.errorInfo?.reason).isEqualTo("FENCE_NOT_READY")
        assertThat(failed.errorInfo?.metadataMap).isEmpty()
        worker.finalizeImpressionScrubPublication(
          finalizeImpressionScrubPublicationRequest {
            this.parent = parent
            evictionOperationId = operation
            etag = "fence-etag"
            publicationToken = pending.publicationToken
            publishedGeneration = 14
            publishedSizeBytes = 67
          }
        )
        assertThat(committed.get()!!.publicationToken).isEqualTo(token)
        assertThat(committed.get()!!.operation.etag).isEqualTo("fence-etag")
        assertThat(committed.get()!!.publishedGeneration).isEqualTo(14L)
        assertThat(worker.lookupPendingImpressionScrubPublication(lookup).hasPublication())
          .isFalse()
        val workerRanks =
          RankIndexBlobServiceCoroutineStub(workerChannel).withDeadlineAfter(10, TimeUnit.SECONDS)
        val rankList = listRankIndexBlobsRequest {
          this.parent = "$parent/rawImpressionUploads/-"
          showDeleted = true
        }
        workerRanks.listRankIndexBlobs(rankList)
        val listedRanks = rankLists.single()
        assertThat(listedRanks.dataProviderResourceId).isEqualTo("fixture-provider")
        assertThat(listedRanks.rawImpressionUploadResourceId).isEmpty()
        assertThat(listedRanks.showDeleted).isTrue()

        val rank =
          ImpressionScrubPublication.Rank.newBuilder()
            .setRankIndexBlob("$parent/rawImpressionUploads/upload/rankIndexBlobs/map")
            .setNewChecksum(ByteString.copyFrom(ByteArray(32) { 42 }))
            .setReplacementBlobUri(
              replacement.original.uri.substringBeforeLast('/') +
                "/scrubbed-rank-" +
                UUID.randomUUID()
            )
            .build()
        val rankReplacement = replacement.toBuilder().setRank(rank).build()
        val prepareRank = prepareImpressionScrubPublicationRequest {
          this.parent = parent
          evictionOperationId = operation
          etag = "fence-etag"
          publication = rankReplacement
        }
        val missingDestination =
          assertFailsWith<StatusException> {
            worker.prepareImpressionScrubPublication(
              prepareRank
                .toBuilder()
                .setPublication(
                  rankReplacement.toBuilder().setRank(rank.toBuilder().clearReplacementBlobUri())
                )
                .build()
            )
          }
        assertThat(missingDestination.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        worker.prepareImpressionScrubPublication(prepareRank)
        assertThat(prepared.get()!!.publication.rank.rawImpressionUploadResourceId)
          .isEqualTo("upload")
        assertThat(prepared.get()!!.publication.rank.rankIndexBlobResourceId).isEqualTo("map")
        assertThat(prepared.get()!!.publication.rank.replacementBlobUri)
          .isEqualTo(rank.replacementBlobUri)
        val pendingRank = worker.lookupPendingImpressionScrubPublication(lookup).publication
        assertThat(pendingRank.target).isEqualTo(Target.RANK_INDEX_MAP)
        assertThat(pendingRank.replacementBlobUri).isEqualTo(rank.replacementBlobUri)
        worker.finalizeImpressionScrubPublication(
          finalizeImpressionScrubPublicationRequest {
            this.parent = parent
            evictionOperationId = operation
            etag = "fence-etag"
            publicationToken = token
            publishedGeneration = 15L
          }
        )
        assertThat(committed.get()!!.hasPublishedSizeBytes()).isFalse()
        val crossProviderRank =
          rank
            .toBuilder()
            .setRankIndexBlob(
              "dataProviders/other-provider/rawImpressionUploads/upload/rankIndexBlobs/map"
            )
        val badRank =
          assertFailsWith<StatusException> {
            worker.prepareImpressionScrubPublication(
              prepareRank
                .toBuilder()
                .setPublication(rankReplacement.toBuilder().setRank(crossProviderRank))
                .build()
            )
          }
        assertThat(badRank.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        val oldClient = InternalUploadsStub(workerChannel).withDeadlineAfter(10, TimeUnit.SECONDS)
        assertThat(
            assertFailsWith<StatusException> {
                oldClient.listRawImpressionUploads(InternalListRequest.getDefaultInstance())
              }
              .status
              .code
          )
          .isEqualTo(Status.Code.UNIMPLEMENTED)
        val oldPublications =
          InternalPublicationStub(workerChannel).withDeadlineAfter(10, TimeUnit.SECONDS)
        assertThat(
            assertFailsWith<StatusException> {
                oldPublications.lookupPendingImpressionScrubPublication(
                  InternalLookupRequest.getDefaultInstance()
                )
              }
              .status
              .code
          )
          .isEqualTo(Status.Code.UNIMPLEMENTED)
        assertThat(listedProviders)
          .containsExactly("fixture-provider", "other-provider", "other-provider")
      } finally {
        workerChannel.shutdownNow()
        otherChannel.shutdownNow()
        server.shutdownNow()
        workerBackendChannel.shutdownNow()
        backendChannel.shutdownNow()
        backend.shutdownNow()
      }
    }

  @Test
  fun `deletion submission and execution use different client certificates`() =
    runBlocking<Unit> {
      val operator = clientCertificate("deletion-operator", 3)
      val worker = clientCertificate("edpa-worker", 4)
      val other = clientCertificate("unrelated-edp", 5)
      val root = readCertificate(certificateFile("edp_aggregator_root.pem"))
      val serverKey =
        SigningCerts.fromPemFiles(
            certificateFile("edp_aggregator_tls.pem"),
            certificateFile("edp_aggregator_tls.key"),
          )
          .privateKeyHandle
      val serverCerts =
        SigningCerts(serverKey, listOf(operator.certificate, worker.certificate, other.certificate))
      val expected = ImpressionDeletion.newBuilder().setName("fixture-deletion").build()
      val service =
        object : ImpressionDeletionServiceCoroutineImplBase() {
          override suspend fun createImpressionDeletion(request: CreateImpressionDeletionRequest) =
            expected

          override suspend fun getImpressionDeletion(request: GetImpressionDeletionRequest) =
            expected

          override suspend fun advanceImpressionDeletion(
            request: AdvanceImpressionDeletionRequest
          ) = expected
        }
      val server =
        NettyServerBuilder.forPort(0)
          .sslContext(serverCerts.toServerTlsContext(ClientAuth.REQUIRE))
          .addService(
            ServerInterceptors.intercept(
              service,
              impressionDeletionPeerInterceptor(operator.certificate, worker.certificate),
            )
          )
          .build()
          .start()
      val channels =
        listOf(operator, worker, other).map {
          buildMutualTlsChannel("localhost:" + server.port, SigningCerts(it, listOf(root)))
        }
      try {
        val (submitter, coordinator, unrelated) =
          channels.map {
            ImpressionDeletionServiceCoroutineStub(it).withDeadlineAfter(10, TimeUnit.SECONDS)
          }
        val create = CreateImpressionDeletionRequest.getDefaultInstance()
        val get = GetImpressionDeletionRequest.getDefaultInstance()
        val advance = AdvanceImpressionDeletionRequest.getDefaultInstance()
        assertThat(submitter.createImpressionDeletion(create)).isEqualTo(expected)
        assertThat(submitter.getImpressionDeletion(get)).isEqualTo(expected)
        assertDenied { submitter.advanceImpressionDeletion(advance) }
        assertDenied { coordinator.createImpressionDeletion(create) }
        assertThat(coordinator.getImpressionDeletion(get)).isEqualTo(expected)
        assertThat(coordinator.advanceImpressionDeletion(advance)).isEqualTo(expected)
        assertDenied { unrelated.createImpressionDeletion(create) }
        assertDenied { unrelated.getImpressionDeletion(get) }
        assertDenied { unrelated.advanceImpressionDeletion(advance) }
      } finally {
        channels.forEach { it.shutdownNow() }
        server.shutdownNow()
      }
    }

  @Test
  fun `public deletion rejects invalid fields and translates an occupied provider slot`() =
    runBlocking<Unit> {
      val name = InProcessServerBuilder.generateName()
      val channel = InProcessChannelBuilder.forName(name).build()
      val backend =
        object : InternalDeletionService() {
          override suspend fun createImpressionDeletion(
            request: InternalCreateDeletionRequest
          ): Nothing =
            throw Status.FAILED_PRECONDITION.withDescription("backend detail").asException()
        }
      val server =
        InProcessServerBuilder.forName(name)
          .addService(backend)
          .addService(ImpressionDeletionService(InternalDeletionStub(channel)))
          .build()
          .start()
      try {
        val client = ImpressionDeletionServiceCoroutineStub(channel)
        val invalid =
          assertFailsWith<StatusException> {
            client.createImpressionDeletion(CreateImpressionDeletionRequest.getDefaultInstance())
          }
        assertThat(invalid.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        assertThat(checkNotNull(invalid.errorInfo).domain).isEqualTo("edpaggregator.halo-cmm.org")
        assertThat(checkNotNull(invalid.errorInfo).reason).isEqualTo("REQUIRED_FIELD_NOT_SET")
        assertThat(checkNotNull(invalid.errorInfo).metadataMap)
          .containsExactly("fieldName", "parent")

        val overlongEtag =
          assertFailsWith<StatusException> {
            client.advanceImpressionDeletion(
              AdvanceImpressionDeletionRequest.newBuilder()
                .setName("dataProviders/edp/impressionDeletions/deletion")
                .setEtag("x".repeat(129))
                .setTargetState(ImpressionDeletion.State.APPLYING)
                .build()
            )
          }
        assertThat(overlongEtag.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        val etagError = checkNotNull(overlongEtag.errorInfo)
        assertThat(etagError.domain).isEqualTo("edpaggregator.halo-cmm.org")
        assertThat(etagError.reason).isEqualTo("INVALID_FIELD_VALUE")
        assertThat(etagError.metadataMap).containsExactly("fieldName", "etag")

        val create =
          CreateImpressionDeletionRequest.newBuilder()
            .setParent("dataProviders/edp")
            .setImpressionDeletionId("deletion")
            .setImpressionDeletion(
              ImpressionDeletion.newBuilder()
                .setReferenceBucketColumn("bucket")
                .setArchivedFilesAction(ArchivedFilesAction.DELETE_ARCHIVED_FILES)
                .setInputFile(
                  ImpressionDeletion.InputFile.newBuilder()
                    .setUri("gs://staging/input.csv")
                    .setGeneration(17)
                    .setFormat(InputFormat.PLAINTEXT)
                )
            )
            .build()
        val active = assertFailsWith<StatusException> { client.createImpressionDeletion(create) }
        assertThat(active.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
        assertThat(active.status.description).doesNotContain("backend detail")
        assertThat(checkNotNull(active.errorInfo).domain).isEqualTo("edpaggregator.halo-cmm.org")
        assertThat(checkNotNull(active.errorInfo).reason)
          .isEqualTo("IMPRESSION_DELETION_IN_PROGRESS")
        assertThat(checkNotNull(active.errorInfo).metadataMap).isEmpty()
      } finally {
        channel.shutdownNow()
        server.shutdownNow()
      }
    }

  @Test
  fun `deletion cannot use the same key for both roles`() {
    val keys = KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair()
    val submitter = clientCertificate("deletion-operator", 6, keys)
    val worker = clientCertificate("edpa-worker", 7, keys)
    assertFailsWith<IllegalArgumentException> {
      impressionDeletionPeerInterceptor(submitter.certificate, worker.certificate)
    }
  }

  private suspend fun assertDenied(call: suspend () -> Unit) {
    assertThat(assertFailsWith<StatusException> { call() }.status.code)
      .isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  private fun clientCertificate(
    name: String,
    serial: Long,
    keyPair: KeyPair =
      KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair(),
  ): SigningKeyHandle {
    val subject = X500Name("CN=$name")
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
