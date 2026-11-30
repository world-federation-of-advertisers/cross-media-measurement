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

import io.grpc.Channel
import io.grpc.MethodDescriptor
import io.grpc.ServerInterceptors
import io.grpc.ServerMethodDefinition
import io.grpc.ServerServiceDefinition
import io.grpc.kotlin.ServerCalls.unaryServerMethodDefinition
import kotlin.coroutines.CoroutineContext
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataServiceGrpc
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpc
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadFileServiceGrpc
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadServiceGrpc
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub

/** Registers only the internal RPCs the scrub worker needs on the System API's mTLS listener. */
internal class ImpressionScrubMetadataRelay(
  private val internalChannel: Channel,
  private val coroutineContext: CoroutineContext,
  private val peerInterceptor: ScrubPublicationPeerInterceptor,
) {
  fun services(): List<ServerServiceDefinition> {
    val publicationStub = ImpressionScrubPublicationServiceCoroutineStub(internalChannel)
    val uploadStub = RawImpressionUploadServiceCoroutineStub(internalChannel)
    val uploadFileStub = RawImpressionUploadFileServiceCoroutineStub(internalChannel)
    val impressionMetadataStub = ImpressionMetadataServiceCoroutineStub(internalChannel)
    return listOf(
      service(
        ImpressionScrubPublicationServiceGrpc.SERVICE_NAME,
        forward(
          ImpressionScrubPublicationServiceGrpc.getPrepareImpressionScrubPublicationMethod(),
          { it.operation.dataProviderResourceId },
        ) {
          publicationStub.prepareImpressionScrubPublication(it)
        },
        forward(
          ImpressionScrubPublicationServiceGrpc.getLookupPendingImpressionScrubPublicationMethod(),
          { it.operation.dataProviderResourceId },
        ) {
          publicationStub.lookupPendingImpressionScrubPublication(it)
        },
        forward(
          ImpressionScrubPublicationServiceGrpc.getCommitImpressionScrubPublicationMethod(),
          { it.operation.dataProviderResourceId },
        ) {
          publicationStub.commitImpressionScrubPublication(it)
        },
      ),
      service(
        RawImpressionUploadServiceGrpc.SERVICE_NAME,
        forward(
          RawImpressionUploadServiceGrpc.getListRawImpressionUploadsMethod(),
          { it.dataProviderResourceId },
        ) {
          uploadStub.listRawImpressionUploads(it)
        },
        forward(
          RawImpressionUploadServiceGrpc.getAcquireRawImpressionUploadEvictionFenceMethod(),
          { it.dataProviderResourceId },
        ) {
          uploadStub.acquireRawImpressionUploadEvictionFence(it)
        },
        forward(
          RawImpressionUploadServiceGrpc.getAdvanceRawImpressionUploadEvictionFenceMethod(),
          { it.dataProviderResourceId },
        ) {
          uploadStub.advanceRawImpressionUploadEvictionFence(it)
        },
        forward(
          RawImpressionUploadServiceGrpc.getReleaseRawImpressionUploadEvictionFenceMethod(),
          { it.dataProviderResourceId },
        ) {
          uploadStub.releaseRawImpressionUploadEvictionFence(it)
        },
      ),
      service(
        RawImpressionUploadFileServiceGrpc.SERVICE_NAME,
        forward(
          RawImpressionUploadFileServiceGrpc.getListRawImpressionUploadFilesMethod(),
          { it.dataProviderResourceId },
        ) {
          uploadFileStub.listRawImpressionUploadFiles(it)
        },
      ),
      service(
        ImpressionMetadataServiceGrpc.SERVICE_NAME,
        forward(
          ImpressionMetadataServiceGrpc.getListImpressionMetadataMethod(),
          { it.dataProviderResourceId },
        ) {
          impressionMetadataStub.listImpressionMetadata(it)
        },
      ),
    )
  }

  private fun service(
    name: String,
    vararg methods: ServerMethodDefinition<*, *>,
  ): ServerServiceDefinition {
    val builder = ServerServiceDefinition.builder(name)
    methods.forEach { builder.addMethod(it) }
    return ServerInterceptors.intercept(builder.build(), peerInterceptor)
  }

  private fun <RequestT, ResponseT> forward(
    method: MethodDescriptor<RequestT, ResponseT>,
    provider: (RequestT) -> String,
    rpc: suspend (RequestT) -> ResponseT,
  ): ServerMethodDefinition<RequestT, ResponseT> =
    unaryServerMethodDefinition(coroutineContext, method) { request ->
      ScrubPublicationPeerInterceptor.requireProvider(provider(request))
      rpc(request)
    }
}
