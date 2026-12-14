// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import io.grpc.Status
import io.grpc.StatusException
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.withContext
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublication as PublicationProto
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.PreparedImpressionScrubPublication.Target as PreparedTarget
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingEvictionFenceState
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING as RESERVED
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_DRAINING as DRAINING
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING as FENCED
import org.wfanet.measurement.edpaggregator.v1alpha.acquireRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.edpaggregator.v1alpha.advanceRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.edpaggregator.v1alpha.finalizeImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.lookupPendingImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.prepareImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.releaseRawImpressionUploadEvictionFenceRequest

/** Binds the worker to the public EDPA publication API and the common DataProvider fence. */
class GrpcImpressionScrubPublicationStore(
  private val publications: ImpressionScrubPublicationServiceCoroutineStub,
  private val uploads: RawImpressionUploadServiceCoroutineStub,
  private val inventoryFor: (ImpressionScrubScope.ReferenceBuckets) -> Inventory,
) : ImpressionScrubPublicationStore {
  interface Inventory {
    val eventIdColumns: Set<String>

    fun admitsPublication(original: ScrubObjectVersion, staged: ScrubObjectVersion): Boolean

    fun admitsRawRelocation(original: ScrubObjectVersion, destination: String): Boolean = false

    suspend fun plannedFiles(): List<PlannedFile>

    suspend fun fingerprintSources(): List<ScrubObjectVersion> =
      error("Rank-map purge is not configured")

    suspend fun rankMaps(): List<PlannedFile> = error("Rank-map purge is not configured")

    suspend fun retiredRankMaps(): List<String> = error("Rank-map purge is not configured")

    suspend fun archivedRankMaps(): List<ImpressionScrubPublicationStore.RankArchiveFamily> =
      error("Rank-map archive rewriting is not configured")

    suspend fun retiredOnlyFiles(): List<ImpressionScrubPublicationStore.RetiredOnlyFile>

    suspend fun exactSizeBytes(published: ScrubObjectVersion): Long
  }

  data class PlannedFile(
    val live: ScrubObjectVersion,
    val pinned: Set<Long>,
    val publicationTarget: Target,
  )

  sealed interface Target {
    data object Raw : Target

    data class Rank(val name: String, val map: ScrubRankMap) : Target
  }

  override suspend fun withFencedScope(
    request: ImpressionScrubRequest,
    attempt: ImpressionScrubAttempt,
    releaseOnSuccess: (suspend () -> Unit)?,
    block: suspend (ImpressionScrubPublicationStore.Scope) -> Unit,
  ) {
    val inventory = inventoryFor(request.scope)
    val provider = request.scope.dataProvider
    // The immutable input generation is stable across WorkItem attempts. Include the fully
    // qualified scope so that a different scrub cannot resume someone else's preparations.
    val operationId = attempt.operationId
    require(operationId == request.operationId())
    val fence =
      uploads
        .withDeadlineAfter(RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        .acquireRawImpressionUploadEvictionFence(
          acquireRawImpressionUploadEvictionFenceRequest {
            parent = provider
            evictionOperationId = operationId
            requestId = UUID.randomUUID().toString()
            state = RESERVED
            workItemAttemptNumber = attempt.number
          }
        )
    var etag = fence.etag
    var earlierFailure: Throwable? = null
    var releasedByCompletion = false
    try {
      if (fence.state == RESERVED) {
        etag = advanceFence(provider, operationId, etag, DRAINING)
      }
      if (fence.state != FENCED) {
        etag = awaitDrained(provider, operationId, etag)
      }
      block(Session(provider, operationId, etag, request.scope, inventory))
      if (releaseOnSuccess != null) {
        releaseOnSuccess()
        releasedByCompletion = true
      }
    } catch (failure: Throwable) {
      earlierFailure = failure
      throw failure
    } finally {
      if (!releasedByCompletion) {
        withContext(NonCancellable) {
          try {
            val guardedEtag = etag
            uploads
              .withDeadlineAfter(RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
              .releaseRawImpressionUploadEvictionFence(
                releaseRawImpressionUploadEvictionFenceRequest {
                  parent = provider
                  evictionOperationId = operationId
                  requestId = UUID.randomUUID().toString()
                  this.etag = guardedEtag
                }
              )
          } catch (failure: Exception) {
            // The metadata API refuses release while a prepared publication needs
            // reconciliation.
            val earlier = earlierFailure
            if (earlier == null) throw failure
            earlier.addSuppressed(failure)
          }
        }
      }
    }
  }

  private suspend fun awaitDrained(provider: String, operation: String, etag: String): String {
    repeat(DRAIN_CHECKS) { index ->
      try {
        return advanceFence(provider, operation, etag, FENCED)
      } catch (e: StatusException) {
        if (e.status.code != Status.Code.FAILED_PRECONDITION || index == DRAIN_CHECKS - 1) throw e
      }
      delay(1000L)
    }
    error("Couldn't drain the impression scrub scope")
  }

  private suspend fun advanceFence(
    provider: String,
    operation: String,
    etag: String,
    nextState: VidLabelingEvictionFenceState,
  ): String =
    uploads
      .withDeadlineAfter(RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
      .advanceRawImpressionUploadEvictionFence(
        advanceRawImpressionUploadEvictionFenceRequest {
          parent = provider
          evictionOperationId = operation
          requestId = UUID.randomUUID().toString()
          this.etag = etag
          state = nextState
        }
      )
      .etag

  private data class Pending(
    val token: String,
    val original: ScrubObjectVersion,
    val staged: ScrubObjectVersion,
    val destinationUri: String,
    val raw: Boolean,
  )

  private inner class Session(
    val provider: String,
    val operationId: String,
    val fenceEtag: String,
    val scope: ImpressionScrubScope.ReferenceBuckets,
    val inventory: Inventory,
  ) : ImpressionScrubPublicationStore.Scope {
    override val eventIdColumns: Set<String> = inventory.eventIdColumns
    private var planned = emptyMap<ScrubObjectVersion, PlannedFile>()
    private var pending: Pending? = null

    override fun activeFiles() = flow {
      val files = inventory.plannedFiles()
      planned = files.associateBy { it.live }
      require(planned.size == files.size) { "Duplicate impression registration in scrub scope" }
      for (file in files) emit(file.live)
    }

    override fun fingerprintSources() = flow {
      // Check the live raw namespace against the catalog before reading historical
      // generations.
      val active = inventory.plannedFiles().mapTo(hashSetOf()) { it.live }
      for (version in inventory.fingerprintSources()) {
        emit(RawFingerprintSource(version, archived = version !in active))
      }
    }

    override fun rankMaps() = flow {
      val files = inventory.rankMaps()
      planned = files.associateBy { it.live }
      for (file in files) emit((file.publicationTarget as Target.Rank).map)
    }

    override fun retainedRankMaps() = flow { for (file in inventory.rankMaps()) emit(file.live) }

    override fun retiredRankMaps() = flow { for (uri in inventory.retiredRankMaps()) emit(uri) }

    override fun archivedRankMaps() = flow {
      for (family in inventory.archivedRankMaps()) emit(family)
    }

    override fun pendingPublications() = flow {
      val response =
        publications
          .withDeadlineAfter(RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
          .lookupPendingImpressionScrubPublication(
            lookupPendingImpressionScrubPublicationRequest {
              parent = provider
              evictionOperationId = this@Session.operationId
              etag = fenceEtag
            }
          )
      if (response.hasPublication()) {
        val proto = response.publication
        val relocatedRaw = proto.target == PreparedTarget.RELOCATED_RAW_IMPRESSION_FILE
        val raw = proto.target == PreparedTarget.RAW_IMPRESSION_FILE || relocatedRaw
        check(raw || (scope.purgeRankMaps && proto.target == PreparedTarget.RANK_INDEX_MAP))
        val publication =
          ImpressionScrubPublicationStore.Publication(
            proto.original.toVersion(),
            proto.staged.toVersion(),
            destinationUri =
              if (raw && !relocatedRaw) proto.original.uri else proto.replacementBlobUri,
            relocatedRaw = relocatedRaw,
          )
        checkAdmitted(publication, raw)
        pending =
          Pending(
            proto.publicationToken,
            publication.original,
            publication.staged,
            publication.destinationUri,
            raw,
          )
        emit(publication)
      }
    }

    override suspend fun prepare(publication: ImpressionScrubPublicationStore.Publication) {
      prepare(publication, checkNotNull(planned[publication.original]?.publicationTarget))
    }

    override suspend fun prepareRaw(
      publication: ImpressionScrubPublicationStore.Publication
    ): ImpressionScrubPublicationStore.Publication {
      check(
        publication.rankChecksum == null &&
          (publication.relocatedRaw || publication.destinationUri == publication.original.uri)
      )
      return prepare(publication, Target.Raw)
    }

    private suspend fun prepare(
      publication: ImpressionScrubPublicationStore.Publication,
      target: Target,
    ): ImpressionScrubPublicationStore.Publication {
      val current = pending
      check(
        current == null ||
          (publication.relocatedRaw &&
            current.raw &&
            current.destinationUri == current.original.uri &&
            current.original == publication.original &&
            current.staged == publication.staged)
      )
      if (publication.relocatedRaw) {
        check(inventory.admitsPublication(publication.original, publication.staged))
      } else {
        checkAdmitted(publication, raw = target == Target.Raw)
      }
      val builder =
        PublicationProto.newBuilder()
          .setOriginal(publication.original.toProto())
          .setStaged(publication.staged.toProto())
      when (target) {
        Target.Raw -> {
          if (publication.relocatedRaw) {
            builder.setRelocatedRaw(PublicationProto.RelocatedRaw.getDefaultInstance())
          } else {
            builder.setRaw(PublicationProto.Raw.getDefaultInstance())
          }
        }
        is Target.Rank ->
          builder.setRank(
            PublicationProto.Rank.newBuilder()
              .setRankIndexBlob(target.name)
              .setOldChecksum(checkNotNull(target.map.checksum))
              .setNewChecksum(checkNotNull(publication.rankChecksum))
              .setReplacementBlobUri(publication.destinationUri)
          )
      }
      val proto = builder.build()
      val response =
        publications
          .withDeadlineAfter(RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
          .prepareImpressionScrubPublication(
            prepareImpressionScrubPublicationRequest {
              parent = provider
              evictionOperationId = this@Session.operationId
              etag = fenceEtag
              this.publication = proto
            }
          )
      val prepared =
        if (publication.relocatedRaw) {
          publication.copy(destinationUri = response.replacementBlobUri).also {
            checkAdmitted(it, raw = true)
          }
        } else {
          publication
        }
      pending =
        Pending(
          response.publicationToken,
          prepared.original,
          prepared.staged,
          prepared.destinationUri,
          target == Target.Raw,
        )
      return prepared
    }

    override suspend fun commit(
      publication: ImpressionScrubPublicationStore.Publication,
      published: ScrubObjectVersion,
    ) {
      val proto = checkNotNull(pending)
      check(
        proto.original == publication.original &&
          proto.staged == publication.staged &&
          proto.destinationUri == publication.destinationUri &&
          published.uri == publication.destinationUri
      )
      val size = if (proto.raw) inventory.exactSizeBytes(published) else null
      publications
        .withDeadlineAfter(RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        .finalizeImpressionScrubPublication(
          finalizeImpressionScrubPublicationRequest {
            parent = provider
            evictionOperationId = this@Session.operationId
            etag = fenceEtag
            publicationToken = proto.token
            publishedGeneration = published.generation
            if (size != null) publishedSizeBytes = size
          }
        )
      pending = null
    }

    private fun checkAdmitted(
      publication: ImpressionScrubPublicationStore.Publication,
      raw: Boolean,
    ) {
      check(inventory.admitsPublication(publication.original, publication.staged))
      val destination = publication.destinationUri
      val original = publication.original.uri
      if (raw) {
        if (publication.relocatedRaw) {
          check(destination != publication.staged.uri)
          check(inventory.admitsRawRelocation(publication.original, destination))
        } else check(destination == original)
      } else {
        check(
          destination != original &&
            destination != publication.staged.uri &&
            destination.substringBeforeLast('/') == original.substringBeforeLast('/') &&
            destination.substringAfterLast('/').startsWith("scrubbed-rank-")
        ) {
          "Invalid destination for the prepared rank replacement"
        }
      }
    }

    override fun retainedFiles() = flow {
      for (file in inventory.plannedFiles()) {
        emit(ImpressionScrubPublicationStore.RetainedFile(file.live, file.pinned))
      }
    }

    override fun retiredOnlyFiles() = flow { for (file in inventory.retiredOnlyFiles()) emit(file) }
  }

  private fun PublicationProto.ObjectVersion.toVersion() = ScrubObjectVersion(uri, generation)

  private fun ScrubObjectVersion.toProto(): PublicationProto.ObjectVersion =
    PublicationProto.ObjectVersion.newBuilder().setUri(uri).setGeneration(generation).build()

  companion object {
    private const val DRAIN_CHECKS = 90
    private const val RPC_TIMEOUT_SECONDS = 30L
  }
}
