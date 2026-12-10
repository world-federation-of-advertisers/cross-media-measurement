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

package org.wfanet.measurement.edpaggregator.vidrankbuilder

import com.google.type.Date
import com.google.type.date
import io.grpc.StatusException
import java.time.LocalDate
import kotlinx.coroutines.flow.collect
import org.wfanet.measurement.common.api.ResourceKey
import org.wfanet.measurement.common.api.grpc.ResourceList
import org.wfanet.measurement.common.api.grpc.listResources
import org.wfanet.measurement.edpaggregator.VidLabelingRpcThrottlers
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.service.RankIndexBlobKey
import org.wfanet.measurement.edpaggregator.service.RawImpressionUploadModelLineKey
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankIndexBlobsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadModelLinesRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.deleteRankIndexBlobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesRequest

/**
 * Storage garbage-collection of aged-out `DAY_ONLY` rank-index blobs for one data provider and
 * model line.
 *
 * Since the cumulative `SNAPSHOT` now carries each fingerprint's `last_seen` recency (see
 * [RankAllocator]), the **rank-freeing** decision is made entirely in heap by
 * [RankAllocator.freeAgedRanks] and no longer depends on these blobs. This class is therefore pure
 * storage cleanup: it soft-deletes the `RankIndexBlob` rows whose `max_event_date` is older than
 * the retention window and deletes their bytes from Cloud Storage. It reads no blob contents; owner
 * lifecycle metadata protects pending labeling inputs.
 *
 * A DAY_ONLY blob is eligible after its owner completes or is evicted nonretryably and its event
 * date is older than the retention window. Unfinished and processing-failed owners retain their
 * labeling inputs. The retention window MUST exceed the deployment's maximum measurement-report
 * window (see Data Deletion).
 *
 * @param rankIndexBlobsStub metadata-storage service for listing/soft-deleting `RankIndexBlob`s.
 * @param rankIndexStore deletes the aged blobs' bytes from Cloud Storage.
 * @param dataProvider the EDP resource name (`dataProviders/{dp}`), parent of the upload wildcard.
 * @param modelLine the model line scoping the retention query.
 * @param retentionDays retention window in days.
 * @param today the UTC date treated as "now" for the age computation.
 * @param rpcThrottlers process-scoped rate limiters for rank-index metadata RPCs.
 */
class SubpoolRetention(
  private val rankIndexBlobsStub: RankIndexBlobServiceCoroutineStub,
  private val rankIndexStore: RankIndexStore,
  private val dataProvider: String,
  private val modelLine: String,
  private val retentionDays: Int,
  private val today: LocalDate,
  private val rpcThrottlers: VidLabelingRpcThrottlers,
  private val rawImpressionUploadModelLinesStub: RawImpressionUploadModelLineServiceCoroutineStub,
) {
  private val uploadWildcardParent = "$dataProvider/rawImpressionUploads/${ResourceKey.WILDCARD_ID}"

  /** Sweeps aged files across all subpools after validating owners in one paginated scan. */
  suspend fun deleteAgedBlobs() {
    val cutoff = today.minusDays(retentionDays.toLong() + 1L) // strictly older than RETENTION_DAYS
    // Stream the candidates twice so we only retain one owner decision per affected upload
    // rather than keeping all candidate blobs or the provider's entire upload history in memory.
    val candidateUploads = mutableSetOf<String>()
    listDeletionCandidates(cutoff).collect { page ->
      for (candidate in page) {
        candidateUploads += candidateUpload(candidate)
      }
    }
    if (candidateUploads.isEmpty()) return

    val deletionAllowedByUpload = loadDeletionDecisions(candidateUploads)
    if (deletionAllowedByUpload.values.none { it }) return

    listDeletionCandidates(cutoff).collect { page ->
      for (candidate in page) {
        // A new upload can appear after the first scan. Leave its files for the next sweep.
        if (deletionAllowedByUpload[candidateUpload(candidate)] != true) continue
        // Keep the row discoverable until its bytes are gone so deletion can be retried.
        rankIndexStore.delete(candidate.blobUri)
        rpcThrottlers.metadataWrite.onReady {
          rankIndexBlobsStub.deleteRankIndexBlob(
            deleteRankIndexBlobRequest { name = candidate.name }
          )
        }
      }
    }
  }

  private fun candidateUpload(candidate: RankIndexBlob): String {
    val key =
      checkNotNull(RankIndexBlobKey.fromName(candidate.name)) {
        "Malformed rank-index resource: ${candidate.name}"
      }
    check(
      dataProvider == "dataProviders/${key.parentKey.dataProviderId}" &&
        candidate.cmmsModelLine == modelLine &&
        candidate.blobType == RankIndexBlob.BlobType.DAY_ONLY &&
        candidate.hasPoolOffset() &&
        !candidate.hasDeleteTime()
    ) {
      "Unexpected rank-index cleanup candidate"
    }
    return key.parentKey.toName()
  }

  private suspend fun loadDeletionDecisions(candidateUploads: Set<String>): Map<String, Boolean> {
    val decisions = mutableMapOf<String, Boolean>()
    val boundaryOwners = mutableMapOf<String, String>()
    var pageToken = ""
    do {
      val page = listOwners(uploadWildcardParent, pageToken)
      val owners = page.rawImpressionUploadModelLinesList
      pageToken = page.nextPageToken
      for ((index, owner) in owners.withIndex()) {
        val key =
          checkNotNull(RawImpressionUploadModelLineKey.fromName(owner.name)) {
            "Malformed rank-index owner: ${owner.name}"
          }
        check(
          dataProvider == "dataProviders/${key.dataProviderId}" && owner.cmmsModelLine == modelLine
        ) {
          "Unexpected rank-index owner: ${owner.name}"
        }
        val upload = key.parentKey.toName()
        if (upload !in candidateUploads) continue
        val allowed = owner.allowsDeletion()
        check(decisions.put(upload, allowed) == null) {
          "Ambiguous model-line owner for $upload under $modelLine"
        }
        if (allowed && pageToken.isNotEmpty() && index == owners.lastIndex) {
          boundaryOwners[upload] = owner.name
        }
      }
    } while (pageToken.isNotEmpty())

    val missingUpload = candidateUploads.firstOrNull { it !in decisions }
    check(missingUpload == null) { "Missing model-line owner for $missingUpload under $modelLine" }

    // The List cursor lacks a unique owner ID, so it can skip rows tied with a page's last
    // owner on creation time, model line, and upload. Check only that upload before deleting.
    for ((upload, expectedName) in boundaryOwners) {
      val response = listOwners(upload, pageSize = 2)
      val owner =
        checkNotNull(response.rawImpressionUploadModelLinesList.singleOrNull()) {
          "Missing or ambiguous model-line owner for $upload under $modelLine"
        }
      check(
        response.nextPageToken.isEmpty() &&
          owner.name == expectedName &&
          owner.cmmsModelLine == modelLine
      ) {
        "Unexpected rank-index owner for $upload: ${owner.name}"
      }
      decisions[upload] = owner.allowsDeletion()
    }
    return decisions
  }

  private suspend fun listOwners(
    parent: String,
    pageToken: String = "",
    pageSize: Int = 0,
  ): ListRawImpressionUploadModelLinesResponse {
    try {
      return rpcThrottlers.metadataRead.onReady {
        rawImpressionUploadModelLinesStub.listRawImpressionUploadModelLines(
          listRawImpressionUploadModelLinesRequest {
            this.parent = parent
            filter = ListRawImpressionUploadModelLinesRequestKt.filter { cmmsModelLine = modelLine }
            this.pageToken = pageToken
            this.pageSize = pageSize
          }
        )
      }
    } catch (e: StatusException) {
      throw IllegalStateException(
        "Unable to read rank-index owners for $parent under $modelLine",
        e,
      )
    }
  }

  /** Completed executions and nonretryable evictions no longer need their labeling inputs. */
  private fun RawImpressionUploadModelLine.allowsDeletion(): Boolean =
    when (state) {
      RawImpressionUploadModelLine.State.COMPLETED -> true
      RawImpressionUploadModelLine.State.FAILED ->
        failureReason == RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT
      RawImpressionUploadModelLine.State.STATE_UNSPECIFIED,
      RawImpressionUploadModelLine.State.CREATED,
      RawImpressionUploadModelLine.State.POOL_ASSIGNING,
      RawImpressionUploadModelLine.State.RANKING,
      RawImpressionUploadModelLine.State.LABELING,
      RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING,
      RawImpressionUploadModelLine.State.UNRECOGNIZED -> false
    }

  private fun listDeletionCandidates(cutoff: LocalDate) =
    rankIndexBlobsStub.listResources { pageToken: String ->
      val response =
        rpcThrottlers.metadataRead.onReady {
          rankIndexBlobsStub.listRankIndexBlobs(
            listRankIndexBlobsRequest {
              parent = uploadWildcardParent
              filter =
                ListRankIndexBlobsRequestKt.filter {
                  blobType = RankIndexBlob.BlobType.DAY_ONLY
                  cmmsModelLine = modelLine
                  maxEventDateOnOrBefore = cutoff.toDate()
                }
              this.pageToken = pageToken
            }
          )
        }
      ResourceList(response.rankIndexBlobsList, response.nextPageToken)
    }

  private fun LocalDate.toDate(): Date = date {
    year = this@toDate.year
    month = this@toDate.monthValue
    day = this@toDate.dayOfMonth
  }
}
