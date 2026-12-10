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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner

import com.google.common.truth.Truth.assertThat
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.grpc.testing.GrpcCleanupRule
import kotlin.test.assertFailsWith
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.edpaggregator.deletionPublicationOperationId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Failure
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.ObjectVersion
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Publication
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.PublicationFailure
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Raw
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.edpaggregator.service.Errors
import org.wfanet.measurement.edpaggregator.service.v1alpha.ImpressionDeletionService
import org.wfanet.measurement.edpaggregator.v1alpha.AdvanceImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.CreateImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.GetImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion.State
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub as InternalDeletionStub

class ImpressionDeletionServiceTest {
  @get:Rule
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(emulator, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)

  @get:Rule val grpcCleanup = GrpcCleanupRule()

  private val client: ImpressionDeletionServiceCoroutineStub by lazy { newClient() }

  private fun newClient(
    allowedDataProvider: String? = null
  ): ImpressionDeletionServiceCoroutineStub {
    val internalName = InProcessServerBuilder.generateName()
    grpcCleanup.register(
      InProcessServerBuilder.forName(internalName)
        .directExecutor()
        .addService(SpannerImpressionDeletionService(spannerDatabase.databaseClient))
        .build()
        .start()
    )
    val internalChannel =
      grpcCleanup.register(InProcessChannelBuilder.forName(internalName).directExecutor().build())

    val publicName = InProcessServerBuilder.generateName()
    grpcCleanup.register(
      InProcessServerBuilder.forName(publicName)
        .directExecutor()
        .addService(
          ImpressionDeletionService(
            InternalDeletionStub(internalChannel),
            allowedDataProvider = allowedDataProvider,
          )
        )
        .build()
        .start()
    )
    return ImpressionDeletionServiceCoroutineStub(
      grpcCleanup.register(InProcessChannelBuilder.forName(publicName).directExecutor().build())
    )
  }

  @Test
  fun `replays only a create with identical input`() = runBlocking {
    val request = submit("first")
    val created = client.createImpressionDeletion(request)
    assertThat(created.name).isEqualTo("$PROVIDER/impressionDeletions/first")
    assertThat(created.state).isEqualTo(State.PREPARING)
    assertThat(client.createImpressionDeletion(request)).isEqualTo(created)

    val conflict =
      assertFailsWith<StatusException> {
        client.createImpressionDeletion(submit("first", column = "other_id"))
      }
    assertThat(conflict.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
    assertThat(get(created)).isEqualTo(created)
  }

  @Test
  fun `fixture deployment denies unrelated providers before reserving a deletion`() = runBlocking {
    val fixture = newClient(allowedDataProvider = PROVIDER)
    val other = "dataProviders/other"
    val rejected =
      assertFailsWith<StatusException> {
        fixture.createImpressionDeletion(submit("denied", parent = other))
      }
    assertScopeDenial(rejected, "parent")

    // The denied call did not consume the provider's one active request slot.
    val unrelated = client.createImpressionDeletion(submit("real", parent = other))
    val deniedRead =
      assertFailsWith<StatusException> {
        fixture.getImpressionDeletion(
          GetImpressionDeletionRequest.newBuilder().setName(unrelated.name).build()
        )
      }
    assertScopeDenial(deniedRead, "name")
    val deniedAdvance =
      assertFailsWith<StatusException> {
        fixture.advanceImpressionDeletion(
          AdvanceImpressionDeletionRequest.newBuilder()
            .setName(unrelated.name)
            .setEtag(unrelated.etag)
            .setTargetState(State.REJECTED)
            .build()
        )
      }
    assertScopeDenial(deniedAdvance, "name")
    assertThat(get(unrelated)).isEqualTo(unrelated)
    assertThat(fixture.createImpressionDeletion(submit("fixture")).state).isEqualTo(State.PREPARING)
  }

  private fun assertScopeDenial(error: StatusException, field: String) {
    assertThat(error.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
    val info = checkNotNull(error.errorInfo)
    assertThat(info.domain).isEqualTo(Errors.DOMAIN)
    assertThat(info.reason).isEqualTo(Errors.Reason.IMPRESSION_DELETION_PROVIDER_OUT_OF_SCOPE.name)
    assertThat(info.metadataMap).containsEntry(Errors.Metadata.FIELD_NAME.key, field)
  }

  @Test
  fun `concurrent submissions for one provider admit only one deletion`() =
    runBlocking<Unit> {
      val results =
        listOf("first", "second")
          .map { id -> async { runCatching { client.createImpressionDeletion(submit(id)) } } }
          .awaitAll()
      assertThat(results.count { it.isSuccess }).isEqualTo(1)
      assertThat(
          Status.fromThrowable(checkNotNull(results.single { it.isFailure }.exceptionOrNull())).code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(
          client.createImpressionDeletion(submit("another", parent = "dataProviders/other")).state
        )
        .isEqualTo(State.PREPARING)
    }

  @Test
  fun `rejecting before applying releases the slot and a stale attempt cannot touch the next request`() =
    runBlocking {
      val created = client.createImpressionDeletion(submit("first"))
      val rejected = advance(created, State.REJECTED)
      val next = client.createImpressionDeletion(submit("next"))

      assertThat(rejected.state).isEqualTo(State.REJECTED)
      assertThat(advance(created, State.REJECTED)).isEqualTo(rejected)
      val stale = assertFailsWith<StatusException> { advance(created, State.APPLYING) }
      assertThat(stale.status.code).isEqualTo(Status.Code.ABORTED)
      assertThat(get(next)).isEqualTo(next)
    }

  @Test
  fun `once applying the provider slot is released only by completion`() = runBlocking {
    val created = client.createImpressionDeletion(submit("first"))
    val early = assertFailsWith<StatusException> { advance(created, State.SUCCEEDED) }
    assertThat(early.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)

    val applying = advance(created, State.APPLYING)
    assertThat(advance(created, State.APPLYING)).isEqualTo(applying)
    val rejection = assertFailsWith<StatusException> { advance(applying, State.REJECTED) }
    assertThat(rejection.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    val blocked =
      assertFailsWith<StatusException> { client.createImpressionDeletion(submit("next")) }
    assertThat(blocked.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)

    val completed = advance(applying, State.SUCCEEDED)
    assertThat(get(completed).state).isEqualTo(State.SUCCEEDED)
    assertThat(client.createImpressionDeletion(submit("next")).state).isEqualTo(State.PREPARING)
  }

  @Test
  fun `publication is scoped to the active deletion and only apply can write`() = runBlocking {
    val journal =
      ImpressionScrubPublicationJournal(
        spannerDatabase.databaseClient,
        requireAcceptedDeletion = true,
      )
    val provider = PROVIDER.substringAfter('/')
    val operation = deletionPublicationOperationId(provider, "first")
    val publication =
      Publication(
        ObjectVersion("gs://raw/file.parquet", 1L),
        ObjectVersion("gs://stage/file.parquet", 2L),
        Raw,
      )

    suspend fun pending(op: String = operation): Failure =
      assertFailsWith<PublicationFailure> { journal.pending(provider, op, "etag") }.reason
    suspend fun prepare(): Failure =
      assertFailsWith<PublicationFailure> {
          journal.prepare(provider, operation, "etag", publication)
        }
        .reason

    assertThat(pending()).isEqualTo(Failure.DELETION_NOT_ACTIVE)
    val created = client.createImpressionDeletion(submit("first"))
    assertThat(pending()).isEqualTo(Failure.FENCE_NOT_READY)
    assertThat(pending(deletionPublicationOperationId(provider, "not-approved")))
      .isEqualTo(Failure.DELETION_NOT_ACTIVE)
    assertThat(prepare()).isEqualTo(Failure.DELETION_NOT_ACTIVE)

    val applying = advance(created, State.APPLYING)
    assertThat(prepare()).isEqualTo(Failure.FENCE_NOT_READY)
    advance(applying, State.SUCCEEDED)
    assertThat(pending()).isEqualTo(Failure.DELETION_NOT_ACTIVE)
    assertThat(prepare()).isEqualTo(Failure.DELETION_NOT_ACTIVE)
  }

  private suspend fun get(deletion: ImpressionDeletion): ImpressionDeletion =
    client.getImpressionDeletion(
      GetImpressionDeletionRequest.newBuilder().setName(deletion.name).build()
    )

  private suspend fun advance(deletion: ImpressionDeletion, state: State): ImpressionDeletion =
    client.advanceImpressionDeletion(
      AdvanceImpressionDeletionRequest.newBuilder()
        .setName(deletion.name)
        .setEtag(deletion.etag)
        .setTargetState(state)
        .build()
    )

  companion object {
    @get:ClassRule @JvmStatic val emulator = SpannerEmulatorRule()

    private const val PROVIDER = "dataProviders/edp"

    private fun submit(
      id: String,
      column: String = "account_id",
      parent: String = PROVIDER,
    ): CreateImpressionDeletionRequest =
      CreateImpressionDeletionRequest.newBuilder()
        .setParent(parent)
        .setImpressionDeletionId(id)
        .setImpressionDeletion(
          ImpressionDeletion.newBuilder()
            .setReferenceBucketColumn(column)
            .setArchivedFilesAction(ArchivedFilesAction.PURGE_ARCHIVED_FILES)
            .setInputFile(
              ImpressionDeletion.InputFile.newBuilder()
                .setUri("gs://staging/requests/test-edp/$id")
                .setGeneration(17)
                .setFormat(InputFormat.EDP_KMS)
            )
        )
        .build()
  }
}
