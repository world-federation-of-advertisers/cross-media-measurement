// Copyright 2021 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation

import com.google.cloud.Timestamp
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Mutation
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.util.Durations
import io.grpc.BindableService
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.grpc.testing.GrpcCleanupRule
import java.time.Clock
import java.time.Duration
import java.time.Instant
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.testing.TestClockWithNamedInstants
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.duchy.db.computation.ComputationProtocolStageDetails
import org.wfanet.measurement.duchy.db.computation.ComputationProtocolStages
import org.wfanet.measurement.duchy.db.computation.ComputationProtocolStagesEnumHelper
import org.wfanet.measurement.duchy.db.computation.ComputationTypes
import org.wfanet.measurement.duchy.db.computation.ComputationsDatabase
import org.wfanet.measurement.duchy.db.computation.ComputationsDatabaseReader
import org.wfanet.measurement.duchy.db.computation.ComputationsDatabaseTransactor
import org.wfanet.measurement.duchy.db.computation.TargetedClaim
import org.wfanet.measurement.duchy.db.computation.advanceComputationStage
import org.wfanet.measurement.duchy.db.computation.testing.FakeComputationsDatabase
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.duchy.service.internal.computations.ComputationsService
import org.wfanet.measurement.duchy.service.internal.testing.ComputationsServiceTest
import org.wfanet.measurement.duchy.storage.ComputationStore
import org.wfanet.measurement.duchy.storage.RequisitionStore
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.duchy.ClaimTrusTeeStageRequest
import org.wfanet.measurement.internal.duchy.ClaimWorkRequest
import org.wfanet.measurement.internal.duchy.ClaimWorkResponse
import org.wfanet.measurement.internal.duchy.ComputationDetails
import org.wfanet.measurement.internal.duchy.ComputationStage
import org.wfanet.measurement.internal.duchy.ComputationStageAttemptDetails
import org.wfanet.measurement.internal.duchy.ComputationStageDetails
import org.wfanet.measurement.internal.duchy.ComputationToken
import org.wfanet.measurement.internal.duchy.ComputationTypeEnum.ComputationType
import org.wfanet.measurement.internal.duchy.ComputationsGrpcKt.ComputationsCoroutineImplBase
import org.wfanet.measurement.internal.duchy.ComputationsGrpcKt.ComputationsCoroutineStub
import org.wfanet.measurement.internal.duchy.claimTrusTeeStageRequest
import org.wfanet.measurement.internal.duchy.computationDetails
import org.wfanet.measurement.internal.duchy.computationStage
import org.wfanet.measurement.internal.duchy.config.RoleInComputation
import org.wfanet.measurement.internal.duchy.copy
import org.wfanet.measurement.internal.duchy.createComputationRequest
import org.wfanet.measurement.internal.duchy.enqueueComputationRequest
import org.wfanet.measurement.internal.duchy.getComputationTokenRequest
import org.wfanet.measurement.internal.duchy.protocol.HonestMajorityShareShuffle
import org.wfanet.measurement.internal.duchy.protocol.TrusTee
import org.wfanet.measurement.internal.duchy.protocol.TrusTeeKt
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub

@RunWith(JUnit4::class)
class SpannerComputationsServiceTest : ComputationsServiceTest<ComputationsService>() {
  @get:Rule
  val spannerDatabase = SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.DUCHY_CHANGELOG_PATH)

  @get:Rule val grpcCleanup = GrpcCleanupRule()

  private val tempDirectory = TemporaryFolder()
  private lateinit var storageClient: FileSystemStorageClient
  private lateinit var computationStore: ComputationStore
  private lateinit var requisitionStore: RequisitionStore

  private val protocolStageEnumHelper = ComputationProtocolStages
  private val computationProtocolStageDetails = ComputationProtocolStageDetails
  val grpcTestServerRule = GrpcTestServerRule {
    storageClient = FileSystemStorageClient(tempDirectory.root)
    computationStore = ComputationStore(storageClient)
    requisitionStore = RequisitionStore(storageClient)
    addService(mockComputationLogEntriesService)
  }

  @get:Rule val ruleChain = chainRulesSequentially(tempDirectory, grpcTestServerRule)

  override fun newService(clock: Clock): ComputationsService = newService(clock) { it }

  private fun newService(
    clock: Clock,
    withReadBehavior: (ComputationsDatabase) -> ComputationsDatabase,
  ): ComputationsService {
    val computationsDatabaseReader =
      GcpSpannerComputationsDatabaseReader(spannerDatabase.databaseClient, protocolStageEnumHelper)
    val computationsDatabaseTransactor =
      GcpSpannerComputationsDatabaseTransactor(
        databaseClient = spannerDatabase.databaseClient,
        computationMutations =
          ComputationMutations(
            ComputationTypes,
            protocolStageEnumHelper,
            computationProtocolStageDetails,
          ),
        clock = clock,
        computationIdGenerator = IdGenerator.Default,
      )
    val systemComputationLogEntriesClient =
      ComputationLogEntriesCoroutineStub(grpcTestServerRule.channel)
    val computationsDatabase =
      object :
        ComputationsDatabase,
        ComputationsDatabaseReader by computationsDatabaseReader,
        ComputationsDatabaseTransactor<
          ComputationType,
          ComputationStage,
          ComputationStageDetails,
          ComputationDetails,
        > by computationsDatabaseTransactor,
        ComputationProtocolStagesEnumHelper<
          ComputationType,
          ComputationStage,
        > by protocolStageEnumHelper {}

    return ComputationsService(
      withReadBehavior(computationsDatabase),
      systemComputationLogEntriesClient,
      ComputationStore(storageClient),
      RequisitionStore(storageClient),
      DUCHY_ID,
      clock = clock,
    )
  }

  private fun newClient(service: BindableService): ComputationsCoroutineStub {
    val name = InProcessServerBuilder.generateName()
    grpcCleanup.register(
      InProcessServerBuilder.forName(name).directExecutor().addService(service).build().start()
    )
    val channel =
      grpcCleanup.register(InProcessChannelBuilder.forName(name).directExecutor().build())
    return ComputationsCoroutineStub(channel)
  }

  @Test
  fun `targeted claim never selects another computation or stage`() = runBlocking {
    val clock = TestClockWithNamedInstants(Instant.parse("2026-01-01T00:00:00Z"))
    val service = newClient(newService(clock))
    val unrelated = service.createComputation(newTrusTeeComputation("unrelated")).token
    clock.tickSeconds("target-created", 1)
    val target = service.createComputation(newTrusTeeComputation("target")).token
    val request = newClaim(target.globalComputationId)

    assertThat(service.claimTrusTeeStage(newClaim("missing")).hasToken()).isFalse()
    assertThat(
        service
          .claimTrusTeeStage(
            request.copy { stage = computationStage { trusTee = TrusTee.Stage.COMPUTING } }
          )
          .hasToken()
      )
      .isFalse()

    clock.tickSeconds("claim", 1)
    val claimed = service.claimTrusTeeStage(request).token

    assertThat(claimed.globalComputationId).isEqualTo(target.globalComputationId)
    assertThat(claimed.computationStage).isEqualTo(target.computationStage)
    assertThat(claimed.lockOwner).isEqualTo(request.owner)
    assertThat(claimed.attempt).isEqualTo(1)
    assertThat(claimed.version).isGreaterThan(target.version)
    val otherToken =
      service
        .getComputationToken(
          getComputationTokenRequest { globalComputationId = unrelated.globalComputationId }
        )
        .token
    assertThat(otherToken.attempt).isEqualTo(unrelated.attempt)
    assertThat(otherToken.lockOwner).isEmpty()
  }

  @Test
  fun `targeted claim accepts a row without a creation timestamp`() = runBlocking {
    val clock = TestClockWithNamedInstants(Instant.parse("2026-01-01T00:00:00Z"))
    val service = newClient(newService(clock))
    val target = service.createComputation(newTrusTeeComputation("no-creation-time")).token
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("Computations")
          .set("ComputationId")
          .to(target.localComputationId)
          .set("CreationTime")
          .to(null as Timestamp?)
          .build()
      )
    )
    val request = newClaim(target.globalComputationId)
    clock.tickSeconds("claim", 1)

    val claimed = service.claimTrusTeeStage(request).token

    assertThat(claimed.localComputationId).isEqualTo(target.localComputationId)
    assertThat(claimed.computationStage).isEqualTo(target.computationStage)
    assertThat(claimed.lockOwner).isEqualTo(request.owner)
    assertThat(claimed.attempt).isEqualTo(1)
  }

  @Test
  fun `targeted claim preserves a named computation of another protocol`() = runBlocking {
    val clock = TestClockWithNamedInstants(Instant.parse("2026-01-01T00:00:00Z"))
    val service = newClient(newService(clock))
    val other =
      service
        .createComputation(
          createComputationRequest {
            computationType = ComputationType.HONEST_MAJORITY_SHARE_SHUFFLE
            globalComputationId = "hmss"
            computationDetails = computationDetails {
              honestMajorityShareShuffle =
                HonestMajorityShareShuffle.ComputationDetails.getDefaultInstance()
            }
          }
        )
        .token
    assertThat(other.computationStage.honestMajorityShareShuffle.number)
      .isEqualTo(TrusTee.Stage.INITIALIZED.number)
    clock.tickSeconds("claim", 1)

    assertThat(service.claimTrusTeeStage(newClaim(other.globalComputationId)).hasToken()).isFalse()

    val unchanged =
      service
        .getComputationToken(
          getComputationTokenRequest { globalComputationId = other.globalComputationId }
        )
        .token
    assertThat(unchanged).isEqualTo(other)
  }

  @Test
  fun `targeted claim acquires the computing stage after initialization`() = runBlocking {
    val clock = TestClockWithNamedInstants(Instant.parse("2026-01-01T00:00:00Z"))
    val service = newClient(newService(clock))
    val created = service.createComputation(newTrusTeeComputation("target")).token
    val request = newClaim(created.globalComputationId)
    clock.tickSeconds("claim-initialized", 1)
    val initialized = service.claimTrusTeeStage(request).token
    clock.tickSeconds("wait", 1)
    val waiting =
      service.advanceComputationStage(
        initialized,
        stage = computationStage { trusTee = TrusTee.Stage.WAIT_TO_START },
      )
    val computingStage = computationStage { trusTee = TrusTee.Stage.COMPUTING }
    val computeRequest = request.copy { stage = computingStage }
    assertThat(service.claimTrusTeeStage(computeRequest).hasToken()).isFalse()
    clock.tickSeconds("computing", 1)
    service.advanceComputationStage(waiting, stage = computingStage)
    clock.tickSeconds("claim-computing", 1)

    val claimed = service.claimTrusTeeStage(computeRequest).token

    assertThat(claimed.localComputationId).isEqualTo(created.localComputationId)
    assertThat(claimed.computationStage).isEqualTo(computingStage)
    assertThat(claimed.lockOwner).isEqualTo(request.owner)
    assertThat(claimed.attempt).isEqualTo(1)
  }

  @Test
  fun `old endpoint rejects targeted claim without calling poller`() = runBlocking {
    val oldService =
      object : ComputationsCoroutineImplBase() {
        override suspend fun claimWork(request: ClaimWorkRequest): ClaimWorkResponse {
          error("Targeted claim must not fall back to ClaimWork")
        }
      }
    val service = newClient(oldService)

    val error = assertFailsWith<StatusException> { service.claimTrusTeeStage(newClaim("target")) }

    assertThat(error.status.code).isEqualTo(Status.Code.UNIMPLEMENTED)
  }

  @Test
  fun `targeted claim honors an active lock and delayed retry`() = runBlocking {
    val clock = TestClockWithNamedInstants(Instant.parse("2026-01-01T00:00:00Z"))
    val service = newClient(newService(clock))
    val created = service.createComputation(newTrusTeeComputation("target")).token
    clock.tickSeconds("claim", 1)
    val request = newClaim(created.globalComputationId)
    val first = service.claimTrusTeeStage(request).token
    val competitor = request.copy { owner = "competitor" }

    assertThat(service.claimTrusTeeStage(competitor).hasToken()).isFalse()
    clock.tickSeconds("enqueue", 1)
    service.enqueueComputation(
      enqueueComputationRequest {
        token = first
        delaySecond = 30
        expectedOwner = request.owner
      }
    )
    clock.tickSeconds("before-delay", 29)
    assertThat(service.claimTrusTeeStage(competitor).hasToken()).isFalse()
    clock.tickSeconds("delay-expired", 1)

    val second = service.claimTrusTeeStage(competitor).token

    assertThat(second.lockOwner).isEqualTo("competitor")
    assertThat(second.attempt).isEqualTo(first.attempt + 1)
  }

  @Test
  fun `only one targeted contender opens an attempt and an expired lock is reclaimable`() =
    runBlocking {
      val clock = TestClockWithNamedInstants(Instant.parse("2026-01-01T00:00:00Z"))
      val service = newClient(newService(clock))
      val created = service.createComputation(newTrusTeeComputation("target")).token
      clock.tickSeconds("claim", 1)
      val request = newClaim(created.globalComputationId)
      val start = CompletableDeferred<Unit>()
      val claims =
        listOf("first", "second").map { worker ->
          async(Dispatchers.Default) {
            start.await()
            service.claimTrusTeeStage(request.copy { owner = worker })
          }
        }
      start.complete(Unit)

      val first = claims.awaitAll().filter { it.hasToken() }.single().token
      assertThat(first.attempt).isEqualTo(1)
      clock.tickSeconds("lock-expired", request.lockDuration.seconds)

      val reclaimed = service.claimTrusTeeStage(request.copy { owner = "third" }).token
      assertThat(reclaimed.attempt).isEqualTo(2)
      assertThat(reclaimed.lockOwner).isEqualTo("third")
      val row =
        checkNotNull(
          spannerDatabase.databaseClient
            .singleUse()
            .readRow(
              "ComputationStageAttempts",
              Key.of(first.localComputationId, first.computationStage.trusTee.number.toLong(), 1L),
              listOf("EndTime", "Details"),
            )
        )
      assertThat(row.isNull("EndTime")).isFalse()
      val priorAttempt =
        ComputationStageAttemptDetails.parseFrom(row.getBytes("Details").toByteArray())
      assertThat(priorAttempt.reasonEnded)
        .isEqualTo(ComputationStageAttemptDetails.EndReason.LOCK_OVERWRITTEN)
    }

  @Test
  fun `targeted claim rejects invalid identities stages and lock durations`() = runBlocking {
    val service = newClient(newService(Clock.systemUTC()))
    val request = newClaim("target")
    val invalid =
      listOf(
        request.copy { clearGlobalComputationId() },
        request.copy { clearOwner() },
        request.copy { clearStage() },
        request.copy { stage = computationStage { trusTee = TrusTee.Stage.WAIT_TO_START } },
        request.copy { clearLockDuration() },
        request.copy {
          lockDuration = request.lockDuration.toBuilder().setNanos(1_000_000_000).build()
        },
        request.copy { lockDuration = Durations.fromSeconds(0) },
        request.copy { lockDuration = Durations.fromSeconds(-1) },
        request.copy { lockDuration = Durations.fromSeconds(3601) },
      )
    for (invalidRequest in invalid) {
      val error = assertFailsWith<StatusException> { service.claimTrusTeeStage(invalidRequest) }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }
  }

  @Test
  fun `targeted claim does not return a token changed after the claim transaction`() = runBlocking {
    val clock = TestClockWithNamedInstants(Instant.parse("2026-01-01T00:00:00Z"))
    var alterClaimedToken: (ComputationToken) -> ComputationToken? = { it }
    val service =
      newClient(
        newService(clock) { database ->
          object : ComputationsDatabase by database {
            override suspend fun readComputationToken(globalId: String): ComputationToken? {
              return database.readComputationToken(globalId)?.let { token ->
                if (token.lockOwner.isEmpty()) token else alterClaimedToken(token)
              }
            }
          }
        }
      )
    val staleSnapshots: List<(ComputationToken) -> ComputationToken?> =
      listOf(
        { null },
        { it.copy { localComputationId += 1 } },
        { it.copy { computationStage = computationStage { trusTee = TrusTee.Stage.COMPUTING } } },
        { it.copy { lockOwner = "other" } },
        { it.copy { attempt += 1 } },
      )
    for ((i, staleSnapshot) in staleSnapshots.withIndex()) {
      val id = "target-$i"
      val created = service.createComputation(newTrusTeeComputation(id)).token
      alterClaimedToken = staleSnapshot
      clock.tickSeconds(id, 1)

      assertThat(service.claimTrusTeeStage(newClaim(created.globalComputationId)).hasToken())
        .isFalse()
    }
  }

  @Test
  fun `targeted claim in fake matches the worker contract`() = runBlocking {
    val database = FakeComputationsDatabase()
    val stage = computationStage { trusTee = TrusTee.Stage.INITIALIZED }
    database.addComputation(1L, stage, ComputationDetails.getDefaultInstance())
    database.addComputation(2L, stage, ComputationDetails.getDefaultInstance())
    val protocol = ComputationType.TRUS_TEE
    val duration = Duration.ofMinutes(1)

    assertThat(database.claimTask("missing", protocol, stage, "owner", duration)).isNull()
    assertThat(database.claimTask("3", protocol, stage, "owner", duration)).isNull()
    assertThat(database.claimTask("2", ComputationType.TRUS_TEE_V2, stage, "owner", duration))
      .isNull()
    val wrongStage = computationStage { trusTee = TrusTee.Stage.COMPUTING }
    assertThat(database.claimTask("2", protocol, wrongStage, "owner", duration)).isNull()

    assertThat(database.claimTask("02", protocol, stage, "alias", duration)).isNull()
    assertThat(database.claimTask("2", protocol, stage, "owner", duration))
      .isEqualTo(TargetedClaim(2L, 1L))
    assertThat(database.claimTask("02", protocol, stage, "alias", duration)).isNull()
    assertThat(database.claimTask("2", protocol, stage, "new-owner", duration)).isNull()
    assertThat(database.readComputationToken("1")!!.lockOwner).isEmpty()
    val claimed = database.readComputationToken("2")!!
    assertThat(claimed.lockOwner).isEqualTo("owner")
    assertThat(claimed.attempt).isEqualTo(1)
  }

  private fun newTrusTeeComputation(id: String) = createComputationRequest {
    computationType = ComputationType.TRUS_TEE
    globalComputationId = id
    computationDetails = computationDetails {
      trusTee = TrusTeeKt.computationDetails { role = RoleInComputation.AGGREGATOR }
    }
  }

  private fun newClaim(id: String): ClaimTrusTeeStageRequest = claimTrusTeeStageRequest {
    globalComputationId = id
    stage = computationStage { trusTee = TrusTee.Stage.INITIALIZED }
    owner = "worker"
    lockDuration = Durations.fromSeconds(60)
  }

  companion object {
    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()
  }
}
