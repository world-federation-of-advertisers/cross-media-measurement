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

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Message
import com.google.protobuf.Parser
import com.google.protobuf.Timestamp
import io.grpc.CallOptions
import io.grpc.Channel
import io.grpc.ClientCall
import io.grpc.MethodDescriptor
import kotlin.test.assertFailsWith
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertThrows
import org.junit.Test
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.impressionScrubParams
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.teesdk.BaseTeeApplication.WorkItemExecutionContext

class ImpressionScrubAppTest {
  @Test
  fun `bucket work reads the staged generation and only stages Parquet`() = runBlocking {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\r\n001\r\n\"a,b\"\r\n001\r\n"
    app(fake).execute(request("bucket", InputFormat.PLAINTEXT), attemptNumber = 2)

    assertThat(fake.reads.single().idFile).isEqualTo(idFile)
    assertThat(fake.reads.single().inputFormat).isEqualTo(InputFormat.PLAINTEXT)
    assertThat(fake.parquet.single()).containsExactly("001", "a,b")
    assertThat(fake.catalogOperations).containsExactly("open", "list", "publish", "purge").inOrder()
  }

  @Test
  fun `attempts with no new matches still sweep retired versions`() = runBlocking {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\n3\n"
    fake.replacement = null
    app(fake).execute(request("bucket", InputFormat.PLAINTEXT), attemptNumber = 2)

    assertThat(fake.catalogOperations).containsExactly("open", "list", "purge").inOrder()
  }

  @Test
  fun `protected event ID column is rejected before reading impressions`() {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\n001\n"
    assertThrows(IllegalArgumentException::class.java) {
      runBlocking {
        app(fake).execute(request("event_id", InputFormat.PLAINTEXT), attemptNumber = 2)
      }
    }
    assertThat(fake.catalogOperations).containsExactly("open")
    assertThat(fake.parquet).isEmpty()
  }

  @Test
  fun `malformed reference bucket CSV do not reach catalog or error messages`() {
    for (value in listOf("private,value", "\"unclosed-private-value", "private\"value")) {
      val fake = FakeStorage()
      fake.csv = "reference_bucket\n" + value
      val error =
        assertThrows(IllegalArgumentException::class.java) {
          runBlocking {
            app(fake).execute(request("bucket", InputFormat.PLAINTEXT), attemptNumber = 2)
          }
        }
      assertThat(error.message).doesNotContain(value)
      assertThat(fake.catalogOperations).isEmpty()
    }
  }

  @Test
  fun `a recoverable retired version prevents successful completion`() {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\n3\n"
    fake.recoverable = 1L
    val error =
      assertThrows(IllegalStateException::class.java) {
        runBlocking {
          app(fake).execute(request("bucket", InputFormat.PLAINTEXT), attemptNumber = 2)
        }
      }
    assertThat(error).hasMessageThat().contains("Purge pending")
    assertThat(fake.catalogOperations).containsExactly("open", "list", "publish", "purge").inOrder()
  }

  @Test
  fun `a failed publication cannot trigger the purge`() {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\n3\n"
    fake.failPublish = true
    assertThrows(IllegalStateException::class.java) {
      runBlocking { app(fake).execute(request("bucket", InputFormat.PLAINTEXT), attemptNumber = 2) }
    }
    assertThat(fake.catalogOperations).containsExactly("open", "list", "publish").inOrder()
  }

  @Test
  fun `work item parameters alone cannot start deletion`() = runBlocking {
    val fake = FakeStorage()
    assertFailsWith<IllegalStateException> {
      app(fake).runWork(request("bucket", InputFormat.PLAINTEXT).workItemParams)
    }
    assertThat(fake.reads).isEmpty()
    assertThat(fake.catalogOperations).isEmpty()
  }

  private class FakeStorage :
    ImpressionScrubCatalog, ImpressionScrubCatalog.Session, ImpressionScrubFiles {
    override val eventIdColumns = setOf("event_id")
    val catalogOperations = mutableListOf<String>()
    val reads = mutableListOf<ImpressionScrubRequest>()
    val parquet = mutableListOf<Set<String>>()
    var csv = ""
    var replacement: ScrubObjectVersion? = ScrubObjectVersion("gs://test/staged-impressions", 10)
    var recoverable = 0L
    var failPublish = false

    override suspend fun withScope(
      request: ImpressionScrubRequest,
      attempt: ImpressionScrubAttempt,
      block: suspend (ImpressionScrubCatalog.Session) -> Unit,
    ) {
      catalogOperations += "open"
      block(this)
    }

    override fun activeFiles(): Flow<ScrubObjectVersion> {
      catalogOperations += "list"
      return listOf(source).asFlow()
    }

    override suspend fun publish(original: ScrubObjectVersion, replacement: ScrubObjectVersion) {
      catalogOperations += "publish"
      assertThat(original).isEqualTo(source)
      assertThat(replacement).isEqualTo(this.replacement)
      check(!failPublish)
    }

    override suspend fun purgeRetiredVersions(): Long {
      catalogOperations += "purge"
      return recoverable
    }

    override suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray {
      reads += request
      return csv.toByteArray()
    }

    override suspend fun stageParquet(
      original: ScrubObjectVersion,
      scope: ImpressionScrubScope.ReferenceBuckets,
      buckets: Set<String>,
    ): ScrubObjectVersion? {
      assertThat(original).isEqualTo(source)
      assertThat(scope.column).isEqualTo("bucket")
      parquet += buckets
      return replacement
    }
  }

  companion object {
    private const val PROVIDER = "dataProviders/edp"
    private val idFile = ScrubObjectVersion("gs://test/manifest", 42)
    private val source = ScrubObjectVersion("gs://test/impressions", 9)
    private val queue =
      object : QueueSubscriber {
        override fun <T : Message> subscribe(
          subscriptionId: String,
          parser: Parser<T>,
        ): ReceiveChannel<QueueSubscriber.QueueMessage<T>> = error("Tests submit work directly")

        override fun close() {}
      }
    private val channel =
      object : Channel() {
        override fun authority(): String = "test"

        override fun <ReqT, RespT> newCall(
          descriptor: MethodDescriptor<ReqT, RespT>,
          options: CallOptions,
        ): ClientCall<ReqT, RespT> = error("Tests submit work directly")
      }

    private fun request(column: String, format: InputFormat) =
      ImpressionScrubWorkItems.createRequest(
          "test-work",
          impressionScrubParams {
            dataProvider = PROVIDER
            inputFormat = format
            referenceBucketColumn = column
          },
          idFile,
          Timestamp.newBuilder().setSeconds(1).build(),
        )
        .workItem

    private fun app(storage: FakeStorage) =
      ImpressionScrubApp(
        "test-sub",
        queue,
        WorkItemsCoroutineStub(channel),
        WorkItemAttemptsCoroutineStub(channel),
        storage,
        storage,
      )
  }
}

private suspend fun ImpressionScrubApp.execute(item: WorkItem, attemptNumber: Int = 1) =
  runWorkForAttempt(
    item.workItemParams,
    WorkItemExecutionContext(item.name, item.queue, attemptNumber),
  )
