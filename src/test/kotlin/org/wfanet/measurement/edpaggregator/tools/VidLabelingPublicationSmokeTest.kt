// Copyright 2026 The Cross-Media Measurement Authors
// Licensed under the Apache License, Version 2.0.

package org.wfanet.measurement.edpaggregator.tools

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import com.google.protobuf.Struct
import com.google.protobuf.util.JsonFormat
import java.io.IOException
import java.io.PrintWriter
import java.io.StringWriter
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

class VidLabelingPublicationSmokeTest {
  private val allowedPrefix = "gs://test/rollout"
  private val prefix = "$allowedPrefix/publication"

  @Test
  fun mainUsesItsArgumentsAndPrintsTheSuccessfulSmokeResult() =
    runBlocking<Unit> {
      val backend = InMemoryStorageClient()
      backend.writeBlob("unrelated", flowOf(ByteString.copyFromUtf8("keep")))
      val requests = ConcurrentLinkedQueue<Pair<String, String>>()
      val output = StringWriter()
      val errors = StringWriter()
      val result =
        VidLabelingPublicationSmoke.main(
          arrayOf("--project=rollout-project", "--blob-prefix=$prefix"),
          allowedPrefix,
          storageClientFactory = { uri, project ->
            requests.add(uri to project)
            backend
          },
          out = PrintWriter(output, true),
          err = PrintWriter(errors, true),
        )

      assertThat(result).isEqualTo(0)
      assertThat(errors.toString()).isEmpty()
      val json =
        Struct.newBuilder().also { JsonFormat.parser().merge(output.toString(), it) }.build()
      assertThat(json.fieldsMap.getValue("status").stringValue).isEqualTo("PASS")
      assertThat(json.fieldsMap.getValue("decrypted_records").numberValue).isEqualTo(1.0)
      assertThat(json.fieldsMap.getValue("cleanup_complete").boolValue).isTrue()
      assertThat(requests.map { it.second }.distinct()).containsExactly("rollout-project")
      for ((uri, _) in requests) {
        assertThat(uri).startsWith("$prefix/")
      }
      assertThat(backend.listBlobs().toList().map { it.blobKey }).containsExactly("unrelated")
    }

  @Test
  fun unrelatedSelectedDataCannotPassSmoke() =
    runBlocking<Unit> {
      for (changeDestination in
        listOf<(String) -> String>(
          { "gs://test/unrelated" },
          { it.replace("gs://test/", "gs://outside-test/") },
        )) {
        val backend = InMemoryStorageClient()
        val client =
          object : ConditionalOperationStorageClient by backend {
            override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> =
              backend.listBlobs(prefix).map { blob ->
                if (!blob.blobKey.endsWith(".metadata.binpb")) blob
                else
                  object : StorageClient.Blob by blob {
                    override fun read(): Flow<ByteString> =
                      kotlinx.coroutines.flow.flow {
                        val details = BlobDetails.parseFrom(blob.read().flatten())
                        emit(
                          details
                            .toBuilder()
                            .setBlobUri(changeDestination(details.blobUri))
                            .build()
                            .toByteString()
                        )
                      }
                  }
              }
          }
        val failure =
          assertFailsWith<IllegalStateException> {
            VidLabelingPublicationSmokeRunner(allowedPrefix) { uri ->
                check(uri.startsWith("$prefix/")) { "Storage opened outside test area" }
                client
              }
              .run(prefix)
          }
        assertThat(failure)
          .hasMessageThat()
          .contains("Sidecar selected an unrelated/missing data object")
        assertThat(backend.listBlobs().toList()).isEmpty()
      }
    }

  @Test
  fun writeFailureCannotProducePassingSmoke() =
    runBlocking<Unit> {
      val backend = InMemoryStorageClient()
      val client =
        object : ConditionalOperationStorageClient by backend {
          override suspend fun writeBlobIfNotFound(
            blobKey: String,
            content: Flow<ByteString>,
          ): StorageClient.Blob {
            throw IOException("injected data write failure")
          }
        }
      assertFailsWith<IOException> {
        VidLabelingPublicationSmokeRunner(allowedPrefix) { client }.run(prefix)
      }
      assertThat(backend.listBlobs().toList()).isEmpty()
    }

  @Test
  fun cleanupFailureCannotReportSuccess() =
    runBlocking<Unit> {
      val backend = InMemoryStorageClient()
      val client =
        object : ConditionalOperationStorageClient by backend {
          override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> =
            backend.listBlobs(prefix).map { blob ->
              object : StorageClient.Blob by blob {
                override suspend fun delete() {
                  throw IOException("injected cleanup failure")
                }
              }
            }
        }
      assertFailsWith<IOException> {
        VidLabelingPublicationSmokeRunner(allowedPrefix) { client }.run(prefix)
      }
    }

  @Test
  fun mainRejectsUnapprovedDestinationsBeforeOpeningStorage() {
    val destinations =
      listOf(
        allowedPrefix to "gs://production/rollout/publication",
        allowedPrefix to "$allowedPrefix-other/publication",
        allowedPrefix to "$allowedPrefix/../publication",
        null to prefix,
      )
    for ((configuredPrefix, uri) in destinations) {
      val output = StringWriter()
      val errors = StringWriter()
      var opened = false
      val result =
        VidLabelingPublicationSmoke.main(
          arrayOf("--project=rollout-project", "--blob-prefix=$uri"),
          configuredPrefix,
          storageClientFactory = { _, _ ->
            opened = true
            InMemoryStorageClient()
          },
          out = PrintWriter(output, true),
          err = PrintWriter(errors, true),
        )

      assertThat(result).isNotEqualTo(0)
      assertThat(opened).isFalse()
      assertThat(output.toString()).isEmpty()
      assertThat(errors.toString()).contains("prefix")
    }
  }
}
