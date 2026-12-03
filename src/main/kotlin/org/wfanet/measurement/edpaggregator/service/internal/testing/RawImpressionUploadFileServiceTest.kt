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

package org.wfanet.measurement.edpaggregator.service.internal.testing

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Timestamp
import com.google.rpc.errorInfo
import com.google.type.Date
import com.google.type.date
import com.google.type.interval
import io.grpc.Status
import io.grpc.StatusRuntimeException
import java.time.Instant
import java.util.UUID
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.edpaggregator.service.internal.Errors
import org.wfanet.measurement.internal.edpaggregator.BatchCreateRawImpressionUploadFilesResponse
import org.wfanet.measurement.internal.edpaggregator.BatchDeleteRawImpressionUploadFilesResponse
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadFilesRequestKt
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadFilesResponse
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadFile
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.batchCreateRawImpressionUploadFilesRequest
import org.wfanet.measurement.internal.edpaggregator.batchDeleteRawImpressionUploadFilesRequest
import org.wfanet.measurement.internal.edpaggregator.createRawImpressionUploadFileRequest
import org.wfanet.measurement.internal.edpaggregator.deleteRawImpressionUploadFileRequest
import org.wfanet.measurement.internal.edpaggregator.getRawImpressionUploadFileRequest
import org.wfanet.measurement.internal.edpaggregator.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUploadFile

@RunWith(JUnit4::class)
abstract class RawImpressionUploadFileServiceTest {
  private lateinit var fileService: RawImpressionUploadFileServiceCoroutineImplBase

  protected abstract fun newFileService(): RawImpressionUploadFileServiceCoroutineImplBase

  /** Creates a parent [RawImpressionUpload] and returns its resource ID. */
  protected abstract suspend fun createUpload(
    dataProviderResourceId: String = DATA_PROVIDER_RESOURCE_ID
  ): String

  protected abstract suspend fun setUploadManifestState(
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
    registrationComplete: Boolean,
    state: RawImpressionUploadState,
  )

  @Before
  fun initService() {
    fileService = newFileService()
  }

  private suspend fun createFile(
    uploadResourceId: String,
    blobUri: String = BLOB_URI,
    blobGeneration: Long = BLOB_GENERATION,
    requestId: String = UUID.randomUUID().toString(),
    eventDate: Date = EVENT_DATE,
  ): RawImpressionUploadFile {
    return fileService.createRawImpressionUploadFile(
      createRawImpressionUploadFileRequest {
        rawImpressionUploadFile = rawImpressionUploadFile {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadResourceId
          this.blobUri = blobUri
          this.blobGeneration = blobGeneration
          this.eventDate = eventDate
        }
        this.requestId = requestId
      }
    )
  }

  @Test
  fun `createRawImpressionUploadFile creates a file`() = runBlocking {
    val uploadId: String = createUpload()
    val startTime: Instant = Instant.now()

    val file: RawImpressionUploadFile =
      createFile(uploadId, requestId = UUID.randomUUID().toString())

    assertThat(file.dataProviderResourceId).isEqualTo(DATA_PROVIDER_RESOURCE_ID)
    assertThat(file.rawImpressionUploadResourceId).isEqualTo(uploadId)
    assertThat(file.fileResourceId).isNotEmpty()
    assertThat(file.blobUri).isEqualTo(BLOB_URI)
    assertThat(file.blobGeneration).isEqualTo(BLOB_GENERATION)
    assertThat(file.eventDate).isEqualTo(EVENT_DATE)
    assertThat(file.createTime.toInstant()).isGreaterThan(startTime)
    assertThat(file.updateTime).isEqualTo(file.createTime)
  }

  @Test
  fun `createRawImpressionUploadFile is idempotent with same request_id`() = runBlocking {
    val uploadId: String = createUpload()
    val requestId: String = UUID.randomUUID().toString()

    val file1: RawImpressionUploadFile = createFile(uploadId, requestId = requestId)
    val file2: RawImpressionUploadFile = createFile(uploadId, requestId = requestId)

    assertThat(file2).isEqualTo(file1)
  }

  @Test
  fun `createRawImpressionUploadFile rejects new file after registration completes`() =
    runBlocking {
      val uploadId = createUpload()
      val requestId = UUID.randomUUID().toString()
      val existing = createFile(uploadId, requestId = requestId)
      setUploadManifestState(
        DATA_PROVIDER_RESOURCE_ID,
        uploadId,
        registrationComplete = true,
        state = RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED,
      )

      assertThat(createFile(uploadId, requestId = requestId)).isEqualTo(existing)
      val exception =
        assertFailsWith<StatusRuntimeException> {
          createFile(uploadId, blobUri = "gs://bucket/new-file")
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    }

  @Test
  fun `batchCreateRawImpressionUploadFiles rejects quarantined manifest`() = runBlocking {
    val uploadId = createUpload()
    setUploadManifestState(
      DATA_PROVIDER_RESOURCE_ID,
      uploadId,
      registrationComplete = false,
      state = RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CORRECTION_REQUIRED,
    )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        fileService.batchCreateRawImpressionUploadFiles(
          batchCreateRawImpressionUploadFilesRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            requests += createRawImpressionUploadFileRequest {
              rawImpressionUploadFile = rawImpressionUploadFile {
                blobUri = BLOB_URI
                blobGeneration = BLOB_GENERATION
                eventDate = EVENT_DATE
              }
              requestId = UUID.randomUUID().toString()
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
  }

  @Test
  fun `createRawImpressionUploadFile rejects request_id reused with different generation`() =
    runBlocking {
      val uploadId = createUpload()
      val requestId = UUID.randomUUID().toString()
      createFile(uploadId, blobGeneration = 1L, requestId = requestId)

      val exception =
        assertFailsWith<StatusRuntimeException> {
          createFile(uploadId, blobGeneration = 2L, requestId = requestId)
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
    }

  @Test
  fun `createRawImpressionUploadFile throws ALREADY_EXISTS for duplicate blob_uri`() = runBlocking {
    val uploadId: String = createUpload()
    createFile(uploadId, requestId = UUID.randomUUID().toString())
    val exception: StatusRuntimeException =
      assertFailsWith<StatusRuntimeException> {
        createFile(uploadId, requestId = UUID.randomUUID().toString())
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS.name
        }
      )
  }

  @Test
  fun `createRawImpressionUploadFile allows blob_uri reuse across uploads`() = runBlocking {
    val firstUploadId = createUpload()
    val secondUploadId = createUpload()

    val first = createFile(firstUploadId)
    val second = createFile(secondUploadId)

    assertThat(second.blobUri).isEqualTo(first.blobUri)
    assertThat(second.blobGeneration).isEqualTo(first.blobGeneration)
    assertThat(second.rawImpressionUploadResourceId).isEqualTo(secondUploadId)
  }

  @Test
  fun `createRawImpressionUploadFile throws NOT_FOUND when upload not found`() = runBlocking {
    val exception: StatusRuntimeException =
      assertFailsWith<StatusRuntimeException> { createFile("nonexistent-upload") }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND.name
          metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] = DATA_PROVIDER_RESOURCE_ID
          metadata[Errors.Metadata.RAW_IMPRESSION_UPLOAD_RESOURCE_ID.key] = "nonexistent-upload"
        }
      )
  }

  @Test
  fun `createRawImpressionUploadFile throws INVALID_ARGUMENT if data_provider_resource_id not set`() =
    runBlocking {
      val uploadId: String = createUpload()

      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          fileService.createRawImpressionUploadFile(
            createRawImpressionUploadFileRequest {
              rawImpressionUploadFile = rawImpressionUploadFile {
                rawImpressionUploadResourceId = uploadId
                blobUri = BLOB_URI
                blobGeneration = BLOB_GENERATION
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "raw_impression_upload_file.data_provider_resource_id"
          }
        )
    }

  @Test
  fun `createRawImpressionUploadFile throws INVALID_ARGUMENT if raw_impression_upload_resource_id not set`() =
    runBlocking {
      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          fileService.createRawImpressionUploadFile(
            createRawImpressionUploadFileRequest {
              rawImpressionUploadFile = rawImpressionUploadFile {
                dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
                blobUri = BLOB_URI
                blobGeneration = BLOB_GENERATION
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "raw_impression_upload_file.raw_impression_upload_resource_id"
          }
        )
    }

  @Test
  fun `createRawImpressionUploadFile throws INVALID_ARGUMENT if blob_uri not set`() = runBlocking {
    val uploadId: String = createUpload()

    val exception: StatusRuntimeException =
      assertFailsWith<StatusRuntimeException> {
        fileService.createRawImpressionUploadFile(
          createRawImpressionUploadFileRequest {
            rawImpressionUploadFile = rawImpressionUploadFile {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              rawImpressionUploadResourceId = uploadId
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "raw_impression_upload_file.blob_uri"
        }
      )
  }

  @Test
  fun `createRawImpressionUploadFile throws INVALID_ARGUMENT if blob_generation not set`(): Unit =
    runBlocking {
      val uploadId: String = createUpload()
      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          fileService.createRawImpressionUploadFile(
            createRawImpressionUploadFileRequest {
              rawImpressionUploadFile = rawImpressionUploadFile {
                dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
                rawImpressionUploadResourceId = uploadId
                blobUri = BLOB_URI
                eventDate = EVENT_DATE
              }
              requestId = UUID.randomUUID().toString()
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "raw_impression_upload_file.blob_generation"
          }
        )
    }

  @Test
  fun `createRawImpressionUploadFile throws INVALID_ARGUMENT if event_date not set`() =
    runBlocking {
      val uploadId: String = createUpload()

      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          fileService.createRawImpressionUploadFile(
            createRawImpressionUploadFileRequest {
              rawImpressionUploadFile = rawImpressionUploadFile {
                dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
                rawImpressionUploadResourceId = uploadId
                blobUri = BLOB_URI
                blobGeneration = BLOB_GENERATION
              }
              requestId = UUID.randomUUID().toString()
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "raw_impression_upload_file.event_date"
          }
        )
    }

  @Test
  fun `createRawImpressionUploadFile throws INVALID_ARGUMENT for malformed request_id`() =
    runBlocking {
      val uploadId: String = createUpload()

      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          createFile(uploadId, requestId = "not-a-valid-uuid")
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "request_id"
          }
        )
    }

  @Test
  fun `createRawImpressionUploadFile throws INVALID_ARGUMENT if request_id not set`() =
    runBlocking {
      val uploadId: String = createUpload()

      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> { createFile(uploadId, requestId = "") }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "request_id"
          }
        )
    }

  @Test
  fun `batchCreateRawImpressionUploadFiles throws INVALID_ARGUMENT if request_id not set`() =
    runBlocking {
      val uploadId: String = createUpload()

      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          fileService.batchCreateRawImpressionUploadFiles(
            batchCreateRawImpressionUploadFilesRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              rawImpressionUploadResourceId = uploadId
              requests += createRawImpressionUploadFileRequest {
                rawImpressionUploadFile = rawImpressionUploadFile {
                  blobUri = BLOB_URI
                  blobGeneration = BLOB_GENERATION
                  eventDate = EVENT_DATE
                }
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "requests.0.request_id"
          }
        )
    }

  @Test
  fun `batchCreateRawImpressionUploadFiles throws INVALID_ARGUMENT if event_date not set`() =
    runBlocking {
      val uploadId: String = createUpload()

      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          fileService.batchCreateRawImpressionUploadFiles(
            batchCreateRawImpressionUploadFilesRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              rawImpressionUploadResourceId = uploadId
              requests += createRawImpressionUploadFileRequest {
                rawImpressionUploadFile = rawImpressionUploadFile {
                  blobUri = BLOB_URI
                  blobGeneration = BLOB_GENERATION
                }
                requestId = UUID.randomUUID().toString()
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "requests.0.raw_impression_upload_file.event_date"
          }
        )
    }

  @Test
  fun `batchCreateRawImpressionUploadFiles creates multiple files`() = runBlocking {
    val uploadId: String = createUpload()

    val response: BatchCreateRawImpressionUploadFilesResponse =
      fileService.batchCreateRawImpressionUploadFiles(
        batchCreateRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          requests += createRawImpressionUploadFileRequest {
            rawImpressionUploadFile = rawImpressionUploadFile {
              blobUri = "gs://bucket/file1"
              blobGeneration = BLOB_GENERATION
              eventDate = EVENT_DATE
            }
            requestId = UUID.randomUUID().toString()
          }
          requests += createRawImpressionUploadFileRequest {
            rawImpressionUploadFile = rawImpressionUploadFile {
              blobUri = "gs://bucket/file2"
              blobGeneration = BLOB_GENERATION
              eventDate = EVENT_DATE
            }
            requestId = UUID.randomUUID().toString()
          }
        }
      )

    assertThat(response.rawImpressionUploadFilesList).hasSize(2)
  }

  @Test
  fun `batchCreateRawImpressionUploadFiles returns empty response for empty requests`() =
    runBlocking {
      val response: BatchCreateRawImpressionUploadFilesResponse =
        fileService.batchCreateRawImpressionUploadFiles(
          batchCreateRawImpressionUploadFilesRequest {}
        )

      assertThat(response.rawImpressionUploadFilesList).isEmpty()
    }

  @Test
  fun `batchCreateRawImpressionUploadFiles throws INVALID_ARGUMENT for duplicate request_id`() =
    runBlocking {
      val uploadId: String = createUpload()
      val requestId: String = UUID.randomUUID().toString()

      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          fileService.batchCreateRawImpressionUploadFiles(
            batchCreateRawImpressionUploadFilesRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              rawImpressionUploadResourceId = uploadId
              requests += createRawImpressionUploadFileRequest {
                rawImpressionUploadFile = rawImpressionUploadFile {
                  blobUri = "gs://bucket/file1"
                  blobGeneration = BLOB_GENERATION
                  eventDate = EVENT_DATE
                }
                this.requestId = requestId
              }
              requests += createRawImpressionUploadFileRequest {
                rawImpressionUploadFile = rawImpressionUploadFile {
                  blobUri = "gs://bucket/file2"
                  blobGeneration = BLOB_GENERATION
                  eventDate = EVENT_DATE
                }
                this.requestId = requestId
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "requests.1.request_id"
          }
        )
    }

  @Test
  fun `batchCreateRawImpressionUploadFiles is idempotent with same request_id`() = runBlocking {
    val uploadId: String = createUpload()
    val requestId: String = UUID.randomUUID().toString()

    val createdFile: RawImpressionUploadFile = createFile(uploadId, requestId = requestId)

    val response: BatchCreateRawImpressionUploadFilesResponse =
      fileService.batchCreateRawImpressionUploadFiles(
        batchCreateRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          requests += createRawImpressionUploadFileRequest {
            rawImpressionUploadFile = rawImpressionUploadFile {
              blobUri = BLOB_URI
              blobGeneration = BLOB_GENERATION
              eventDate = EVENT_DATE
            }
            this.requestId = requestId
          }
        }
      )

    assertThat(response.rawImpressionUploadFilesList).hasSize(1)
    assertThat(response.rawImpressionUploadFilesList.first().fileResourceId)
      .isEqualTo(createdFile.fileResourceId)
  }

  @Test
  fun `batchCreateRawImpressionUploadFiles rejects request_id reused with different generation`() =
    runBlocking {
      val uploadId = createUpload()
      val requestId = UUID.randomUUID().toString()
      createFile(uploadId, blobGeneration = 1L, requestId = requestId)

      val exception =
        assertFailsWith<StatusRuntimeException> {
          fileService.batchCreateRawImpressionUploadFiles(
            batchCreateRawImpressionUploadFilesRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              rawImpressionUploadResourceId = uploadId
              requests += createRawImpressionUploadFileRequest {
                rawImpressionUploadFile = rawImpressionUploadFile {
                  blobUri = BLOB_URI
                  blobGeneration = 2L
                  eventDate = EVENT_DATE
                }
                this.requestId = requestId
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
    }

  @Test
  fun `batchCreateRawImpressionUploadFiles is partially idempotent with mixed request_ids`() =
    runBlocking {
      val uploadId: String = createUpload()
      val existingRequestId: String = UUID.randomUUID().toString()
      val existingFile: RawImpressionUploadFile =
        createFile(uploadId, blobUri = "gs://bucket/existing", requestId = existingRequestId)

      val response: BatchCreateRawImpressionUploadFilesResponse =
        fileService.batchCreateRawImpressionUploadFiles(
          batchCreateRawImpressionUploadFilesRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            // Reuses an existing request_id: should return the previously created file.
            requests += createRawImpressionUploadFileRequest {
              rawImpressionUploadFile = rawImpressionUploadFile {
                blobUri = "gs://bucket/existing"
                blobGeneration = BLOB_GENERATION
                eventDate = EVENT_DATE
              }
              this.requestId = existingRequestId
            }
            // New request_id: should create a new file.
            requests += createRawImpressionUploadFileRequest {
              rawImpressionUploadFile = rawImpressionUploadFile {
                blobUri = "gs://bucket/new"
                blobGeneration = BLOB_GENERATION
                eventDate = EVENT_DATE
              }
              this.requestId = UUID.randomUUID().toString()
            }
          }
        )

      assertThat(response.rawImpressionUploadFilesList).hasSize(2)
      assertThat(response.rawImpressionUploadFilesList[0]).isEqualTo(existingFile)
      assertThat(response.rawImpressionUploadFilesList[1].fileResourceId)
        .isNotEqualTo(existingFile.fileResourceId)
      assertThat(response.rawImpressionUploadFilesList[1].blobUri).isEqualTo("gs://bucket/new")
    }

  @Test
  fun `batchCreateRawImpressionUploadFiles throws INVALID_ARGUMENT for data_provider mismatch`() =
    runBlocking {
      val uploadId: String = createUpload()

      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          fileService.batchCreateRawImpressionUploadFiles(
            batchCreateRawImpressionUploadFilesRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              rawImpressionUploadResourceId = uploadId
              requests += createRawImpressionUploadFileRequest {
                rawImpressionUploadFile = rawImpressionUploadFile {
                  dataProviderResourceId = "different-provider"
                  blobUri = BLOB_URI
                  blobGeneration = BLOB_GENERATION
                }
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.DATA_PROVIDER_MISMATCH.name
            metadata[Errors.Metadata.EXPECTED_DATA_PROVIDER_RESOURCE_ID.key] =
              DATA_PROVIDER_RESOURCE_ID
            metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] = "different-provider"
          }
        )
    }

  @Test
  fun `batchCreateRawImpressionUploadFiles throws NOT_FOUND when upload not found`() = runBlocking {
    val exception: StatusRuntimeException =
      assertFailsWith<StatusRuntimeException> {
        fileService.batchCreateRawImpressionUploadFiles(
          batchCreateRawImpressionUploadFilesRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = "nonexistent-upload"
            requests += createRawImpressionUploadFileRequest {
              rawImpressionUploadFile = rawImpressionUploadFile {
                blobUri = BLOB_URI
                blobGeneration = BLOB_GENERATION
                eventDate = EVENT_DATE
              }
              requestId = UUID.randomUUID().toString()
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
  }

  @Test
  fun `getRawImpressionUploadFile returns a file`() = runBlocking {
    val uploadId: String = createUpload()
    val created: RawImpressionUploadFile = createFile(uploadId)

    val file: RawImpressionUploadFile =
      fileService.getRawImpressionUploadFile(
        getRawImpressionUploadFileRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          fileResourceId = created.fileResourceId
        }
      )

    assertThat(file).isEqualTo(created)
  }

  @Test
  fun `getRawImpressionUploadFile throws NOT_FOUND when file not found`() = runBlocking {
    val uploadId: String = createUpload()

    val exception: StatusRuntimeException =
      assertFailsWith<StatusRuntimeException> {
        fileService.getRawImpressionUploadFile(
          getRawImpressionUploadFileRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            fileResourceId = "nonexistent-file"
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND.name
          metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] = DATA_PROVIDER_RESOURCE_ID
          metadata[Errors.Metadata.RAW_IMPRESSION_UPLOAD_RESOURCE_ID.key] = uploadId
          metadata[Errors.Metadata.FILE_RESOURCE_ID.key] = "nonexistent-file"
        }
      )
  }

  @Test
  fun `listRawImpressionUploadFiles returns files in an upload`() = runBlocking {
    val uploadId: String = createUpload()
    createFile(uploadId, blobUri = "gs://bucket/file1")
    createFile(uploadId, blobUri = "gs://bucket/file2")

    val response: ListRawImpressionUploadFilesResponse =
      fileService.listRawImpressionUploadFiles(
        listRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
        }
      )

    assertThat(response.rawImpressionUploadFilesList).hasSize(2)
  }

  @Test
  fun `listRawImpressionUploadFiles returns files across all uploads`() = runBlocking {
    val uploadA: String = createUpload()
    val uploadB: String = createUpload()
    createFile(uploadA, blobUri = "gs://bucket/a")
    createFile(uploadB, blobUri = "gs://bucket/b")

    val response: ListRawImpressionUploadFilesResponse =
      fileService.listRawImpressionUploadFiles(
        listRawImpressionUploadFilesRequest { dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID }
      )

    assertThat(response.rawImpressionUploadFilesList).hasSize(2)
  }

  @Test
  fun `listRawImpressionUploadFiles respects page size`() = runBlocking {
    val uploadId: String = createUpload()
    for (i in 1..3) {
      createFile(uploadId, blobUri = "gs://bucket/file$i")
    }

    val response: ListRawImpressionUploadFilesResponse =
      fileService.listRawImpressionUploadFiles(
        listRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          pageSize = 2
        }
      )

    assertThat(response.rawImpressionUploadFilesList).hasSize(2)
    assertThat(response.hasNextPageToken()).isTrue()
  }

  @Test
  fun `listRawImpressionUploadFiles returns remaining files using page token`() = runBlocking {
    val uploadId: String = createUpload()
    for (i in 1..3) {
      createFile(uploadId, blobUri = "gs://bucket/file-$i")
    }

    val firstPage: ListRawImpressionUploadFilesResponse =
      fileService.listRawImpressionUploadFiles(
        listRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          pageSize = 2
        }
      )

    assertThat(firstPage.rawImpressionUploadFilesList).hasSize(2)
    assertThat(firstPage.hasNextPageToken()).isTrue()
    assertThat(firstPage.nextPageToken.after.fileResourceId)
      .isEqualTo(firstPage.rawImpressionUploadFilesList.last().fileResourceId)
    assertThat(firstPage.nextPageToken.after.rawImpressionUploadResourceId).isEqualTo(uploadId)
    assertThat(firstPage.nextPageToken.after.hasCreateTime()).isTrue()
    assertThat(firstPage.nextPageToken.after.createTime)
      .isEqualTo(firstPage.rawImpressionUploadFilesList.last().createTime)

    val secondPage: ListRawImpressionUploadFilesResponse =
      fileService.listRawImpressionUploadFiles(
        listRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          pageSize = 2
          pageToken = firstPage.nextPageToken
        }
      )

    assertThat(secondPage.rawImpressionUploadFilesList).hasSize(1)
    assertThat(secondPage.hasNextPageToken()).isFalse()
  }

  @Test
  fun `provider-wide cursor seeks through same-commit files and past deleted cursor`() =
    runBlocking {
      val uploadId = createUpload()
      val files =
        fileService
          .batchCreateRawImpressionUploadFiles(
            batchCreateRawImpressionUploadFilesRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              rawImpressionUploadResourceId = uploadId
              for (i in 1..3) {
                requests += createRawImpressionUploadFileRequest {
                  rawImpressionUploadFile = rawImpressionUploadFile {
                    blobUri = "gs://bucket/same-commit-$i"
                    blobGeneration = BLOB_GENERATION
                    eventDate = EVENT_DATE
                  }
                  requestId = UUID.randomUUID().toString()
                }
              }
            }
          )
          .rawImpressionUploadFilesList
      assertThat(files.map { it.createTime }.toSet()).hasSize(1)
      val later = createFile(createUpload(), blobUri = "gs://bucket/later")

      val first =
        fileService.listRawImpressionUploadFiles(
          listRawImpressionUploadFilesRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            pageSize = 1
          }
        )
      val cursorFile = first.rawImpressionUploadFilesList.single()
      assertThat(first.nextPageToken.indexedOrder).isTrue()
      fileService.deleteRawImpressionUploadFile(
        deleteRawImpressionUploadFileRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          fileResourceId = cursorFile.fileResourceId
        }
      )
      val remaining =
        fileService.listRawImpressionUploadFiles(
          listRawImpressionUploadFilesRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            pageSize = 3
            pageToken = first.nextPageToken
          }
        )
      assertThat(remaining.hasNextPageToken()).isFalse()
      assertThat(remaining.rawImpressionUploadFilesList.map { it.fileResourceId })
        .containsExactlyElementsIn(
          (files + later).map { it.fileResourceId } - cursorFile.fileResourceId
        )
      assertThat(remaining.rawImpressionUploadFilesList.last()).isEqualTo(later)
    }

  @Test
  fun `listRawImpressionUploadFiles excludes deleted files by default`() = runBlocking {
    val uploadId: String = createUpload()
    val file1: RawImpressionUploadFile = createFile(uploadId, blobUri = "gs://bucket/file1")
    val file2: RawImpressionUploadFile = createFile(uploadId, blobUri = "gs://bucket/file2")

    fileService.deleteRawImpressionUploadFile(
      deleteRawImpressionUploadFileRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        rawImpressionUploadResourceId = uploadId
        fileResourceId = file1.fileResourceId
      }
    )

    val response: ListRawImpressionUploadFilesResponse =
      fileService.listRawImpressionUploadFiles(
        listRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
        }
      )

    assertThat(response.rawImpressionUploadFilesList).hasSize(1)
    assertThat(response.rawImpressionUploadFilesList.first().fileResourceId)
      .isEqualTo(file2.fileResourceId)
  }

  @Test
  fun `listRawImpressionUploadFiles includes deleted files when showDeleted is true`() =
    runBlocking {
      val uploadId: String = createUpload()
      val file1: RawImpressionUploadFile = createFile(uploadId, blobUri = "gs://bucket/file-1")
      createFile(uploadId, blobUri = "gs://bucket/file-2")

      fileService.deleteRawImpressionUploadFile(
        deleteRawImpressionUploadFileRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          fileResourceId = file1.fileResourceId
        }
      )

      val response: ListRawImpressionUploadFilesResponse =
        fileService.listRawImpressionUploadFiles(
          listRawImpressionUploadFilesRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            showDeleted = true
          }
        )

      assertThat(response.rawImpressionUploadFilesList).hasSize(2)
    }

  @Test
  fun `listRawImpressionUploadFiles filters by blob_uri_in`() = runBlocking {
    val uploadId: String = createUpload()
    createFile(uploadId, blobUri = "gs://bucket/file1")
    createFile(uploadId, blobUri = "gs://bucket/file2")

    val response: ListRawImpressionUploadFilesResponse =
      fileService.listRawImpressionUploadFiles(
        listRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          filter = ListRawImpressionUploadFilesRequestKt.filter { blobUriIn += "gs://bucket/file1" }
        }
      )

    assertThat(response.rawImpressionUploadFilesList).hasSize(1)
    assertThat(response.rawImpressionUploadFilesList.first().blobUri).isEqualTo("gs://bucket/file1")
  }

  @Test
  fun `listRawImpressionUploadFiles filters by create_time_in end_time`() = runBlocking {
    val uploadId: String = createUpload()
    createFile(uploadId, blobUri = "gs://bucket/file1")
    createFile(uploadId, blobUri = "gs://bucket/file2")

    val response: ListRawImpressionUploadFilesResponse =
      fileService.listRawImpressionUploadFiles(
        listRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          filter =
            ListRawImpressionUploadFilesRequestKt.filter {
              createTimeIn = interval { endTime = FAR_FUTURE }
            }
        }
      )

    assertThat(response.rawImpressionUploadFilesList).hasSize(2)
  }

  @Test
  fun `listRawImpressionUploadFiles filters by create_time_in start_time`() = runBlocking {
    val uploadId: String = createUpload()
    createFile(uploadId, blobUri = "gs://bucket/file1")
    createFile(uploadId, blobUri = "gs://bucket/file2")

    val response: ListRawImpressionUploadFilesResponse =
      fileService.listRawImpressionUploadFiles(
        listRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          filter =
            ListRawImpressionUploadFilesRequestKt.filter {
              createTimeIn = interval { startTime = FAR_FUTURE }
            }
        }
      )

    assertThat(response.rawImpressionUploadFilesList).isEmpty()
  }

  @Test
  fun `deleteRawImpressionUploadFile soft deletes a file`() = runBlocking {
    val uploadId: String = createUpload()
    val created: RawImpressionUploadFile = createFile(uploadId)

    val deletedFile: RawImpressionUploadFile =
      fileService.deleteRawImpressionUploadFile(
        deleteRawImpressionUploadFileRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          fileResourceId = created.fileResourceId
        }
      )

    assertThat(deletedFile.hasDeleteTime()).isTrue()
    assertThat(deletedFile.updateTime).isEqualTo(deletedFile.deleteTime)
  }

  @Test
  fun `deleteRawImpressionUploadFile rejects completed manifest`() = runBlocking {
    val uploadId = createUpload()
    val created = createFile(uploadId)
    setUploadManifestState(
      DATA_PROVIDER_RESOURCE_ID,
      uploadId,
      registrationComplete = true,
      state = RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED,
    )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        fileService.deleteRawImpressionUploadFile(
          deleteRawImpressionUploadFileRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            fileResourceId = created.fileResourceId
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
  }

  @Test
  fun `deleteRawImpressionUploadFile throws NOT_FOUND when file not found`() = runBlocking {
    val uploadId: String = createUpload()

    val exception: StatusRuntimeException =
      assertFailsWith<StatusRuntimeException> {
        fileService.deleteRawImpressionUploadFile(
          deleteRawImpressionUploadFileRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            fileResourceId = "nonexistent-file"
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
  }

  @Test
  fun `deleteRawImpressionUploadFile throws NOT_FOUND when file already deleted`() = runBlocking {
    val uploadId: String = createUpload()
    val created: RawImpressionUploadFile = createFile(uploadId)

    fileService.deleteRawImpressionUploadFile(
      deleteRawImpressionUploadFileRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        rawImpressionUploadResourceId = uploadId
        fileResourceId = created.fileResourceId
      }
    )

    val exception: StatusRuntimeException =
      assertFailsWith<StatusRuntimeException> {
        fileService.deleteRawImpressionUploadFile(
          deleteRawImpressionUploadFileRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            fileResourceId = created.fileResourceId
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
  }

  @Test
  fun `batchDeleteRawImpressionUploadFiles deletes multiple files`() = runBlocking {
    val uploadId: String = createUpload()
    val file1: RawImpressionUploadFile = createFile(uploadId, blobUri = "gs://bucket/file1")
    val file2: RawImpressionUploadFile = createFile(uploadId, blobUri = "gs://bucket/file2")

    val response: BatchDeleteRawImpressionUploadFilesResponse =
      fileService.batchDeleteRawImpressionUploadFiles(
        batchDeleteRawImpressionUploadFilesRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          rawImpressionUploadResourceId = uploadId
          requests += deleteRawImpressionUploadFileRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            fileResourceId = file1.fileResourceId
          }
          requests += deleteRawImpressionUploadFileRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            fileResourceId = file2.fileResourceId
          }
        }
      )

    assertThat(response.rawImpressionUploadFilesList).hasSize(2)
    response.rawImpressionUploadFilesList.forEach { assertThat(it.hasDeleteTime()).isTrue() }
  }

  @Test
  fun `batchDeleteRawImpressionUploadFiles rejects quarantined manifest`() = runBlocking {
    val uploadId = createUpload()
    val created = createFile(uploadId)
    setUploadManifestState(
      DATA_PROVIDER_RESOURCE_ID,
      uploadId,
      registrationComplete = false,
      state = RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CORRECTION_REQUIRED,
    )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        fileService.batchDeleteRawImpressionUploadFiles(
          batchDeleteRawImpressionUploadFilesRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            requests += deleteRawImpressionUploadFileRequest {
              fileResourceId = created.fileResourceId
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
  }

  @Test
  fun `batchDeleteRawImpressionUploadFiles returns empty response for empty requests`() =
    runBlocking {
      val response: BatchDeleteRawImpressionUploadFilesResponse =
        fileService.batchDeleteRawImpressionUploadFiles(
          batchDeleteRawImpressionUploadFilesRequest {}
        )

      assertThat(response.rawImpressionUploadFilesList).isEmpty()
    }

  @Test
  fun `batchDeleteRawImpressionUploadFiles throws NOT_FOUND when file not found`() = runBlocking {
    val uploadId: String = createUpload()

    val exception: StatusRuntimeException =
      assertFailsWith<StatusRuntimeException> {
        fileService.batchDeleteRawImpressionUploadFiles(
          batchDeleteRawImpressionUploadFilesRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            rawImpressionUploadResourceId = uploadId
            requests += deleteRawImpressionUploadFileRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              rawImpressionUploadResourceId = uploadId
              fileResourceId = "nonexistent-file"
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
  }

  @Test
  fun `batchDeleteRawImpressionUploadFiles throws INVALID_ARGUMENT for duplicate file_resource_id`() =
    runBlocking {
      val uploadId: String = createUpload()
      val created: RawImpressionUploadFile = createFile(uploadId)

      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          fileService.batchDeleteRawImpressionUploadFiles(
            batchDeleteRawImpressionUploadFilesRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              rawImpressionUploadResourceId = uploadId
              requests += deleteRawImpressionUploadFileRequest {
                dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
                rawImpressionUploadResourceId = uploadId
                fileResourceId = created.fileResourceId
              }
              requests += deleteRawImpressionUploadFileRequest {
                dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
                rawImpressionUploadResourceId = uploadId
                fileResourceId = created.fileResourceId
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `batchDeleteRawImpressionUploadFiles throws INVALID_ARGUMENT for upload mismatch`() =
    runBlocking {
      val uploadId: String = createUpload()
      val created: RawImpressionUploadFile = createFile(uploadId)

      val exception: StatusRuntimeException =
        assertFailsWith<StatusRuntimeException> {
          fileService.batchDeleteRawImpressionUploadFiles(
            batchDeleteRawImpressionUploadFilesRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              rawImpressionUploadResourceId = uploadId
              requests += deleteRawImpressionUploadFileRequest {
                dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
                rawImpressionUploadResourceId = "different-upload"
                fileResourceId = created.fileResourceId
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  companion object {
    private const val DATA_PROVIDER_RESOURCE_ID = "data-provider-1"
    private const val BLOB_URI = "gs://bucket/path/to/file"
    private const val BLOB_GENERATION = 1234L
    private val EVENT_DATE: Date = date {
      year = 2026
      month = 6
      day = 1
    }
    private val FAR_FUTURE: Timestamp = Timestamp.newBuilder().setSeconds(4102444800L).build()
  }
}
