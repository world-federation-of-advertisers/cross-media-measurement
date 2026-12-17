/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.service.internal.testing

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.timestamp
import com.google.rpc.errorInfo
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
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.edpaggregator.service.internal.Errors
import org.wfanet.measurement.internal.edpaggregator.BatchCreateImpressionMetadataResponse
import org.wfanet.measurement.internal.edpaggregator.ComputeModelLineBoundsResponse
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadata
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataState as State
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataView
import org.wfanet.measurement.internal.edpaggregator.ListImpressionMetadataPageToken
import org.wfanet.measurement.internal.edpaggregator.ListImpressionMetadataPageTokenKt
import org.wfanet.measurement.internal.edpaggregator.ListImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.ListImpressionMetadataRequestKt
import org.wfanet.measurement.internal.edpaggregator.ListImpressionMetadataResponse
import org.wfanet.measurement.internal.edpaggregator.batchCreateImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.batchCreateImpressionMetadataResponse
import org.wfanet.measurement.internal.edpaggregator.batchDeleteImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.batchDeleteImpressionMetadataResponse
import org.wfanet.measurement.internal.edpaggregator.batchUndeleteImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.batchUpdateImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.computeModelLineBoundsRequest
import org.wfanet.measurement.internal.edpaggregator.computeModelLineBoundsResponse
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.createImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.deleteImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.entityKey
import org.wfanet.measurement.internal.edpaggregator.getImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.impressionMetadata
import org.wfanet.measurement.internal.edpaggregator.listImpressionMetadataPageToken
import org.wfanet.measurement.internal.edpaggregator.listImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.listImpressionMetadataResponse
import org.wfanet.measurement.internal.edpaggregator.undeleteImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.updateImpressionMetadataRequest

@RunWith(JUnit4::class)
abstract class ImpressionMetadataServiceTest {
  private lateinit var service: ImpressionMetadataServiceCoroutineImplBase

  protected abstract fun newService(
    idGenerator: IdGenerator = IdGenerator.Default
  ): ImpressionMetadataServiceCoroutineImplBase

  @Before
  fun initService() {
    service = newService()
  }

  @Test
  fun `getImpressionMetadata returns an impression metadata`() = runBlocking {
    val startTime = Instant.now()
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA
      }
    )

    val impressionMetadata =
      service.getImpressionMetadata(
        getImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
        }
      )

    assertThat(impressionMetadata)
      .ignoringFields(
        ImpressionMetadata.CREATE_TIME_FIELD_NUMBER,
        ImpressionMetadata.UPDATE_TIME_FIELD_NUMBER,
        ImpressionMetadata.ETAG_FIELD_NUMBER,
      )
      .isEqualTo(IMPRESSION_METADATA.copy { state = State.IMPRESSION_METADATA_STATE_ACTIVE })
    assertThat(impressionMetadata.createTime.toInstant()).isGreaterThan(startTime)
    assertThat(impressionMetadata.updateTime).isEqualTo(impressionMetadata.createTime)
    assertThat(impressionMetadata.etag).isNotEmpty()
  }

  @Test
  fun `getImpressionMetadata throws NOT_FOUND when ImpressionMetadata not found`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.getImpressionMetadata(
          getImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.IMPRESSION_METADATA_NOT_FOUND.name
          metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] = DATA_PROVIDER_RESOURCE_ID
          metadata[Errors.Metadata.IMPRESSION_METADATA_RESOURCE_ID.key] =
            IMPRESSION_METADATA_RESOURCE_ID
        }
      )
  }

  @Test
  fun `getImpressionMetadata throws INVALID_ARGUMENT if dataProviderResourceId not set`() =
    runBlocking {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.getImpressionMetadata(
            getImpressionMetadataRequest {
              impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "data_provider_resource_id"
          }
        )
    }

  @Test
  fun `getImpressionMetadata throws INVALID_ARGUMENT if impressionMetadataResourceId not set`() =
    runBlocking {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.getImpressionMetadata(
            getImpressionMetadataRequest { dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "impression_metadata_resource_id"
          }
        )
    }

  @Test
  fun `create impression metadata without request_id returns created impression metadata`() =
    runBlocking {
      val startTime = Instant.now()

      val impressionMetadata =
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA
          }
        )

      assertThat(impressionMetadata)
        .comparingExpectedFieldsOnly()
        .isEqualTo(IMPRESSION_METADATA.copy { State.IMPRESSION_METADATA_STATE_ACTIVE })
      assertThat(impressionMetadata.createTime.toInstant()).isGreaterThan(startTime)
      assertThat(impressionMetadata.updateTime).isEqualTo(impressionMetadata.createTime)
      assertThat(impressionMetadata.etag).isNotEmpty()
    }

  @Test
  fun `create impression metadata with request_id returns created impression metadata`() =
    runBlocking {
      val startTime = Instant.now()

      val impressionMetadata =
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA
            requestId = CREATE_REQUEST_ID
          }
        )

      assertThat(impressionMetadata)
        .comparingExpectedFieldsOnly()
        .isEqualTo(IMPRESSION_METADATA.copy { State.IMPRESSION_METADATA_STATE_ACTIVE })
      assertThat(impressionMetadata.createTime.toInstant()).isGreaterThan(startTime)
      assertThat(impressionMetadata.updateTime).isEqualTo(impressionMetadata.createTime)
      assertThat(impressionMetadata.etag).isNotEmpty()
    }

  @Test
  fun `create impression metadata with existing request_id returns existing impression metadata`() =
    runBlocking {
      val request = createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA
        requestId = CREATE_REQUEST_ID
      }

      val impressionMetadata = service.createImpressionMetadata(request)

      val impressionMetadata2 = service.createImpressionMetadata(request)

      assertThat(impressionMetadata2).isEqualTo(impressionMetadata)
    }

  @Test
  fun `multiple createImpressionMetadata return multiple impression metadata`() = runBlocking {
    val impressionMetadata1 =
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata =
            IMPRESSION_METADATA.copy {
              cmmsModelLine = MODEL_LINE_1
              clearImpressionMetadataResourceId()
              blobUri = "blobs/1"
            }
        }
      )

    val impressionMetadata2 =
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata =
            IMPRESSION_METADATA.copy {
              cmmsModelLine = MODEL_LINE_1
              clearImpressionMetadataResourceId()
              blobUri = "blobs/2"
            }
        }
      )

    assertThat(impressionMetadata1.impressionMetadataResourceId)
      .isNotEqualTo(impressionMetadata2.impressionMetadataResourceId)
  }

  @Test
  fun `createImpressionMetadata throws INVALID_ARGUMENT if request id is malformed`() =
    runBlocking {
      val request = createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA
        requestId = "invalid-request-id"
      }

      val exception =
        assertFailsWith<StatusRuntimeException> { service.createImpressionMetadata(request) }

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
  fun `createImpressionMetadata throws INVALID_ARGUMENT if impressionMetadata is not set`() =
    runBlocking {
      val request = createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        requestId = CREATE_REQUEST_ID
      }

      val exception =
        assertFailsWith<StatusRuntimeException> { service.createImpressionMetadata(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "impression_metadata"
          }
        )
    }

  @Test
  fun `createImpressionMetadata throws INVALID_ARGUMENT if dataProviderId not set`() = runBlocking {
    val request = createImpressionMetadataRequest {
      synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
      impressionMetadata = IMPRESSION_METADATA.copy { clearDataProviderResourceId() }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> { service.createImpressionMetadata(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "impression_metadata.data_provider_resource_id"
        }
      )
  }

  @Test
  fun `createImpressionMetadata throws INVALID_ARGUMENT if blobUri not set`() = runBlocking {
    val request = createImpressionMetadataRequest {
      synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
      impressionMetadata = IMPRESSION_METADATA.copy { clearBlobUri() }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> { service.createImpressionMetadata(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "impression_metadata.blob_uri"
        }
      )
  }

  @Test
  fun `createImpressionMetadata throws ALREADY_EXISTS if blobUri already exists`() = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata =
          IMPRESSION_METADATA.copy {
            cmmsModelLine =
              "modelProviders/model-provider-1/modelSuites/model-suite-1/modelLines/model-line-1"
          }
      }
    )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata =
              IMPRESSION_METADATA.copy {
                // same blobUri
                cmmsModelLine =
                  "modelProviders/model-provider-1/modelSuites/model-suite-1/modelLines/model-line-1"
              }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS.name
          metadata[Errors.Metadata.BLOB_URI.key] = IMPRESSION_METADATA.blobUri
        }
      )
  }

  @Test
  fun `createImpressionMetadata throws INVALID_ARGUMENT if blobTypeUrl not set`() = runBlocking {
    val request = createImpressionMetadataRequest {
      synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
      impressionMetadata = IMPRESSION_METADATA.copy { clearBlobTypeUrl() }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> { service.createImpressionMetadata(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "impression_metadata.blob_type_url"
        }
      )
  }

  @Test
  fun `createImpressionMetadata throws INVALID_ARGUMENT if neither eventGroupReferenceId nor entity_keys set`() =
    runBlocking {
      val request = createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata =
          IMPRESSION_METADATA.copy {
            clearEventGroupReferenceId()
            entityKeys.clear()
          }
      }

      val exception =
        assertFailsWith<StatusRuntimeException> { service.createImpressionMetadata(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "impression_metadata.event_group_reference_id or entity_keys"
          }
        )
    }

  @Test
  fun `createImpressionMetadata succeeds with entity_keys and no eventGroupReferenceId`() =
    runBlocking {
      val response =
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata =
              IMPRESSION_METADATA.copy {
                clearEventGroupReferenceId()
                entityKeys += ENTITY_KEY_AD_1
                entityKeys += ENTITY_KEY_CAMPAIGN_1
              }
          }
        )

      assertThat(response.eventGroupReferenceId).isEmpty()
      assertThat(response.entityKeysList)
        .containsExactly(ENTITY_KEY_AD_1, ENTITY_KEY_CAMPAIGN_1)
        .inOrder()
    }

  @Test
  fun `createImpressionMetadata throws INVALID_ARGUMENT if cmmsModelLine not set`() = runBlocking {
    val request = createImpressionMetadataRequest {
      synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
      impressionMetadata = IMPRESSION_METADATA.copy { clearCmmsModelLine() }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> { service.createImpressionMetadata(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "impression_metadata.cmms_model_line"
        }
      )
  }

  @Test
  fun `createImpressionMetadata throws INVALID_ARGUMENT if interval not set`() = runBlocking {
    val request = createImpressionMetadataRequest {
      synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
      impressionMetadata = IMPRESSION_METADATA.copy { clearInterval() }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> { service.createImpressionMetadata(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "impression_metadata.interval"
        }
      )
  }

  @Test
  fun `batchCreateImpressionMetadata returns created ImpressionMetadata`() = runBlocking {
    val request1 = createImpressionMetadataRequest {
      synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
      impressionMetadata = IMPRESSION_METADATA
      requestId = UUID.randomUUID().toString()
    }
    val request2 = createImpressionMetadataRequest {
      synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
      impressionMetadata = IMPRESSION_METADATA_2
      requestId = UUID.randomUUID().toString()
    }

    val response =
      service.batchCreateImpressionMetadata(
        batchCreateImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          requests += request1
          requests += request2
        }
      )

    assertThat(response)
      .comparingExpectedFieldsOnly()
      .isEqualTo(
        batchCreateImpressionMetadataResponse {
          impressionMetadata += request1.impressionMetadata
          impressionMetadata += request2.impressionMetadata
        }
      )
    assertThat(response.impressionMetadataList.all { it.hasCreateTime() }).isTrue()
  }

  @Test
  fun `batchCreateImpressionMetadata without subrequests returns default response`() = runBlocking {
    val response =
      service.batchCreateImpressionMetadata(
        batchCreateImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        }
      )

    assertThat(response)
      .comparingExpectedFieldsOnly()
      .isEqualTo(BatchCreateImpressionMetadataResponse.getDefaultInstance())
  }

  @Test
  fun `batchCreateImpressionMetadata rejects more than 100 records`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            repeat(101) { requests += createImpressionMetadataRequest {} }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.status.description).contains("must contain at most 100 entries")
  }

  @Test
  fun `batchCreateImpressionMetadata rejects an unsafe entity-key mutation weight`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            requests += createImpressionMetadataRequest {
              this.synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata =
                IMPRESSION_METADATA.copy {
                  entityKeys +=
                    (0 until 7_001).map { index ->
                      entityKey {
                        entityType = "campaign"
                        entityId = "campaign-$index"
                      }
                    }
                }
              requestId = UUID.randomUUID().toString()
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.RESOURCE_EXHAUSTED)
    assertThat(exception.status.description).contains("maximum supported weight is 7000")
  }

  @Test
  fun `batchCreateImpressionMetadata is idempotent and creates new items in same request`() =
    runBlocking {
      val idempotentRequest = createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA
        requestId = UUID.randomUUID().toString()
      }
      val initialResponse =
        service.batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            requests += idempotentRequest
          }
        )

      assertThat(initialResponse)
        .comparingExpectedFieldsOnly()
        .isEqualTo(
          batchCreateImpressionMetadataResponse {
            impressionMetadata += idempotentRequest.impressionMetadata
          }
        )

      val existingImpressionMetadata = initialResponse.impressionMetadataList.single()

      val newRequest = createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_2
        requestId = UUID.randomUUID().toString()
      }
      val secondResponse =
        service.batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            requests += idempotentRequest // Idempotent request
            requests += newRequest // New request
          }
        )

      assertThat(secondResponse)
        .comparingExpectedFieldsOnly()
        .isEqualTo(
          batchCreateImpressionMetadataResponse {
            impressionMetadata += IMPRESSION_METADATA
            impressionMetadata += newRequest.impressionMetadata
          }
        )

      val newImpressionMetadata = secondResponse.impressionMetadataList[1]
      assertThat(newImpressionMetadata.updateTime.toInstant())
        .isGreaterThan(existingImpressionMetadata.updateTime.toInstant())
    }

  @Test
  fun `batchCreateImpressionMetadata throws ALREADY_EXISTS for existing blobUri`() = runBlocking {
    val duplicateBlobUri = "duplicate-blob-uri"
    service.batchCreateImpressionMetadata(
      batchCreateImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        requests += createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA.copy { blobUri = duplicateBlobUri }
          requestId = UUID.randomUUID().toString()
        }
      }
    )

    val conflictingRequest = createImpressionMetadataRequest {
      synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
      impressionMetadata = IMPRESSION_METADATA_2.copy { blobUri = duplicateBlobUri }
      requestId = UUID.randomUUID().toString()
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            requests += conflictingRequest
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS.name
          metadata[Errors.Metadata.BLOB_URI.key] = duplicateBlobUri
        }
      )
  }

  @Test
  fun `batchCreateImpressionMetadata throws INVALID_ARGUMENT for inconsistent DataProviderId`() =
    runBlocking {
      val request = createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA.copy { dataProviderResourceId = "different-dp" }
        requestId = UUID.randomUUID().toString()
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchCreateImpressionMetadata(
            batchCreateImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID // Mismatch with request inside
              requests += request
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)

      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.DATA_PROVIDER_MISMATCH.name
            metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] = "different-dp"
            metadata[Errors.Metadata.EXPECTED_DATA_PROVIDER_RESOURCE_ID.key] =
              IMPRESSION_METADATA.dataProviderResourceId
          }
        )
    }

  @Test
  fun `batchCreateImpressionMetadata throws INVALID_ARGUMENT for duplicate blob uri in the batch requests`() =
    runBlocking {
      val request = createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA
        requestId = UUID.randomUUID().toString()
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchCreateImpressionMetadata(
            batchCreateImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              requests += request
              requests += request.copy { requestId = UUID.randomUUID().toString() }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)

      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "requests.1.impression_metadata.blob_uri"
          }
        )
    }

  @Test
  fun `batchCreateImpressionMetadata throws INVALID_ARGUMENT for duplicate request id in the batch requests`() =
    runBlocking {
      val requestId = UUID.randomUUID().toString()
      val request1 = createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA
        this.requestId = requestId
      }

      val request2 = createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_2
        this.requestId = requestId
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchCreateImpressionMetadata(
            batchCreateImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              requests += request1
              requests += request2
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
  fun `batchUpdateImpressionMetadata updates entity_keys on existing entry`() = runBlocking {
    // Create initial entry without entity_keys.
    val createResponse =
      service.batchCreateImpressionMetadata(
        batchCreateImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          requests += createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA
            requestId = CREATE_REQUEST_ID
          }
        }
      )
    val createdResourceId =
      createResponse.impressionMetadataList.single().impressionMetadataResourceId

    // Update with entity_keys via batchUpdate.
    val updateRequestId = UUID.randomUUID().toString()
    val response =
      service.batchUpdateImpressionMetadata(
        batchUpdateImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          requests += updateImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata =
              IMPRESSION_METADATA.copy {
                impressionMetadataResourceId = createdResourceId
                entityKeys += ENTITY_KEY_AD_1
                entityKeys += ENTITY_KEY_CAMPAIGN_1
              }
            requestId = updateRequestId
          }
        }
      )

    assertThat(response.impressionMetadataList).hasSize(1)
    val updated = response.impressionMetadataList.single()
    assertThat(updated.entityKeysList).containsExactly(ENTITY_KEY_AD_1, ENTITY_KEY_CAMPAIGN_1)
    assertThat(updated.blobUri).isEqualTo(BLOB_URI)
    assertThat(updated.eventGroupReferenceId).isEqualTo(EVENT_GROUP_REFERENCE_ID)
  }

  @Test
  fun `batchUpdateImpressionMetadata rejects an unsafe replacement entity-key mutation weight`() =
    runBlocking {
      val created =
        service
          .batchCreateImpressionMetadata(
            batchCreateImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              requests += createImpressionMetadataRequest {
                this.synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA.copy { entityKeys += ENTITY_KEY_AD_1 }
                requestId = UUID.randomUUID().toString()
              }
            }
          )
          .impressionMetadataList
          .single()

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchUpdateImpressionMetadata(
            batchUpdateImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              requests += updateImpressionMetadataRequest {
                this.synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata =
                  IMPRESSION_METADATA.copy {
                    impressionMetadataResourceId = created.impressionMetadataResourceId
                    entityKeys +=
                      (0 until 7_000).map { index ->
                        entityKey {
                          entityType = "campaign"
                          entityId = "campaign-$index"
                        }
                      }
                  }
                requestId = UUID.randomUUID().toString()
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.RESOURCE_EXHAUSTED)
      assertThat(exception.status.description).contains("maximum supported weight is 7000")
    }

  @Test
  fun `batchUpdateImpressionMetadata rejects more than 100 records`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.batchUpdateImpressionMetadata(
          batchUpdateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            repeat(101) { requests += updateImpressionMetadataRequest {} }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.status.description).contains("must contain at most 100 entries")
  }

  @Test
  fun `batchUpdateImpressionMetadata is idempotent with same requestId`() = runBlocking {
    // Create entry first.
    val createResponse =
      service.batchCreateImpressionMetadata(
        batchCreateImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          requests += createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA
            requestId = UUID.randomUUID().toString()
          }
        }
      )
    val createdResourceId =
      createResponse.impressionMetadataList.single().impressionMetadataResourceId

    val updateRequestId = UUID.randomUUID().toString()

    val firstResponse =
      service.batchUpdateImpressionMetadata(
        batchUpdateImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          requests += updateImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata =
              IMPRESSION_METADATA.copy { impressionMetadataResourceId = createdResourceId }
            this.requestId = updateRequestId
          }
        }
      )

    val secondResponse =
      service.batchUpdateImpressionMetadata(
        batchUpdateImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          requests += updateImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata =
              IMPRESSION_METADATA.copy { impressionMetadataResourceId = createdResourceId }
            this.requestId = updateRequestId
          }
        }
      )

    assertThat(firstResponse.impressionMetadataList.single().impressionMetadataResourceId)
      .isEqualTo(secondResponse.impressionMetadataList.single().impressionMetadataResourceId)
  }

  @Test
  fun `batchUpdateImpressionMetadata updates model_line and interval on existing entry`() =
    runBlocking {
      val createResponse =
        service.batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA
              requestId = CREATE_REQUEST_ID
            }
          }
        )
      val createdResourceId =
        createResponse.impressionMetadataList.single().impressionMetadataResourceId

      val newModelLine = MODEL_LINE_2
      val newInterval = interval {
        startTime = timestamp { seconds = 999 }
        endTime = timestamp { seconds = 1999 }
      }
      val updateRequestId = UUID.randomUUID().toString()
      val response =
        service.batchUpdateImpressionMetadata(
          batchUpdateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            requests += updateImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata =
                IMPRESSION_METADATA.copy {
                  impressionMetadataResourceId = createdResourceId
                  cmmsModelLine = newModelLine
                  this.interval = newInterval
                }
              requestId = updateRequestId
            }
          }
        )

      assertThat(response.impressionMetadataList).hasSize(1)
      val updated = response.impressionMetadataList.single()
      assertThat(updated.cmmsModelLine).isEqualTo(newModelLine)
      assertThat(updated.interval).isEqualTo(newInterval)
      assertThat(updated.blobUri).isEqualTo(BLOB_URI)
    }

  @Test
  fun `batchUpdateImpressionMetadata throws NOT_FOUND for non-existent resource`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.batchUpdateImpressionMetadata(
          batchUpdateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            requests += updateImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata =
                IMPRESSION_METADATA.copy {
                  impressionMetadataResourceId = "nonexistent-resource-id"
                }
              requestId = UUID.randomUUID().toString()
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
  }

  @Test
  fun `listImpressionMetadata filters by blob_uris`() = runBlocking {
    // Create two entries with different blob URIs
    service.batchCreateImpressionMetadata(
      batchCreateImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        requests += createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA_2
          requestId = UUID.randomUUID().toString()
        }
        requests += createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA_3
          requestId = UUID.randomUUID().toString()
        }
      }
    )

    // List with filter for only one blob URI
    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          filter =
            ListImpressionMetadataRequestKt.filter { blobUris += IMPRESSION_METADATA_2.blobUri }
        }
      )

    assertThat(response.impressionMetadataList).hasSize(1)
    assertThat(response.impressionMetadataList.single().blobUri)
      .isEqualTo(IMPRESSION_METADATA_2.blobUri)
  }

  @Test
  fun `deleteImpressionMetadata soft deletes and returns updated ImpressionMetadata`() =
    runBlocking {
      val created =
        service
          .batchCreateImpressionMetadata(
            batchCreateImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              requests += createImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA
              }
            }
          )
          .impressionMetadataList
          .single()

      val deleted =
        service.deleteImpressionMetadata(
          deleteImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
          }
        )

      assertThat(deleted.updateTime.toInstant()).isGreaterThan(created.updateTime.toInstant())
      assertThat(deleted)
        .comparingExpectedFieldsOnly()
        .isEqualTo(
          created.copy {
            state = State.IMPRESSION_METADATA_STATE_DELETED
            clearUpdateTime()
            clearEtag()
          }
        )

      val got =
        service.getImpressionMetadata(
          getImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
          }
        )
      assertThat(got).isEqualTo(deleted)
    }

  @Test
  fun `undeleteImpressionMetadata restores a deleted resource`() = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA
      }
    )
    service.deleteImpressionMetadata(
      deleteImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
      }
    )

    val restored =
      service.undeleteImpressionMetadata(
        undeleteImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
        }
      )

    assertThat(restored.state).isEqualTo(State.IMPRESSION_METADATA_STATE_ACTIVE)
  }

  @Test
  fun `undeleteImpressionMetadata throws ALREADY_EXISTS for active resource`() = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA
      }
    )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.undeleteImpressionMetadata(
          undeleteImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
  }

  @Test
  fun `batchUndeleteImpressionMetadata restores deleted resources`() = runBlocking {
    val created =
      service
        .batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_2
            }
          }
        )
        .impressionMetadataList
    service.batchDeleteImpressionMetadata(
      batchDeleteImpressionMetadataRequest {
        requests +=
          created.map {
            deleteImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              impressionMetadataResourceId = it.impressionMetadataResourceId
            }
          }
      }
    )

    val restored =
      service.batchUndeleteImpressionMetadata(
        batchUndeleteImpressionMetadataRequest {
          requests +=
            created.map {
              undeleteImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
                impressionMetadataResourceId = it.impressionMetadataResourceId
              }
            }
        }
      )

    assertThat(restored.impressionMetadataList.map { it.state })
      .containsExactly(
        State.IMPRESSION_METADATA_STATE_ACTIVE,
        State.IMPRESSION_METADATA_STATE_ACTIVE,
      )
      .inOrder()
  }

  @Test
  fun `deleteImpressionMetadata throws INVALID_ARGUMENT when dataProviderResourceId is missing`() =
    runBlocking {
      val request = deleteImpressionMetadataRequest { impressionMetadataResourceId = "not-found" }

      val exception =
        assertFailsWith<StatusRuntimeException> { service.deleteImpressionMetadata(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "data_provider_resource_id"
          }
        )
    }

  @Test
  fun `deleteImpressionMetadata throws INVALID_ARGUMENT when impressioMetadataResourceId is missing`() =
    runBlocking {
      val request = deleteImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
      }

      val exception =
        assertFailsWith<StatusRuntimeException> { service.deleteImpressionMetadata(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "impression_metadata_resource_id"
          }
        )
    }

  @Test
  fun `deleteImpressionMetadata throws NOT_FOUND when ImpressionMetadata not found`() =
    runBlocking {
      val request = deleteImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        impressionMetadataResourceId = "not-found"
      }

      val exception =
        assertFailsWith<StatusRuntimeException> { service.deleteImpressionMetadata(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.IMPRESSION_METADATA_NOT_FOUND.name
            metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] = request.dataProviderResourceId
            metadata[Errors.Metadata.IMPRESSION_METADATA_RESOURCE_ID.key] =
              request.impressionMetadataResourceId
          }
        )
    }

  @Test
  fun `deleteImpressionMetadata throws NOT_FOUND when ImpressionMetadata was already deleted`() =
    runBlocking {
      val created =
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA
          }
        )

      val deleteRequest = deleteImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
      }

      val deleted = service.deleteImpressionMetadata(deleteRequest)

      assertThat(deleted.updateTime.toInstant()).isGreaterThan(created.updateTime.toInstant())
      assertThat(deleted)
        .comparingExpectedFieldsOnly()
        .isEqualTo(
          created.copy {
            state = State.IMPRESSION_METADATA_STATE_DELETED
            clearUpdateTime()
            clearEtag()
          }
        )

      val exception =
        assertFailsWith<StatusRuntimeException> { service.deleteImpressionMetadata(deleteRequest) }

      assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.IMPRESSION_METADATA_NOT_FOUND.name
            metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] =
              deleteRequest.dataProviderResourceId
            metadata[Errors.Metadata.IMPRESSION_METADATA_RESOURCE_ID.key] =
              deleteRequest.impressionMetadataResourceId
          }
        )
    }

  @Test
  fun `undeleteImpressionMetadata restores and returns ImpressionMetadata`() = runBlocking {
    val created =
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA
        }
      )
    val deleted =
      service.deleteImpressionMetadata(
        deleteImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
        }
      )

    val undeleted =
      service.undeleteImpressionMetadata(
        undeleteImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
        }
      )

    assertThat(undeleted.updateTime.toInstant()).isGreaterThan(deleted.updateTime.toInstant())
    assertThat(undeleted)
      .comparingExpectedFieldsOnly()
      .isEqualTo(
        created.copy {
          state = State.IMPRESSION_METADATA_STATE_ACTIVE
          clearUpdateTime()
          clearEtag()
        }
      )
    val got =
      service.getImpressionMetadata(
        getImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
        }
      )
    assertThat(got).isEqualTo(undeleted)
  }

  @Test
  fun `undeleteImpressionMetadata throws INVALID_ARGUMENT when dataProviderResourceId is missing`() =
    runBlocking {
      val request = undeleteImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadataResourceId = "not-found"
      }

      val exception =
        assertFailsWith<StatusRuntimeException> { service.undeleteImpressionMetadata(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "data_provider_resource_id"
          }
        )
    }

  @Test
  fun `undeleteImpressionMetadata throws INVALID_ARGUMENT when impressionMetadataResourceId is missing`() =
    runBlocking {
      val request = undeleteImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
      }

      val exception =
        assertFailsWith<StatusRuntimeException> { service.undeleteImpressionMetadata(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "impression_metadata_resource_id"
          }
        )
    }

  @Test
  fun `undeleteImpressionMetadata throws NOT_FOUND when ImpressionMetadata does not exist`() =
    runBlocking {
      val request = undeleteImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        impressionMetadataResourceId = "not-found"
      }

      val exception =
        assertFailsWith<StatusRuntimeException> { service.undeleteImpressionMetadata(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.IMPRESSION_METADATA_NOT_FOUND.name
            metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] = DATA_PROVIDER_RESOURCE_ID
            metadata[Errors.Metadata.IMPRESSION_METADATA_RESOURCE_ID.key] = "not-found"
          }
        )
    }

  @Test
  fun `undeleteImpressionMetadata throws ALREADY_EXISTS when ImpressionMetadata is active`() =
    runBlocking {
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA
        }
      )
      val request = undeleteImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
      }

      val exception =
        assertFailsWith<StatusRuntimeException> { service.undeleteImpressionMetadata(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.IMPRESSION_METADATA_STATE_INVALID.name
            metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] = DATA_PROVIDER_RESOURCE_ID
            metadata[Errors.Metadata.IMPRESSION_METADATA_RESOURCE_ID.key] =
              IMPRESSION_METADATA_RESOURCE_ID
            metadata[Errors.Metadata.IMPRESSION_METADATA_STATE.key] =
              State.IMPRESSION_METADATA_STATE_ACTIVE.name
          }
        )
    }

  @Test
  fun `batchDeleteImpressionMetadata returns deleted ImpressionMetadata`() = runBlocking {
    val created1 =
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA
        }
      )
    val created2 =
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA_2
        }
      )

    val startTime = Instant.now()

    val response =
      service.batchDeleteImpressionMetadata(
        batchDeleteImpressionMetadataRequest {
          requests += deleteImpressionMetadataRequest {
            dataProviderResourceId = created1.dataProviderResourceId
            impressionMetadataResourceId = created1.impressionMetadataResourceId
          }
          requests += deleteImpressionMetadataRequest {
            dataProviderResourceId = created2.dataProviderResourceId
            impressionMetadataResourceId = created2.impressionMetadataResourceId
          }
        }
      )

    assertThat(response)
      .comparingExpectedFieldsOnly()
      .isEqualTo(
        batchDeleteImpressionMetadataResponse {
          impressionMetadata +=
            created1.copy {
              state = State.IMPRESSION_METADATA_STATE_DELETED
              clearUpdateTime()
              clearEtag()
            }
          impressionMetadata +=
            created2.copy {
              state = State.IMPRESSION_METADATA_STATE_DELETED
              clearUpdateTime()
              clearEtag()
            }
        }
      )

    assertThat(response.impressionMetadataList.first().updateTime.toInstant())
      .isGreaterThan(startTime)
    assertThat(response.impressionMetadataList.last().updateTime.toInstant())
      .isGreaterThan(startTime)
  }

  @Test
  fun `batchDeleteImpressionMetadata throws INVALID_ARGUMENT for missing ImpressionMetadata's dataProviderResourceId`() =
    runBlocking {
      val created1 =
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA
          }
        )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchDeleteImpressionMetadata(
            batchDeleteImpressionMetadataRequest {
              requests += deleteImpressionMetadataRequest {
                // missing dataProviderResourceId
                impressionMetadataResourceId = created1.impressionMetadataResourceId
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
            metadata[Errors.Metadata.FIELD_NAME.key] = "requests.0.data_provider_resource_id"
          }
        )
    }

  @Test
  fun `batchDeleteImpressionMetadata throws INVALID_ARGUMENT for inconsistent dataProviderResourceId`() =
    runBlocking {
      val created1 =
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA
          }
        )

      val created2 =
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata =
              IMPRESSION_METADATA.copy { dataProviderResourceId = "data-provider-2" }
          }
        )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchDeleteImpressionMetadata(
            batchDeleteImpressionMetadataRequest {
              requests += deleteImpressionMetadataRequest {
                dataProviderResourceId = created1.dataProviderResourceId
                impressionMetadataResourceId = created1.impressionMetadataResourceId
              }
              requests += deleteImpressionMetadataRequest {
                dataProviderResourceId = created2.dataProviderResourceId
                impressionMetadataResourceId = created1.impressionMetadataResourceId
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
            metadata[Errors.Metadata.FIELD_NAME.key] = "requests.1.data_provider_resource_id"
          }
        )
    }

  @Test
  fun `batchDeleteImpressionMetadata throws INVALID_ARGUMENT for missing impressionMetadataResourceId`() =
    runBlocking {
      val created1 =
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA
          }
        )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchDeleteImpressionMetadata(
            batchDeleteImpressionMetadataRequest {
              requests += deleteImpressionMetadataRequest {
                dataProviderResourceId = created1.dataProviderResourceId
                // missing impressionMetadataResourceId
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
            metadata[Errors.Metadata.FIELD_NAME.key] = "requests.0.impression_metadata_resource_id"
          }
        )
    }

  @Test
  fun `batchDeleteImpressionMetadata throws INVALID_ARGUMENT for duplicate impressionMetadataResourceId`() =
    runBlocking {
      val created1 =
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA
          }
        )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchDeleteImpressionMetadata(
            batchDeleteImpressionMetadataRequest {
              requests += deleteImpressionMetadataRequest {
                dataProviderResourceId = created1.dataProviderResourceId
                impressionMetadataResourceId = created1.impressionMetadataResourceId
              }
              requests += deleteImpressionMetadataRequest {
                dataProviderResourceId = created1.dataProviderResourceId
                impressionMetadataResourceId = created1.impressionMetadataResourceId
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
            metadata[Errors.Metadata.FIELD_NAME.key] = "requests.1.impression_metadata_resource_id"
          }
        )
    }

  @Test
  fun `batchDeleteImpressionMetadata throws NOT_FOUND when ImpressionMetadata not found`() =
    runBlocking {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchDeleteImpressionMetadata(
            batchDeleteImpressionMetadataRequest {
              requests += deleteImpressionMetadataRequest {
                dataProviderResourceId = IMPRESSION_METADATA.dataProviderResourceId
                impressionMetadataResourceId = IMPRESSION_METADATA.impressionMetadataResourceId
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.IMPRESSION_METADATA_NOT_FOUND.name
            metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] =
              IMPRESSION_METADATA.dataProviderResourceId
            metadata[Errors.Metadata.IMPRESSION_METADATA_RESOURCE_ID.key] =
              IMPRESSION_METADATA.impressionMetadataResourceId
          }
        )
    }

  @Test
  fun `batchDeleteImpressionMetadata throws NOT_FOUND when ImpressionMetadata already deleted`() =
    runBlocking {
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA
        }
      )

      service.deleteImpressionMetadata(
        deleteImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
        }
      )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchDeleteImpressionMetadata(
            batchDeleteImpressionMetadataRequest {
              requests += deleteImpressionMetadataRequest {
                dataProviderResourceId = IMPRESSION_METADATA.dataProviderResourceId
                impressionMetadataResourceId = IMPRESSION_METADATA.impressionMetadataResourceId
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.IMPRESSION_METADATA_NOT_FOUND.name
            metadata[Errors.Metadata.DATA_PROVIDER_RESOURCE_ID.key] =
              IMPRESSION_METADATA.dataProviderResourceId
            metadata[Errors.Metadata.IMPRESSION_METADATA_RESOURCE_ID.key] =
              IMPRESSION_METADATA.impressionMetadataResourceId
          }
        )
    }

  @Test
  fun `listImpressionMetadata returns empty when no ImpressionMetadata exist`() = runBlocking {
    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest { dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID }
      )

    assertThat(response.impressionMetadataList).isEmpty()
    assertThat(response.nextPageToken)
      .isEqualTo(ListImpressionMetadataPageToken.getDefaultInstance())
  }

  @Test
  fun `listImpressionMetadata BASIC view omits entity keys and preserves filtering`() =
    runBlocking {
      val created =
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA_WITH_ENTITY_KEYS
          }
        )
      val request = listImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        view = ImpressionMetadataView.IMPRESSION_METADATA_VIEW_BASIC
        filter = ListImpressionMetadataRequestKt.filter { entityKeys += ENTITY_KEY_AD_1 }
      }

      val response = service.listImpressionMetadata(request)

      assertThat(response)
        .isEqualTo(
          listImpressionMetadataResponse {
            impressionMetadata += created.copy { entityKeys.clear() }
          }
        )
      for (view in
        listOf(
          ImpressionMetadataView.IMPRESSION_METADATA_VIEW_UNSPECIFIED,
          ImpressionMetadataView.IMPRESSION_METADATA_VIEW_FULL,
        )) {
        assertThat(service.listImpressionMetadata(request.copy { this.view = view }))
          .isEqualTo(listImpressionMetadataResponse { impressionMetadata += created })
      }
    }

  @Test
  fun `listImpressionMetadata rejects an unknown view`() = runBlocking {
    val request =
      ListImpressionMetadataRequest.newBuilder()
        .setDataProviderResourceId(DATA_PROVIDER_RESOURCE_ID)
        .setViewValue(999)
        .build()

    val exception =
      assertFailsWith<StatusRuntimeException> { service.listImpressionMetadata(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo?.metadataMap?.get(Errors.Metadata.FIELD_NAME.key))
      .isEqualTo("view")
  }

  @Test
  fun `listImpressionMetadata returns all items when no filter`() = runBlocking {
    val created =
      service
        .batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_2
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_3
            }
          }
        )
        .impressionMetadataList

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest { dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID }
      )

    assertThat(response).isEqualTo(listImpressionMetadataResponse { impressionMetadata += created })
  }

  @Test
  fun `listImpressionMetadata with page size returns first page`() = runBlocking {
    val created =
      service
        .batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_2
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_3
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_4
            }
          }
        )
        .impressionMetadataList

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          pageSize = 2
        }
      )

    assertThat(response)
      .isEqualTo(
        listImpressionMetadataResponse {
          impressionMetadata += created.subList(0, 2)
          nextPageToken = listImpressionMetadataPageToken {
            after =
              ListImpressionMetadataPageTokenKt.after {
                impressionMetadataResourceId = created[1].impressionMetadataResourceId
              }
          }
        }
      )
  }

  @Test
  fun `listImpressionMetadata with page token returns next page`() = runBlocking {
    val created =
      service
        .batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_2
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_3
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_4
            }
          }
        )
        .impressionMetadataList

    val firstResponse =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          pageSize = 2
        }
      )

    val secondResponse =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          pageSize = 2
          pageToken = firstResponse.nextPageToken
        }
      )

    assertThat(secondResponse)
      .isEqualTo(listImpressionMetadataResponse { impressionMetadata += created[2] })
  }

  @Test
  fun `listImpressionMetadata returns empty when filter matches nothing`() = runBlocking {
    service.batchCreateImpressionMetadata(
      batchCreateImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        requests += createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA_2
        }
      }
    )

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          filter =
            ListImpressionMetadataRequestKt.filter { cmmsModelLine = "a-different-model-line" }
        }
      )

    assertThat(response).isEqualTo(ListImpressionMetadataResponse.getDefaultInstance())
  }

  @Test
  fun `listImpressionMetadata filters by cmmsModelLine`(): Unit = runBlocking {
    val created =
      service
        .batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_2
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_3
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_4
            }
          }
        )
        .impressionMetadataList

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          filter = ListImpressionMetadataRequestKt.filter { cmmsModelLine = MODEL_LINE_3 }
        }
      )

    assertThat(response)
      .isEqualTo(listImpressionMetadataResponse { impressionMetadata += created.last() })
  }

  @Test
  fun `listImpressionMetadata filters by eventGroupReferenceIds`() = runBlocking {
    val created =
      service
        .batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_2
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_3
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_4
            }
          }
        )
        .impressionMetadataList

    // The batched filter matches group-1 (METADATA_2) and group-2 (METADATA_3, METADATA_4).
    val expected =
      created
        .filter { it.eventGroupReferenceId == "group-1" || it.eventGroupReferenceId == "group-2" }
        .sortedBy { it.impressionMetadataResourceId }

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          filter =
            ListImpressionMetadataRequestKt.filter {
              eventGroupReferenceIds += listOf("group-1", "group-2")
            }
        }
      )

    assertThat(response)
      .isEqualTo(listImpressionMetadataResponse { impressionMetadata += expected })
  }

  @Test
  fun `listImpressionMetadata by eventGroupReferenceIds returns only matching event groups`() =
    runBlocking {
      val created =
        service
          .batchCreateImpressionMetadata(
            batchCreateImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              requests += createImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA_2
              }
              requests += createImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA_3
              }
              requests += createImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA_4
              }
            }
          )
          .impressionMetadataList

      val expected =
        created
          .filter { it.eventGroupReferenceId == "group-2" }
          .sortedBy { it.impressionMetadataResourceId }

      val response =
        service.listImpressionMetadata(
          listImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            filter = ListImpressionMetadataRequestKt.filter { eventGroupReferenceIds += "group-2" }
          }
        )

      assertThat(response)
        .isEqualTo(listImpressionMetadataResponse { impressionMetadata += expected })
    }

  @Test
  fun `listImpressionMetadata filters by cmmsModelLine and eventGroupReferenceIds`() = runBlocking {
    // Sets both model line and repeated event-group ids: the batched fulfiller shape, which forces
    // ImpressionMetadataByListFilterAndPagination. Confirms the hinted query is valid and filters
    // correctly (METADATA_4 is excluded because its model line differs).
    val created =
      service
        .batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_2
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_3
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_4
            }
          }
        )
        .impressionMetadataList

    val expected =
      created
        .filter {
          it.cmmsModelLine == MODEL_LINE_2 &&
            (it.eventGroupReferenceId == "group-1" || it.eventGroupReferenceId == "group-2")
        }
        .sortedBy { it.impressionMetadataResourceId }

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          filter =
            ListImpressionMetadataRequestKt.filter {
              cmmsModelLine = MODEL_LINE_2
              eventGroupReferenceIds += listOf("group-1", "group-2")
            }
        }
      )

    assertThat(response)
      .isEqualTo(listImpressionMetadataResponse { impressionMetadata += expected })
  }

  @Test
  fun `listImpressionMetadata filters by intervalOverlaps`(): Unit = runBlocking {
    val created =
      service
        .batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_2
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_3
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_4
            }
          }
        )
        .impressionMetadataList

    val expected =
      created.filter { it.interval.startTime.seconds <= 450 && it.interval.endTime.seconds >= 350 }

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          filter =
            ListImpressionMetadataRequestKt.filter {
              intervalOverlaps = interval {
                startTime = timestamp { seconds = 350 }
                endTime = timestamp { seconds = 450 }
              }
            }
        }
      )

    assertThat(response)
      .isEqualTo(listImpressionMetadataResponse { impressionMetadata += expected })
  }

  @Test
  fun `listImpressionMetadata filters by blobUriPrefix`(): Unit = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA
      }
    )
    val created =
      service
        .batchCreateImpressionMetadata(
          batchCreateImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_2
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_3
            }
            requests += createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = IMPRESSION_METADATA_4
            }
          }
        )
        .impressionMetadataList

    // "uri-" prefix should match uri-1, uri-2, uri-3 but not "path/to/blob"
    val expected = created.filter { it.blobUri.startsWith("uri-") }

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          filter = ListImpressionMetadataRequestKt.filter { blobUriPrefix = "uri-" }
        }
      )

    assertThat(response)
      .isEqualTo(listImpressionMetadataResponse { impressionMetadata += expected })
  }

  @Test
  fun `listImpressionMetadata paginates blobUriPrefix filter by blob URI`(): Unit = runBlocking {
    val created = createBlobUriPaginationMetadata().sortedBy { it.blobUri }

    val firstResponse =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          pageSize = 2
          filter = ListImpressionMetadataRequestKt.filter { blobUriPrefix = "folder/" }
        }
      )

    assertThat(firstResponse)
      .isEqualTo(
        listImpressionMetadataResponse {
          impressionMetadata += created.take(2)
          nextPageToken = listImpressionMetadataPageToken {
            after =
              ListImpressionMetadataPageTokenKt.after {
                impressionMetadataResourceId = created[1].impressionMetadataResourceId
                blobUri = created[1].blobUri
              }
          }
        }
      )

    val secondResponse =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          pageSize = 2
          pageToken = firstResponse.nextPageToken
          filter = ListImpressionMetadataRequestKt.filter { blobUriPrefix = "folder/" }
        }
      )

    assertThat(secondResponse)
      .isEqualTo(listImpressionMetadataResponse { impressionMetadata += created.last() })
  }

  @Test
  fun `listImpressionMetadata accepts legacy page token with blobUriPrefix`(): Unit = runBlocking {
    val created = createBlobUriPaginationMetadata().sortedBy { it.impressionMetadataResourceId }

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          pageSize = 1
          pageToken = listImpressionMetadataPageToken {
            after =
              ListImpressionMetadataPageTokenKt.after {
                impressionMetadataResourceId = created.first().impressionMetadataResourceId
              }
          }
          filter = ListImpressionMetadataRequestKt.filter { blobUriPrefix = "folder/" }
        }
      )

    assertThat(response)
      .isEqualTo(
        listImpressionMetadataResponse {
          impressionMetadata += created[1]
          nextPageToken = listImpressionMetadataPageToken {
            after =
              ListImpressionMetadataPageTokenKt.after {
                impressionMetadataResourceId = created[1].impressionMetadataResourceId
              }
          }
        }
      )

    val finalResponse =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          pageSize = 1
          pageToken = response.nextPageToken
          filter = ListImpressionMetadataRequestKt.filter { blobUriPrefix = "folder/" }
        }
      )

    assertThat(finalResponse)
      .isEqualTo(listImpressionMetadataResponse { impressionMetadata += created.last() })
  }

  private suspend fun createBlobUriPaginationMetadata(): List<ImpressionMetadata> {
    return service
      .batchCreateImpressionMetadata(
        batchCreateImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          requests += createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata =
              IMPRESSION_METADATA_2.copy {
                impressionMetadataResourceId = "impression-metadata-z"
                blobUri = "folder/a"
              }
          }
          requests += createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata =
              IMPRESSION_METADATA_3.copy {
                impressionMetadataResourceId = "impression-metadata-a"
                blobUri = "folder/c"
              }
          }
          requests += createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata =
              IMPRESSION_METADATA_4.copy {
                impressionMetadataResourceId = "impression-metadata-m"
                blobUri = "folder/b"
              }
          }
        }
      )
      .impressionMetadataList
  }

  @Test
  fun `listImpressionMetadata without state filter returns both active and deleted ImpressionMetadata`() =
    runBlocking {
      val (created1, created2) =
        service
          .batchCreateImpressionMetadata(
            batchCreateImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              requests += createImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA_2
              }
              requests += createImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA_3
              }
            }
          )
          .impressionMetadataList
          .sortedBy { it.impressionMetadataResourceId }

      val deleted1 =
        service.deleteImpressionMetadata(
          deleteImpressionMetadataRequest {
            dataProviderResourceId = created1.dataProviderResourceId
            impressionMetadataResourceId = created1.impressionMetadataResourceId
          }
        )

      val response =
        service.listImpressionMetadata(
          listImpressionMetadataRequest { dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID }
        )

      assertThat(response)
        .comparingExpectedFieldsOnly()
        .isEqualTo(
          listImpressionMetadataResponse {
            impressionMetadata += deleted1
            impressionMetadata += created2
          }
        )
    }

  @Test
  fun `listImpressionMetadata with state ACTIVE filter returns active ImpressionMetadata`() =
    runBlocking {
      val created =
        service
          .batchCreateImpressionMetadata(
            batchCreateImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              requests += createImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA_2
              }
              requests += createImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA_3
              }
            }
          )
          .impressionMetadataList

      val response =
        service.listImpressionMetadata(
          listImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            filter =
              ListImpressionMetadataRequestKt.filter {
                state = State.IMPRESSION_METADATA_STATE_ACTIVE
              }
          }
        )

      assertThat(response)
        .isEqualTo(listImpressionMetadataResponse { impressionMetadata += created })
    }

  @Test
  fun `listImpressionMetadata with state DELETED filter returns deleted ImpressionMetadata`() =
    runBlocking {
      val (created1, _) =
        service
          .batchCreateImpressionMetadata(
            batchCreateImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              requests += createImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA_2
              }
              requests += createImpressionMetadataRequest {
                synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
                impressionMetadata = IMPRESSION_METADATA_3
              }
            }
          )
          .impressionMetadataList

      val deleted1 =
        service.deleteImpressionMetadata(
          deleteImpressionMetadataRequest {
            dataProviderResourceId = created1.dataProviderResourceId
            impressionMetadataResourceId = created1.impressionMetadataResourceId
          }
        )

      val response =
        service.listImpressionMetadata(
          listImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            filter =
              ListImpressionMetadataRequestKt.filter {
                state = State.IMPRESSION_METADATA_STATE_DELETED
              }
          }
        )

      assertThat(response)
        .isEqualTo(listImpressionMetadataResponse { impressionMetadata += deleted1 })
    }

  @Test
  fun `listImpressionMetadata throws INVALID_ARGUMENT if dataProviderResourceId not set`() =
    runBlocking {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.listImpressionMetadata(ListImpressionMetadataRequest.getDefaultInstance())
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "data_provider_resource_id"
          }
        )
    }

  @Test
  fun `listImpressionMetadata throws INVALID_ARGUMENT if pageSize is negative`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.listImpressionMetadata(
          listImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            pageSize = -1
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "page_size"
        }
      )
  }

  @Test
  fun `computeModelLineBounds returns bounds`() = runBlocking {
    service.batchCreateImpressionMetadata(
      batchCreateImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        requests += createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata =
            IMPRESSION_METADATA.copy {
              cmmsModelLine = MODEL_LINE_1
              interval = interval {
                startTime = timestamp { seconds = 100 }
                endTime = timestamp { seconds = 200 }
              }
              clearImpressionMetadataResourceId()
              blobUri = "blobs/1"
            }
        }

        requests += createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata =
            IMPRESSION_METADATA.copy {
              cmmsModelLine = MODEL_LINE_1
              interval = interval {
                startTime = timestamp { seconds = 300 }
                endTime = timestamp { seconds = 400 }
              }
              clearImpressionMetadataResourceId()
              blobUri = "blobs/2"
            }
        }

        requests += createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata =
            IMPRESSION_METADATA.copy {
              cmmsModelLine = MODEL_LINE_2
              interval = interval {
                startTime = timestamp { seconds = 500 }
                endTime = timestamp { seconds = 700 }
              }
              clearImpressionMetadataResourceId()
              blobUri = "blobs/3"
            }
        }
      }
    )

    val request = computeModelLineBoundsRequest {
      dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
    }
    val response = service.computeModelLineBounds(request)

    assertThat(response)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        computeModelLineBoundsResponse {
          modelLineBounds.putAll(
            mapOf(
              MODEL_LINE_1 to
                interval {
                  startTime = timestamp { seconds = 100 }
                  endTime = timestamp { seconds = 400 }
                },
              MODEL_LINE_2 to
                interval {
                  startTime = timestamp { seconds = 500 }
                  endTime = timestamp { seconds = 700 }
                },
            )
          )
        }
      )
  }

  @Test
  fun `ComputeModelLineBounds throws INVALID_ARGUMENT if dataProviderResourceId not set`() =
    runBlocking {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.computeModelLineBounds(
            computeModelLineBoundsRequest {
              // dataProviderResourceId not set
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `ComputeModelLineBounds returns all model lines for data provider`() = runBlocking {
    service.batchCreateImpressionMetadata(
      batchCreateImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        requests += createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata =
            IMPRESSION_METADATA.copy {
              cmmsModelLine = MODEL_LINE_1
              interval = interval {
                startTime = timestamp { seconds = 100 }
                endTime = timestamp { seconds = 200 }
              }
              clearImpressionMetadataResourceId()
              blobUri = "blobs/1"
            }
        }
        requests += createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata =
            IMPRESSION_METADATA.copy {
              cmmsModelLine = MODEL_LINE_2
              interval = interval {
                startTime = timestamp { seconds = 300 }
                endTime = timestamp { seconds = 400 }
              }
              clearImpressionMetadataResourceId()
              blobUri = "blobs/2"
            }
        }
      }
    )

    val response =
      service.computeModelLineBounds(
        computeModelLineBoundsRequest { dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID }
      )

    assertThat(response)
      .isEqualTo(
        computeModelLineBoundsResponse {
          modelLineBounds.putAll(
            mapOf(
              MODEL_LINE_1 to
                interval {
                  startTime = timestamp { seconds = 100 }
                  endTime = timestamp { seconds = 200 }
                },
              MODEL_LINE_2 to
                interval {
                  startTime = timestamp { seconds = 300 }
                  endTime = timestamp { seconds = 400 }
                },
            )
          )
        }
      )
  }

  @Test
  fun `ComputeModelLineBounds returns empty when no ImpressionMetadata exists`() = runBlocking {
    val response =
      service.computeModelLineBounds(
        computeModelLineBoundsRequest { dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID }
      )

    assertThat(response).isEqualTo(ComputeModelLineBoundsResponse.getDefaultInstance())
  }

  @Test
  fun `ComputeModelLineBounds returns bounds for existing model lines only`() = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata =
          IMPRESSION_METADATA.copy {
            cmmsModelLine = MODEL_LINE_1
            interval = interval {
              startTime = timestamp { seconds = 100 }
              endTime = timestamp { seconds = 200 }
            }
            clearImpressionMetadataResourceId()
            blobUri = "blobs/1"
          }
      }
    )

    val response =
      service.computeModelLineBounds(
        computeModelLineBoundsRequest { dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID }
      )
    assertThat(response)
      .isEqualTo(
        computeModelLineBoundsResponse {
          modelLineBounds.putAll(
            mapOf(
              MODEL_LINE_1 to
                interval {
                  startTime = timestamp { seconds = 100 }
                  endTime = timestamp { seconds = 200 }
                }
            )
          )
        }
      )
  }

  @Test
  fun `ComputeModelLineBounds ignores deleted impressions`() = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_2
      }
    )
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_3
      }
    )

    service.deleteImpressionMetadata(
      deleteImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        impressionMetadataResourceId = IMPRESSION_METADATA_3.impressionMetadataResourceId
      }
    )

    val response =
      service.computeModelLineBounds(
        computeModelLineBoundsRequest { dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID }
      )

    assertThat(response)
      .isEqualTo(
        computeModelLineBoundsResponse {
          modelLineBounds.putAll(
            mapOf(
              MODEL_LINE_2 to
                interval {
                  startTime = timestamp { seconds = 100 }
                  endTime = timestamp { seconds = 200 }
                }
            )
          )
        }
      )
  }

  @Test
  fun `create impression metadata with entity_keys returns them`() = runBlocking {
    val response =
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA_WITH_ENTITY_KEYS
        }
      )

    assertThat(response.entityKeysList)
      .containsExactly(ENTITY_KEY_AD_1, ENTITY_KEY_CAMPAIGN_1)
      .inOrder()
  }

  @Test
  fun `getImpressionMetadata returns entity_keys`() = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_WITH_ENTITY_KEYS
      }
    )

    val result =
      service.getImpressionMetadata(
        getImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
        }
      )

    assertThat(result.entityKeysList)
      .containsExactly(ENTITY_KEY_AD_1, ENTITY_KEY_CAMPAIGN_1)
      .inOrder()
  }

  @Test
  fun `batchCreateImpressionMetadata preserves entity_keys per row`() = runBlocking {
    val secondImpression = IMPRESSION_METADATA_2.copy { entityKeys += ENTITY_KEY_AD_2 }

    val response =
      service.batchCreateImpressionMetadata(
        batchCreateImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          requests += createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = IMPRESSION_METADATA_WITH_ENTITY_KEYS
          }
          requests += createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = secondImpression
          }
        }
      )

    assertThat(response.impressionMetadataList).hasSize(2)
    assertThat(response.impressionMetadataList[0].entityKeysList)
      .containsExactly(ENTITY_KEY_AD_1, ENTITY_KEY_CAMPAIGN_1)
    assertThat(response.impressionMetadataList[1].entityKeysList)
      .containsExactly(ENTITY_KEY_AD_2)
      .inOrder()
  }

  @Test
  fun `createImpressionMetadata throws INVALID_ARGUMENT when entity_key entity_type is empty`() =
    runBlocking {
      val invalid = IMPRESSION_METADATA.copy { entityKeys += entityKey { entityId = "x" } }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.createImpressionMetadata(
            createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = invalid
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
              "impression_metadata.entity_keys.0.entity_type"
          }
        )
    }

  @Test
  fun `createImpressionMetadata throws INVALID_ARGUMENT when entity_key id is empty`() =
    runBlocking {
      val invalid = IMPRESSION_METADATA.copy { entityKeys += entityKey { entityType = "ad" } }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.createImpressionMetadata(
            createImpressionMetadataRequest {
              synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
              impressionMetadata = invalid
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "impression_metadata.entity_keys.0.entity_id"
          }
        )
    }

  @Test
  fun `listImpressionMetadata filters by a single meta entity_key`() = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_WITH_ENTITY_KEYS
      }
    )
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_2
      }
    )

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          filter = ListImpressionMetadataRequestKt.filter { entityKeys += ENTITY_KEY_AD_1 }
        }
      )

    assertThat(response.impressionMetadataList.map { it.impressionMetadataResourceId })
      .containsExactly(IMPRESSION_METADATA_RESOURCE_ID)
      .inOrder()
  }

  @Test
  fun `listImpressionMetadata applies OR-semantics across multiple meta entity_keys`() =
    runBlocking {
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = IMPRESSION_METADATA_WITH_ENTITY_KEYS
        }
      )
      val im2 = IMPRESSION_METADATA_2.copy { entityKeys += ENTITY_KEY_AD_2 }
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = im2
        }
      )
      val im3 = IMPRESSION_METADATA_3.copy { entityKeys += ENTITY_KEY_AD_SET_1 }
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = im3
        }
      )

      val response =
        service.listImpressionMetadata(
          listImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            filter =
              ListImpressionMetadataRequestKt.filter {
                entityKeys += ENTITY_KEY_AD_1
                entityKeys += ENTITY_KEY_AD_2
              }
          }
        )

      // im_1 matches AD_1, im_2 matches AD_2; im_3 (only AD_SET_1) excluded.
      assertThat(response.impressionMetadataList.map { it.impressionMetadataResourceId })
        .containsExactly(IMPRESSION_METADATA_RESOURCE_ID, im2.impressionMetadataResourceId)
        .inOrder()
    }

  @Test
  fun `listImpressionMetadata returns empty when no entity_key matches`() = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_WITH_ENTITY_KEYS
      }
    )

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          filter =
            ListImpressionMetadataRequestKt.filter {
              entityKeys += entityKey {
                entityType = "ad_account"
                entityId = "no-such-account"
              }
            }
        }
      )

    assertThat(response.impressionMetadataList).isEmpty()
  }

  @Test
  fun `listImpressionMetadata deduplicates overlapping entity keys before pagination`(): Unit =
    runBlocking {
      for (id in listOf("z", "a", "m")) {
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata =
              IMPRESSION_METADATA_WITH_ENTITY_KEYS.copy {
                impressionMetadataResourceId = id
                blobUri = "blob-$id"
              }
          }
        )
      }
      for (view in
        listOf(
          ImpressionMetadataView.IMPRESSION_METADATA_VIEW_BASIC,
          ImpressionMetadataView.IMPRESSION_METADATA_VIEW_FULL,
        )) {
        val request = listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          pageSize = 1
          this.view = view
          filter =
            ListImpressionMetadataRequestKt.filter {
              entityKeys += ENTITY_KEY_AD_1
              entityKeys += ENTITY_KEY_CAMPAIGN_1
              entityKeys += ENTITY_KEY_AD_1
            }
        }
        val first = service.listImpressionMetadata(request)
        assertThat(first.impressionMetadataList.map { it.impressionMetadataResourceId })
          .containsExactly("a")
        assertThat(first.hasNextPageToken()).isTrue()
        val second =
          service.listImpressionMetadata(
            request.copy {
              pageSize = 2
              pageToken = first.nextPageToken
            }
          )
        assertThat(second.impressionMetadataList.map { it.impressionMetadataResourceId })
          .containsExactly("m", "z")
          .inOrder()
        assertThat(second.hasNextPageToken()).isFalse()
        for (metadata in first.impressionMetadataList + second.impressionMetadataList) {
          if (view == ImpressionMetadataView.IMPRESSION_METADATA_VIEW_BASIC) {
            assertThat(metadata.entityKeysList).isEmpty()
          } else {
            assertThat(metadata.entityKeysList)
              .containsExactly(ENTITY_KEY_AD_1, ENTITY_KEY_CAMPAIGN_1)
          }
        }
      }
    }

  @Test
  fun `listImpressionMetadata entity keys respect provider model interval and state`(): Unit =
    runBlocking {
      val matching =
        IMPRESSION_METADATA_2.copy {
          entityKeys += ENTITY_KEY_AD_1
          entityKeys += ENTITY_KEY_CAMPAIGN_1
        }
      val inputs =
        listOf(
          matching,
          matching.copy {
            impressionMetadataResourceId = "other-model"
            blobUri = "other-model"
            cmmsModelLine = MODEL_LINE_3
          },
          matching.copy {
            impressionMetadataResourceId = "before"
            blobUri = "before"
            interval = interval {
              startTime = timestamp { seconds = 1 }
              endTime = timestamp { seconds = 100 }
            }
          },
          matching.copy {
            impressionMetadataResourceId = "after"
            blobUri = "after"
            interval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
          },
          matching.copy {
            impressionMetadataResourceId = "deleted"
            blobUri = "deleted"
          },
          matching.copy {
            impressionMetadataResourceId = "other-type"
            blobUri = "other-type"
            entityKeys.clear()
            entityKeys += entityKey {
              entityType = "campaign"
              entityId = ENTITY_KEY_AD_1.entityId
            }
          },
          matching.copy { dataProviderResourceId = "data-provider-2" },
        )
      for (input in inputs) {
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = input
          }
        )
      }
      service.deleteImpressionMetadata(
        deleteImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          impressionMetadataResourceId = "deleted"
        }
      )
      val request = listImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        filter =
          ListImpressionMetadataRequestKt.filter {
            entityKeys += ENTITY_KEY_AD_1
            entityKeys += ENTITY_KEY_CAMPAIGN_1
            cmmsModelLine = MODEL_LINE_2
            intervalOverlaps = matching.interval
            state = State.IMPRESSION_METADATA_STATE_ACTIVE
          }
      }
      val active = service.listImpressionMetadata(request)
      assertThat(active.impressionMetadataList.map { it.impressionMetadataResourceId })
        .containsExactly(matching.impressionMetadataResourceId)
      val includingDeleted =
        service.listImpressionMetadata(
          request.copy {
            filter = filter.copy { state = State.IMPRESSION_METADATA_STATE_UNSPECIFIED }
          }
        )
      assertThat(includingDeleted.impressionMetadataList.map { it.impressionMetadataResourceId })
        .containsExactly(matching.impressionMetadataResourceId, "deleted")
    }

  @Test
  fun `listImpressionMetadata combines entity keys with indexed reference and prefix filters`():
    Unit = runBlocking {
    for (input in listOf(IMPRESSION_METADATA_2, IMPRESSION_METADATA_3)) {
      service.createImpressionMetadata(
        createImpressionMetadataRequest {
          synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
          impressionMetadata = input.copy { entityKeys += ENTITY_KEY_AD_1 }
        }
      )
    }
    // Matches both the reference and prefix filters, but must be excluded by its entity key.
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata =
          IMPRESSION_METADATA_2.copy {
            impressionMetadataResourceId = "nonmatching-key"
            blobUri = "${IMPRESSION_METADATA_2.blobUri}/nonmatching-key"
            eventGroupReferenceId = IMPRESSION_METADATA_3.eventGroupReferenceId
            entityKeys += ENTITY_KEY_AD_2
          }
      }
    )
    val request = listImpressionMetadataRequest {
      dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
      filter =
        ListImpressionMetadataRequestKt.filter {
          entityKeys += ENTITY_KEY_AD_1
          cmmsModelLine = MODEL_LINE_2
          eventGroupReferenceIds += IMPRESSION_METADATA_3.eventGroupReferenceId
        }
    }
    val byReference = service.listImpressionMetadata(request)
    assertThat(byReference.impressionMetadataList.map { it.impressionMetadataResourceId })
      .containsExactly(IMPRESSION_METADATA_3.impressionMetadataResourceId)
    val byPrefix =
      service.listImpressionMetadata(
        request.copy {
          filter =
            filter.copy {
              eventGroupReferenceIds.clear()
              blobUriPrefix = IMPRESSION_METADATA_2.blobUri
            }
        }
      )
    assertThat(byPrefix.impressionMetadataList.map { it.impressionMetadataResourceId })
      .containsExactly(IMPRESSION_METADATA_2.impressionMetadataResourceId)
  }

  @Test
  fun `listImpressionMetadata combines entity keys with exact blob URI filters`(): Unit =
    runBlocking {
      val matching = IMPRESSION_METADATA_2.copy { entityKeys += ENTITY_KEY_AD_1 }
      val nonmatchingKey =
        IMPRESSION_METADATA_2.copy {
          impressionMetadataResourceId = "nonmatching-key"
          blobUri = "nonmatching-key"
          entityKeys += ENTITY_KEY_AD_2
        }
      val inputs =
        listOf(
          matching,
          IMPRESSION_METADATA_3.copy { entityKeys += ENTITY_KEY_AD_1 },
          nonmatchingKey,
        )
      for (input in inputs) {
        service.createImpressionMetadata(
          createImpressionMetadataRequest {
            synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
            impressionMetadata = input
          }
        )
      }
      val response =
        service.listImpressionMetadata(
          listImpressionMetadataRequest {
            dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
            filter =
              ListImpressionMetadataRequestKt.filter {
                cmmsModelLine = MODEL_LINE_2
                entityKeys += ENTITY_KEY_AD_1
                blobUris += listOf(matching.blobUri, nonmatchingKey.blobUri)
              }
          }
        )
      assertThat(response.impressionMetadataList.map { it.impressionMetadataResourceId })
        .containsExactly(matching.impressionMetadataResourceId)
    }

  @Test
  fun `listImpressionMetadata without entity_key filter returns all rows`() = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_WITH_ENTITY_KEYS
      }
    )
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_2
      }
    )

    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest { dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID }
      )

    assertThat(response.impressionMetadataList).hasSize(2)
  }

  @Test
  fun `listImpressionMetadata throws INVALID_ARGUMENT when filter entity_key is invalid`() =
    runBlocking {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.listImpressionMetadata(
            listImpressionMetadataRequest {
              dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
              filter = ListImpressionMetadataRequestKt.filter { entityKeys += entityKey {} }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "filter.entity_keys.0.entity_type"
          }
        )
    }

  @Test
  fun `entity_keys are preserved across soft delete`() = runBlocking {
    service.createImpressionMetadata(
      createImpressionMetadataRequest {
        synchronizationAttemptId = SYNCHRONIZATION_ATTEMPT_ID
        impressionMetadata = IMPRESSION_METADATA_WITH_ENTITY_KEYS
      }
    )
    service.deleteImpressionMetadata(
      deleteImpressionMetadataRequest {
        dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
        impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
      }
    )

    // No state filter => soft-deleted records included.
    val response =
      service.listImpressionMetadata(
        listImpressionMetadataRequest {
          dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
          filter = ListImpressionMetadataRequestKt.filter { entityKeys += ENTITY_KEY_AD_1 }
        }
      )

    assertThat(response.impressionMetadataList).hasSize(1)
    assertThat(response.impressionMetadataList[0].entityKeysList)
      .containsExactly(ENTITY_KEY_AD_1, ENTITY_KEY_CAMPAIGN_1)
    assertThat(response.impressionMetadataList[0].state)
      .isEqualTo(State.IMPRESSION_METADATA_STATE_DELETED)
  }

  companion object {
    private const val DATA_PROVIDER_RESOURCE_ID = "data-provider-1"
    private const val SYNCHRONIZATION_ATTEMPT_ID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    private const val IMPRESSION_METADATA_RESOURCE_ID = "impression-metadata-1"
    private const val MODEL_LINE_PREFIX =
      "modelProviders/model-provider-1/modelSuites/model-suite-1/modelLines/"
    private const val MODEL_LINE_1 = MODEL_LINE_PREFIX + "model-line-1"
    private const val MODEL_LINE_2 = MODEL_LINE_PREFIX + "model-line-2"
    private const val MODEL_LINE_3 = MODEL_LINE_PREFIX + "model-line-3"
    private const val BLOB_URI = "path/to/blob"
    private const val BLOB_TYPE_URL = "blob.type.url"
    private const val EVENT_GROUP_REFERENCE_ID = "group-1"

    private val CREATE_REQUEST_ID = UUID.randomUUID().toString()

    private val IMPRESSION_METADATA = impressionMetadata {
      dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
      impressionMetadataResourceId = IMPRESSION_METADATA_RESOURCE_ID
      cmmsModelLine = MODEL_LINE_1
      blobUri = BLOB_URI
      blobTypeUrl = BLOB_TYPE_URL
      eventGroupReferenceId = EVENT_GROUP_REFERENCE_ID
      interval = interval {
        startTime = timestamp { seconds = 1 }
        endTime = timestamp { seconds = 2 }
      }
    }

    private val IMPRESSION_METADATA_2 = impressionMetadata {
      dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
      impressionMetadataResourceId = "impression-metadata-2"
      cmmsModelLine = MODEL_LINE_2
      eventGroupReferenceId = "group-1"
      blobUri = "uri-1"
      blobTypeUrl = BLOB_TYPE_URL
      interval = interval {
        startTime = timestamp { seconds = 100 }
        endTime = timestamp { seconds = 200 }
      }
    }

    private val IMPRESSION_METADATA_3 = impressionMetadata {
      dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
      impressionMetadataResourceId = "impression-metadata-3"
      cmmsModelLine = MODEL_LINE_2
      eventGroupReferenceId = "group-2"
      blobUri = "uri-2"
      blobTypeUrl = BLOB_TYPE_URL
      interval = interval {
        startTime = timestamp { seconds = 300 }
        endTime = timestamp { seconds = 400 }
      }
    }

    private val IMPRESSION_METADATA_4 = impressionMetadata {
      dataProviderResourceId = DATA_PROVIDER_RESOURCE_ID
      impressionMetadataResourceId = "impression-metadata-4"
      cmmsModelLine = MODEL_LINE_3
      eventGroupReferenceId = "group-2"
      blobUri = "uri-3"
      blobTypeUrl = BLOB_TYPE_URL
      interval = interval {
        startTime = timestamp { seconds = 500 }
        endTime = timestamp { seconds = 600 }
      }
    }

    private val ENTITY_KEY_AD_1 = entityKey {
      entityType = "ad"
      entityId = "ad-1"
    }

    private val ENTITY_KEY_AD_2 = entityKey {
      entityType = "ad"
      entityId = "ad-2"
    }

    private val ENTITY_KEY_CAMPAIGN_1 = entityKey {
      entityType = "campaign"
      entityId = "campaign-1"
    }

    private val ENTITY_KEY_AD_SET_1 = entityKey {
      entityType = "ad_set"
      entityId = "adset-1"
    }

    private val IMPRESSION_METADATA_WITH_ENTITY_KEYS =
      IMPRESSION_METADATA.copy {
        entityKeys += ENTITY_KEY_AD_1
        entityKeys += ENTITY_KEY_CAMPAIGN_1
      }
  }
}
