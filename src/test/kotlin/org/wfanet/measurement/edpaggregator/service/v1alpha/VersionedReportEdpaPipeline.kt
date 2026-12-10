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

package org.wfanet.measurement.edpaggregator.service.v1alpha

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.Truth.assertWithMessage
import com.google.protobuf.Descriptors
import io.grpc.Channel
import java.io.File
import java.time.Clock
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.runBlocking
import org.junit.runner.Description
import org.junit.runners.model.Statement
import org.wfanet.measurement.api.v2alpha.DataProvider
import org.wfanet.measurement.api.v2alpha.DataProviderCertificateKey
import org.wfanet.measurement.api.v2alpha.GetModelLineRequest
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ReplaceDataAvailabilityIntervalsRequest
import org.wfanet.measurement.dataprovider.DataProviderData
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.resultsfulfiller.ImpressionDataSourceProvider
import org.wfanet.measurement.edpaggregator.resultsfulfiller.ModelLineDataSource
import org.wfanet.measurement.edpaggregator.resultsfulfiller.ModelLineInfo
import org.wfanet.measurement.edpaggregator.testing.ResultsFulfillerTestHelper
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadataServiceGrpcKt.RequisitionMetadataServiceCoroutineStub
import org.wfanet.measurement.eventdataprovider.requisition.v2alpha.common.InMemoryVidIndexMap
import org.wfanet.measurement.integration.common.loadEncryptionPrivateKey
import org.wfanet.measurement.integration.common.loadSigningKey

/** Runs the real labeling and fulfillment workers against an in-process Kingdom. */
class VersionedReportEdpaPipeline(
  private val dataProvider: DataProvider,
  private val displayName: String,
  private val descriptor: Descriptors.Descriptor,
  private val reportDate: LocalDate,
  private val fixtures: List<ModelLineFixture>,
  getModelLine: suspend (GetModelLineRequest) -> ModelLine,
  publishAvailability: suspend (ReplaceDataAvailabilityIntervalsRequest) -> Unit,
) :
  VidLabelingPipelineTestHarness(
    PipelineHarnessConfig(
      dataProviderName = dataProvider.name,
      eventDescriptor = descriptor,
      eventTemplateFieldMapping = mapOf("display.viewable_fraction" to "viewable_fraction"),
      fixedDoubleColumns = mapOf("viewable_fraction" to 1.0),
      fixedStringColumns = mapOf("campaign_id" to ENTITY_ID),
      additionalEntityKeyColumns = mapOf(ENTITY_TYPE to "campaign_id"),
      getModelLine = getModelLine,
      extraModelLines = fixtures,
      includeDefaultModelLines = false,
      publishAvailability = publishAvailability,
      initialToday = reportDate,
      dispatcherClockUsesToday = true,
    )
  ) {
  fun run(block: suspend VersionedReportEdpaPipeline.() -> Unit) {
    ruleChain
      .apply(
        object : Statement() {
          override fun evaluate() {
            setUp()
            try {
              runBlocking { block() }
            } finally {
              tearDown()
            }
          }
        },
        Description.createTestDescription(javaClass, "versioned report EDPA pipeline"),
      )
      .evaluate()
  }

  suspend fun ingestImpressions() {
    // Availability is derived from the first and last impression. Span the entire report day.
    val startMicros = reportDate.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli() * 1_000
    val endMicros =
      reportDate.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli() * 1_000
    val span = endMicros - startMicros - 1
    val people = List(IMPRESSION_COUNT) { "person-$it" }
    writeRawEvents(
      "versioned-report",
      "impressions.parquet",
      people.mapIndexed { i, person ->
        RawEventFixture(
          "event-$i",
          person,
          reportDate,
          timestampMicros = startMicros + i * span / (people.size - 1),
        )
      },
    )
    finalizeRawUpload("versioned-report")
    awaitPipelineIdle()
    assertThat(listMetadata().map { it.modelLine }.toSet())
      .containsExactlyElementsIn(fixtures.map { it.name })
    for (fixture in fixtures) {
      assertThat(readLabeledPeople(fixture.name).map { it.personId })
        .containsExactlyElementsIn(people)
    }
  }

  suspend fun fulfillReports(channel: Channel, expectedAgeFilters: Map<String, String>) {
    val provider =
      DataProviderData(
        name = dataProvider.name,
        privateEncryptionKey = loadEncryptionPrivateKey("${displayName}_enc_private.tink"),
        signingKeyHandle =
          loadSigningKey("${displayName}_cs_cert.der", "${displayName}_cs_private.der"),
        certificateKey = checkNotNull(DataProviderCertificateKey.fromName(dataProvider.certificate)),
      )
    val selected = mutableSetOf<String>()
    val matchedModelLines = ConcurrentHashMap.newKeySet<String>()
    val groups =
      ResultsFulfillerTestHelper.fulfillTestRequisitions(
        provider,
        channel,
        RequisitionMetadataServiceCoroutineStub(edpaPublicServer.channel),
        ImpressionDataSourceProvider(
          impressionMetadataStub,
          providerName,
          StorageConfig(rootDirectory = File("/")),
          modelLineDataSources =
            fixtures.associate { it.name to ModelLineDataSource(outputPrefix, null, null) },
          modelLineStorageClientFactory = { metadataStorage },
        ),
        fixtures.associate { fixture ->
          val population = checkNotNull(fixture.populationSpec)
          fixture.name to
            ModelLineInfo(
              population,
              descriptor,
              InMemoryVidIndexMap.build(population),
              localAlias = null,
            )
        },
        kmsClient,
        tempFolder.newFolder("versioned-requisitions"),
        Clock.systemUTC(),
        onSelectedSource = { selected += it },
      ) { spec, requisition, frequencyVector ->
        val filter = requisition.events.eventGroupsList.single().value.filter.expression
        val expectedAgeFilter = expectedAgeFilters.getValue(spec.modelLine)
        val matchesAgeBucket = expectedAgeFilter in filter
        assertWithMessage("Impression count for %s: %s", spec.modelLine, filter)
          .that(frequencyVector.getTotalUncappedImpressions())
          .isEqualTo(if (matchesAgeBucket) IMPRESSION_COUNT.toLong() else 0L)
        if (matchesAgeBucket) matchedModelLines += spec.modelLine
      }
    assertThat(groups).isEqualTo(fixtures.size)
    assertThat(selected).containsExactlyElementsIn(fixtures.map { it.name })
    assertThat(matchedModelLines).containsExactlyElementsIn(fixtures.map { it.name })
  }

  companion object {
    const val ENTITY_TYPE = "campaign"
    const val ENTITY_ID = "versioned-report-campaign"
    private const val IMPRESSION_COUNT = 8
  }
}
