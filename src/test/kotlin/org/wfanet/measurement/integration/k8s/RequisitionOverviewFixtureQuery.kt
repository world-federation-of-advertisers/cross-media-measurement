/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.integration.k8s

import org.wfanet.measurement.edpaggregator.deploy.gcloud.dashboard.testing.DashboardSqlTemplates.fixtureSourceQuery
import org.wfanet.measurement.edpaggregator.deploy.gcloud.dashboard.testing.DashboardSqlTemplates.readSqlFile

/** Builds the production requisition overview SELECT over synthetic federated source rows. */
class RequisitionOverviewFixtureQuery {
  private val fixtures =
    mapOf(
      "RequisitionMetadata" to
        """
        SELECT * FROM UNNEST([
          STRUCT<DataProviderResourceId STRING, Report STRING, CmmsMeasurementConsumer STRING,
                 State INT64, RefusalMessage STRING, CmmsCreateTime TIMESTAMP, FulfilledTime TIMESTAMP>
          ('fixture-dp', 'measurementConsumers/$MC_ALPHA/reports/$REPORT_SHARED', '$MC_ALPHA',
           4, NULL, TIMESTAMP '2026-01-01 00:00:00+00', TIMESTAMP '2026-01-01 00:00:01+00'),
          ('fixture-dp', 'measurementConsumers/$MC_BETA/reports/$REPORT_SHARED', '$MC_BETA',
           4, NULL, TIMESTAMP '2026-01-01 00:00:00+00', TIMESTAMP '2026-01-01 00:00:01+00'),
          ('fixture-dp', 'measurementConsumers/$MC_UNMATCHED/reports/$REPORT_SHARED', '$MC_UNMATCHED',
           4, NULL, TIMESTAMP '2026-01-01 00:00:00+00', TIMESTAMP '2026-01-01 00:00:01+00'),
          ('fixture-dp', 'measurementConsumers/$MC_ALPHA/reports/$REPORT_MISSING', '$MC_ALPHA',
           4, NULL, TIMESTAMP '2026-01-01 00:00:00+00', TIMESTAMP '2026-01-01 00:00:01+00')])
        """,
      "BasicReports" to
        """
        SELECT * FROM UNNEST([
          STRUCT<CmmsMeasurementConsumerId STRING, State INT64, ExternalReportId STRING,
                 ReportStartYear STRING, ReportStartMonth STRING, ReportStartDay STRING,
                 ReportEndYear STRING, ReportEndMonth STRING, ReportEndDay STRING,
                 ImpressionQualificationFilters STRING, ReportTitle STRING,
                 ResultGroupTitles STRING, ResultGroupMetricFrequencies STRING>
          ('$MC_ALPHA', 4, '$REPORT_SHARED', '2026', '1', '1', '2026', '1', '31',
           '[{"id":"alpha"}]', 'Alpha Title', 'Alpha Group', 'WEEKLY'),
          ('$MC_BETA', 5, '$REPORT_SHARED', '2026', '2', '1', '2026', '2', '28',
           '[{"id":"beta"}]', 'Beta Title', 'Beta Group', 'TOTAL')])
        """,
    )

  /** Returns the source SELECT without reading or writing any deployed table. */
  fun sourceQuery(): String = fixtureSourceQuery(readSqlFile("requisition_overview.sql"), fixtures)

  companion object {
    const val MC_ALPHA = "mc-alpha"
    const val MC_BETA = "mc-beta"
    const val MC_UNMATCHED = "mc-unmatched"
    const val REPORT_SHARED = "r-shared"
    const val REPORT_MISSING = "r-missing"
  }
}
