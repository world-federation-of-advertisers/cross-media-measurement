-- Copyright 2026 The Cross-Media Measurement Authors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Prefer EventGroups recorded in saved result summaries. Resolve ownership against
-- the report owner's EventGroup directory without changing the BasicReport or
-- interpreting metrics. If no nonempty EventGroup IDs are recorded, use the
-- Campaign Group's reachable membership instead. DIFFERENCE and INTERSECTION
-- Campaign Groups can include more EventGroups than the report measured.
-- MembershipSources identifies the selected evidence; UnresolvedMembershipCount
-- counts distinct references that could not be resolved for the output provider.
-- Unknown providers remain NULL and are visible only to platform operators.
-- Includes terminal reports: SUCCEEDED (4), FAILED (5), and INVALID (6).
-- Every join is scoped by MeasurementConsumer or DataProvider as appropriate.
-- ReportCreateTime is report creation; EdpFulfilledTime is the last requisition
-- fulfillment once every requisition for that provider and report is fulfilled.

MERGE INTO `${project_id}.${dataset}.${table_name}` T
USING (
WITH basic_reports AS (
  SELECT br.*,
    EXISTS (
      SELECT 1 FROM UNNEST(JSON_QUERY_ARRAY(br.RecordedEventGroups)) summary
      WHERE NULLIF(JSON_VALUE(summary, '$.CmmsEventGroupId'), '') IS NOT NULL
    ) AS HasRecordedEventGroups
  FROM (
    SELECT * FROM EXTERNAL_QUERY(
      'projects/${project_id}/locations/${region}/connections/reporting-conn',
      '''SELECT
        mc.CmmsMeasurementConsumerId,
        br.ExternalBasicReportId,
        br.ExternalReportId,
        br.ExternalCampaignGroupId,
        br.State,
        br.CreateTime,
        -- Export only membership evidence. Metrics and stored requests stay in Spanner.
        TO_JSON_STRING(ARRAY(
          SELECT AS STRUCT
            component.cmms_data_provider_id AS CmmsDataProvider,
            event_group.cmms_measurement_consumer_id AS CmmsMeasurementConsumerId,
            event_group.cmms_event_group_id AS CmmsEventGroupId
          FROM UNNEST(br.BasicReportResultDetails.result_groups) result_group
          CROSS JOIN UNNEST(result_group.results) result
          CROSS JOIN UNNEST(result.metadata.reporting_unit_summary.reporting_unit_component_summary) component
          LEFT JOIN UNNEST(component.event_group_summaries) event_group ON TRUE
        )) AS RecordedEventGroups
      FROM BasicReports br
      JOIN MeasurementConsumers mc
        ON br.MeasurementConsumerId = mc.MeasurementConsumerId
      WHERE br.State IN (4, 5, 6)''')
  ) br
),
event_groups AS (
  SELECT * FROM EXTERNAL_QUERY(
    'projects/${project_id}/locations/${region}/connections/reporting-postgres-conn',
    '''SELECT DISTINCT
      mc.cmmsmeasurementconsumerid AS CmmsMeasurementConsumerId,
      eg.cmmsdataproviderid AS CmmsDataProvider,
      eg.cmmseventgroupid AS CmmsEventGroupId
    FROM eventgroups eg
    JOIN measurementconsumers mc
      ON mc.measurementconsumerid = eg.measurementconsumerid
    WHERE eg.cmmsdataproviderid <> '' AND eg.cmmseventgroupid <> ''
    ''')
),
campaign_group_event_groups AS (
  SELECT * FROM EXTERNAL_QUERY(
    'projects/${project_id}/locations/${region}/connections/reporting-postgres-conn',
    '''WITH RECURSIVE
      -- Edges between expression nodes inside one ReportingSet tree. Split into
      -- a non-recursive CTE so the recursive term below self-references once,
      -- which is all Postgres permits.
      expression_edges AS (
        SELECT measurementconsumerid, reportingsetid,
               setexpressionid AS parentsetexpressionid,
               lefthandsetexpressionid AS childsetexpressionid
        FROM setexpressions
        WHERE lefthandsetexpressionid IS NOT NULL
        UNION ALL
        SELECT measurementconsumerid, reportingsetid,
               setexpressionid, righthandsetexpressionid
        FROM setexpressions
        WHERE righthandsetexpressionid IS NOT NULL
      ),
      -- Expression nodes that name another ReportingSet as an operand.
      expression_reporting_sets AS (
        SELECT measurementconsumerid, reportingsetid, setexpressionid,
               lefthandreportingsetid AS referencedreportingsetid
        FROM setexpressions
        WHERE lefthandreportingsetid IS NOT NULL
        UNION ALL
        SELECT measurementconsumerid, reportingsetid, setexpressionid,
               righthandreportingsetid
        FROM setexpressions
        WHERE righthandreportingsetid IS NOT NULL
      ),
      -- Every expression node reachable from a composite ReportingSet root.
      expression_nodes AS (
        SELECT measurementconsumerid, reportingsetid, setexpressionid
        FROM reportingsets
        WHERE setexpressionid IS NOT NULL
        UNION
        SELECT e.measurementconsumerid, e.reportingsetid, e.childsetexpressionid
        FROM expression_edges e
        JOIN expression_nodes n
          ON n.measurementconsumerid = e.measurementconsumerid
          AND n.reportingsetid = e.reportingsetid
          AND n.setexpressionid = e.parentsetexpressionid
      ),
      -- ReportingSet -> ReportingSet references, collapsed across the tree.
      reporting_set_edges AS (
        SELECT DISTINCT n.measurementconsumerid,
               n.reportingsetid AS parentreportingsetid,
               r.referencedreportingsetid AS childreportingsetid
        FROM expression_nodes n
        JOIN expression_reporting_sets r
          ON r.measurementconsumerid = n.measurementconsumerid
          AND r.reportingsetid = n.reportingsetid
          AND r.setexpressionid = n.setexpressionid
      ),
      -- Transitive closure. UNION dedupes, so a reference cycle terminates.
      campaign_group_members AS (
        SELECT measurementconsumerid,
               reportingsetid AS rootreportingsetid,
               reportingsetid AS memberreportingsetid
        FROM reportingsets
        UNION
        SELECT m.measurementconsumerid, m.rootreportingsetid, e.childreportingsetid
        FROM campaign_group_members m
        JOIN reporting_set_edges e
          ON e.measurementconsumerid = m.measurementconsumerid
          AND e.parentreportingsetid = m.memberreportingsetid
      )
      SELECT DISTINCT
        mc.cmmsmeasurementconsumerid AS CmmsMeasurementConsumerId,
        rs.externalreportingsetid AS ExternalCampaignGroupId,
        eg.cmmsdataproviderid AS CmmsDataProvider,
        eg.cmmseventgroupid AS CmmsEventGroupId
      FROM reportingsets rs
      JOIN measurementconsumers mc
        ON mc.measurementconsumerid = rs.measurementconsumerid
      JOIN campaign_group_members m
        ON m.measurementconsumerid = rs.measurementconsumerid
        AND m.rootreportingsetid = rs.reportingsetid
      JOIN reportingseteventgroups rseg
        ON rseg.measurementconsumerid = m.measurementconsumerid
        AND rseg.reportingsetid = m.memberreportingsetid
      JOIN eventgroups eg
        ON rseg.measurementconsumerid = eg.measurementconsumerid
        AND rseg.eventgroupid = eg.eventgroupid''')
),
saved_memberships AS (
  SELECT DISTINCT
    br.CmmsMeasurementConsumerId,
    br.ExternalBasicReportId,
    NULLIF(JSON_VALUE(summary, '$.CmmsDataProvider'), '') AS RecordedDataProvider,
    NULLIF(JSON_VALUE(summary, '$.CmmsMeasurementConsumerId'), '') AS RecordedMeasurementConsumer,
    NULLIF(JSON_VALUE(summary, '$.CmmsEventGroupId'), '') AS RecordedEventGroup
  FROM basic_reports br
  CROSS JOIN UNNEST(JSON_QUERY_ARRAY(br.RecordedEventGroups)) summary
  WHERE br.HasRecordedEventGroups
),
resolved_saved_memberships AS (
  SELECT
    saved.CmmsMeasurementConsumerId,
    saved.ExternalBasicReportId,
    COALESCE(saved.RecordedDataProvider,
      IF(COUNT(DISTINCT eg.CmmsDataProvider) = 1, ANY_VALUE(eg.CmmsDataProvider), NULL)
    ) AS CmmsDataProvider,
    IF(COUNT(DISTINCT eg.CmmsDataProvider) = 1, saved.RecordedEventGroup, NULL) AS CmmsEventGroupId,
    IF(COUNT(DISTINCT eg.CmmsDataProvider) = 1, NULL,
      FORMAT('%T', STRUCT(saved.ExternalBasicReportId, saved.RecordedDataProvider,
        saved.RecordedMeasurementConsumer, saved.RecordedEventGroup))
    ) AS UnresolvedMembership
  FROM saved_memberships saved
  LEFT JOIN event_groups eg
    ON saved.CmmsMeasurementConsumerId = eg.CmmsMeasurementConsumerId
    AND saved.RecordedEventGroup = eg.CmmsEventGroupId
    AND (saved.RecordedMeasurementConsumer IS NULL
      OR saved.RecordedMeasurementConsumer = saved.CmmsMeasurementConsumerId)
    AND (saved.RecordedDataProvider IS NULL
      OR saved.RecordedDataProvider = eg.CmmsDataProvider)
  GROUP BY saved.CmmsMeasurementConsumerId, saved.ExternalBasicReportId,
    saved.RecordedDataProvider, saved.RecordedMeasurementConsumer, saved.RecordedEventGroup
),
memberships AS (
  SELECT
    br.CmmsMeasurementConsumerId, br.ExternalReportId, br.State, br.CreateTime,
    saved.CmmsDataProvider, saved.CmmsEventGroupId,
    'RECORDED_RESULTS' AS MembershipSource, saved.UnresolvedMembership
  FROM basic_reports br
  JOIN resolved_saved_memberships saved
    ON br.CmmsMeasurementConsumerId = saved.CmmsMeasurementConsumerId
    AND br.ExternalBasicReportId = saved.ExternalBasicReportId
  UNION ALL
  SELECT
    br.CmmsMeasurementConsumerId, br.ExternalReportId, br.State, br.CreateTime,
    cg.CmmsDataProvider, cg.CmmsEventGroupId,
    'CAMPAIGN_GROUP' AS MembershipSource,
    IF(cg.CmmsEventGroupId IS NULL,
      FORMAT('%T', STRUCT(br.ExternalBasicReportId, br.ExternalCampaignGroupId)), NULL
    ) AS UnresolvedMembership
  FROM basic_reports br
  LEFT JOIN campaign_group_event_groups cg
    ON br.CmmsMeasurementConsumerId = cg.CmmsMeasurementConsumerId
    AND br.ExternalCampaignGroupId = cg.ExternalCampaignGroupId
  WHERE NOT br.HasRecordedEventGroups
)
%{ if include_platform_columns }
SELECT
  * EXCEPT (
    ReportState, CmmsMeasurementConsumer, ReportCreateTime, EdpFulfilledTime,
    MembershipSources, UnresolvedMembershipCount
  ),
  COUNT(DISTINCT CmmsDataProvider) OVER (
    PARTITION BY CmmsMeasurementConsumer, ExternalReportId
  ) AS EdpCount,
  ReportState,
  CmmsMeasurementConsumer,
  ReportCreateTime,
  EdpFulfilledTime,
  MembershipSources,
  UnresolvedMembershipCount
FROM (
%{ endif }
SELECT
  base.ExternalReportId,
  base.CmmsDataProvider,
  COUNT(DISTINCT base.CmmsEventGroupId) AS EventGroupCount,
  ARRAY_AGG(DISTINCT base.CmmsEventGroupId IGNORE NULLS) AS CmmsEventGroupIds,
  ARRAY_AGG(DISTINCT base.CampaignName IGNORE NULLS) AS CampaignNames,
  ARRAY_AGG(DISTINCT base.BrandName IGNORE NULLS) AS BrandNames
%{ if !include_platform_columns }
  ,
  ARRAY_AGG(DISTINCT base.EntityType IGNORE NULLS) AS EntityTypes,
  ARRAY_AGG(DISTINCT base.EntityId IGNORE NULLS) AS EntityIds
%{ endif }
  ,
  CASE ANY_VALUE(base.State)
    WHEN 1 THEN 'CREATED'
    WHEN 2 THEN 'REPORT_CREATED'
    WHEN 3 THEN 'UNPROCESSED_RESULTS_READY'
    WHEN 4 THEN 'SUCCEEDED'
    WHEN 5 THEN 'FAILED'
    WHEN 6 THEN 'INVALID'
    ELSE 'UNSPECIFIED'
  END AS ReportState,
  -- Columns added after the initial schema go last, in the order they were
  -- added. BigQuery can only append when altering an existing table, so a
  -- column declared earlier lands at the end on already-deployed tables. The
  -- explicit MERGE insert columns avoid depending on physical column order.
  base.CmmsMeasurementConsumer,
  -- NULL for the row that groups BasicReports with no ExternalReportId, since
  -- it spans many reports.
  IF(
    base.ExternalReportId IS NULL, NULL, ANY_VALUE(base.CreateTime)
  ) AS ReportCreateTime,
  ANY_VALUE(base.EdpFulfilledTime) AS EdpFulfilledTime,
  ARRAY_AGG(DISTINCT base.MembershipSource) AS MembershipSources,
  COUNT(DISTINCT base.UnresolvedMembership) AS UnresolvedMembershipCount
FROM (
  SELECT
    membership.CmmsMeasurementConsumerId AS CmmsMeasurementConsumer,
    membership.ExternalReportId,
    membership.State,
    membership.CreateTime,
    membership.CmmsDataProvider,
    membership.CmmsEventGroupId,
    membership.MembershipSource,
    membership.UnresolvedMembership,
    keg.CampaignName,
    keg.BrandName,
    keg.EntityType,
    keg.EntityId,
    rq.EdpFulfilledTime
  FROM memberships membership
  LEFT JOIN (
    -- Kingdom Spanner: event group -> campaign/brand/entity metadata.
    -- EventGroups and DataProviders are pulled as separate EXTERNAL_QUERY
    -- calls and joined here: a join inside the pushed-down query is not root
    -- partitionable under Data Boost. Mirrors mc_details.sql.
    SELECT
      `${project_id}.dashboard.externalIdToApiId`(kdp.ExternalDataProviderId) AS CmmsDataProvider,
      `${project_id}.dashboard.externalIdToApiId`(keg.ExternalEventGroupId) AS CmmsEventGroupId,
      keg.EntityType,
      keg.EntityId,
      keg.CampaignName,
      keg.BrandName
    FROM (
      SELECT * FROM EXTERNAL_QUERY(
        'projects/${project_id}/locations/${region}/connections/kingdom-conn',
        '''SELECT
          eg.DataProviderId,
          eg.ExternalEventGroupId,
          eg.EntityType,
          eg.EntityId,
          JSON_VALUE(TO_JSON(eg.EventGroupDetails), '$.metadata.adMetadata.campaignMetadata.campaignName') AS CampaignName,
          JSON_VALUE(TO_JSON(eg.EventGroupDetails), '$.metadata.adMetadata.campaignMetadata.brandName') AS BrandName
        FROM EventGroups eg''')
    ) keg
    JOIN (
      SELECT * FROM EXTERNAL_QUERY(
        'projects/${project_id}/locations/${region}/connections/kingdom-conn',
        '''SELECT
          dp.DataProviderId,
          dp.ExternalDataProviderId
        FROM DataProviders dp''')
    ) kdp
      ON keg.DataProviderId = kdp.DataProviderId
  ) keg
    ON membership.CmmsDataProvider = keg.CmmsDataProvider
    AND membership.CmmsEventGroupId = keg.CmmsEventGroupId
  LEFT JOIN (
    -- EDP Aggregator Spanner: per DataProvider and report, the latest fulfilled
    -- time, only once every Requisition is FULFILLED (4).
    SELECT
      DataProviderResourceId,
      CmmsMeasurementConsumer,
      ExternalReportId,
      IF(COUNTIF(State != 4) = 0, MAX(FulfilledTime), NULL) AS EdpFulfilledTime
    FROM EXTERNAL_QUERY(
      'projects/${project_id}/locations/${region}/connections/edp-aggregator-conn',
      '''SELECT
        rm.DataProviderResourceId,
        REGEXP_EXTRACT(rm.Report, 'measurementConsumers/([^/]+)/') AS CmmsMeasurementConsumer,
        REGEXP_EXTRACT(rm.Report, 'reports/([^/]+)$') AS ExternalReportId,
        CAST(rm.State AS INT64) AS State,
        rma_fulfilled.CreateTime AS FulfilledTime
      FROM RequisitionMetadata rm
      LEFT JOIN RequisitionMetadataActions rma_fulfilled
        ON rm.DataProviderResourceId = rma_fulfilled.DataProviderResourceId
        AND rm.RequisitionMetadataId = rma_fulfilled.RequisitionMetadataId
        AND CAST(rma_fulfilled.CurrentState AS INT64) = 4''')
    GROUP BY DataProviderResourceId, CmmsMeasurementConsumer, ExternalReportId
  ) rq
    ON membership.CmmsDataProvider = rq.DataProviderResourceId
    AND membership.CmmsMeasurementConsumerId = rq.CmmsMeasurementConsumer
    AND membership.ExternalReportId = rq.ExternalReportId
) base
GROUP BY base.CmmsMeasurementConsumer, base.ExternalReportId, base.CmmsDataProvider
%{ if include_platform_columns }
)
%{ endif }

) S
ON FALSE
WHEN NOT MATCHED THEN INSERT (
  ExternalReportId, CmmsDataProvider, EventGroupCount, CmmsEventGroupIds,
  CampaignNames, BrandNames,
%{ if include_platform_columns }
  EdpCount,
%{ else }
  EntityTypes, EntityIds,
%{ endif }
  ReportState, CmmsMeasurementConsumer, ReportCreateTime, EdpFulfilledTime,
  MembershipSources, UnresolvedMembershipCount
) VALUES (
  S.ExternalReportId, S.CmmsDataProvider, S.EventGroupCount, S.CmmsEventGroupIds,
  S.CampaignNames, S.BrandNames,
%{ if include_platform_columns }
  S.EdpCount,
%{ else }
  S.EntityTypes, S.EntityIds,
%{ endif }
  S.ReportState, S.CmmsMeasurementConsumer, S.ReportCreateTime, S.EdpFulfilledTime,
  S.MembershipSources, S.UnresolvedMembershipCount
)
WHEN NOT MATCHED BY SOURCE THEN DELETE;
