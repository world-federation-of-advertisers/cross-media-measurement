-- liquibase formatted sql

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

-- changeset stevenwarejones:create-impression-scrub-publication dbms:cloudspanner
-- comment: Retain prepared impression publications across worker attempts.

CREATE TABLE ImpressionScrubPublication (
  DataProviderResourceId STRING(63) NOT NULL,
  OperationId STRING(36) NOT NULL,
  PublicationId STRING(43) NOT NULL,
  OriginalUri STRING(MAX) NOT NULL,
  OriginalGeneration INT64 NOT NULL,
  StagedUri STRING(MAX) NOT NULL,
  StagedGeneration INT64 NOT NULL,
  ModelLine STRING(MAX),
  SidecarUris ARRAY<STRING(MAX)> NOT NULL,
  SidecarGenerations ARRAY<INT64> NOT NULL,
  PublishedGeneration INT64,
  CommitTime TIMESTAMP OPTIONS (allow_commit_timestamp=true),
) PRIMARY KEY (DataProviderResourceId, OperationId, PublicationId),
ROW DELETION POLICY (OLDER_THAN(CommitTime, INTERVAL 30 DAY));
