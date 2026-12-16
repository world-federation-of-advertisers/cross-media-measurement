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

-- changeset stevenwarejones:14 dbms:cloudspanner
START BATCH DDL;

CREATE TABLE ImpressionDeletions (
  DataProviderResourceId STRING(63) NOT NULL,
  ImpressionDeletionResourceId STRING(63) NOT NULL,
  Details BYTES(MAX) NOT NULL,
  State INT64 NOT NULL,
  CreateTime TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp=true),
  UpdateTime TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp=true),
  PreviousEtag STRING(128),
) PRIMARY KEY (DataProviderResourceId, ImpressionDeletionResourceId);

-- The reservation points to the one request that can change files for a DataProvider.
CREATE TABLE ActiveImpressionDeletions (
  DataProviderResourceId STRING(63) NOT NULL,
  ImpressionDeletionResourceId STRING(63) NOT NULL,
  CONSTRAINT ActiveImpressionDeletionRequest
    FOREIGN KEY (DataProviderResourceId, ImpressionDeletionResourceId)
    REFERENCES ImpressionDeletions (DataProviderResourceId, ImpressionDeletionResourceId),
) PRIMARY KEY (DataProviderResourceId);

RUN BATCH;
