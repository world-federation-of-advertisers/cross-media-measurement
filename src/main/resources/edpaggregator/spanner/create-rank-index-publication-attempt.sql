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

-- changeset marcopremier:31 dbms:cloudspanner
CREATE TABLE RankIndexPublicationAttempt (
  DataProviderResourceId STRING(63) NOT NULL,
  AttemptId STRING(36) NOT NULL,
  RawImpressionUploadResourceId STRING(63) NOT NULL,
  CmmsModelLine STRING(MAX) NOT NULL,
  PoolOffset INT64 NOT NULL,
  StorageBucket STRING(222) NOT NULL,
  SnapshotKey STRING(MAX) NOT NULL,
  DayOnlyKey STRING(MAX) NOT NULL,
  StartTime TIMESTAMP NOT NULL,
  ExpireTime TIMESTAMP NOT NULL,
  CommitTime TIMESTAMP OPTIONS (allow_commit_timestamp = true),
) PRIMARY KEY (DataProviderResourceId, AttemptId);

CREATE INDEX RankIndexPublicationAttemptByExpiry
  ON RankIndexPublicationAttempt(DataProviderResourceId, StorageBucket, CommitTime, ExpireTime);

-- changeset marcopremier:32 dbms:cloudspanner
ALTER TABLE RankIndexPublicationAttempt ADD COLUMN RequestId STRING(36);

ALTER TABLE RankIndexPublicationAttempt ADD COLUMN StoragePrefix STRING(MAX);

CREATE UNIQUE NULL_FILTERED INDEX RankIndexPublicationAttemptByRequestId
  ON RankIndexPublicationAttempt(RequestId);

ALTER TABLE RankIndexPublicationAttempt ADD COLUMN AdmissionId STRING(36);

ALTER TABLE RankIndexPublicationAttempt ADD COLUMN CleanedTime TIMESTAMP
  OPTIONS (allow_commit_timestamp = true);

CREATE INDEX RankIndexPublicationAttemptByCleanup
  ON RankIndexPublicationAttempt(DataProviderResourceId, StorageBucket, CleanedTime, CommitTime,
    ExpireTime, AttemptId);
