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

-- changeset stevenwarejones:create-impression-scrub-fence-attempt dbms:cloudspanner
-- The highest WorkItem attempt outlives the active fence.
CREATE TABLE ImpressionScrubFenceAttempt (
  DataProviderResourceId STRING(63) NOT NULL,
  OperationId STRING(36) NOT NULL,
  AttemptNumber INT64 NOT NULL,
) PRIMARY KEY (DataProviderResourceId, OperationId);
