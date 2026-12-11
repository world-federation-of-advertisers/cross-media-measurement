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

-- changeset stevenwarejones:39 dbms:cloudspanner
-- comment: Distribute per-consumer update-time scans and writes across 64 shards.
START BATCH DDL;

ALTER TABLE EventGroups ADD COLUMN EventGroupIndexShardId INT64 NOT NULL AS (
  ABS(MOD(FARM_FINGERPRINT(CAST(EventGroupId AS STRING)), 64))
) STORED;

CREATE INDEX EventGroupsByMeasurementConsumerShardUpdateTime ON EventGroups (
  MeasurementConsumerId, EventGroupIndexShardId, UpdateTime, ExternalEventGroupId
) STORING (State, EntityType);

RUN BATCH;
