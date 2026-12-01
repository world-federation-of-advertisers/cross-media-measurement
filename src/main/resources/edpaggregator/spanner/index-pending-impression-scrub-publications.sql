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

-- changeset stevenwarejones:add-published-size-to-impression-scrub-publication dbms:cloudspanner
ALTER TABLE ImpressionScrubPublication ADD COLUMN PublishedSizeBytes INT64;

-- changeset stevenwarejones:index-pending-impression-scrub-publications dbms:cloudspanner
-- PublishedGeneration is NULL until commit. Include these rows in the index.
CREATE INDEX ImpressionScrubPublicationByOperationAndPublishedGeneration
ON ImpressionScrubPublication (DataProviderResourceId, OperationId, PublishedGeneration);
