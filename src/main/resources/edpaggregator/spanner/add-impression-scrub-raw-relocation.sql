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

-- changeset stevenwarejones:18 dbms:cloudspanner
START BATCH DDL;

ALTER TABLE ImpressionScrubPublication ADD COLUMN RawReplacementUri STRING(1024);
ALTER TABLE RawImpressionUploadFile ADD COLUMN CreateBlobUri STRING(MAX);

RUN BATCH;

-- changeset stevenwarejones:19 dbms:cloudspanner
START BATCH DDL;

-- The original upload location is distinct from the create-request identity
-- when healing registers a retained replacement under a new upload.
ALTER TABLE RawImpressionUploadFile ADD COLUMN ReplacementSourceBlobUri STRING(MAX);
ALTER TABLE RawImpressionUploadFile ADD COLUMN ReplacementSourceBlobGeneration INT64;
ALTER TABLE ImpressionScrubPublication ADD COLUMN VerifiedOriginalBlobCreateTime TIMESTAMP;

RUN BATCH;
