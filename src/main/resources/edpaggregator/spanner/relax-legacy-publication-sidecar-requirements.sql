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
-- changeset stevenwarejones:relax-legacy-publication-sidecar-requirements dbms:cloudspanner
-- preconditions onFail:HALT onError:HALT
-- precondition-sql-check expectedResult:0 SELECT COUNT(*) FROM ImpressionScrubPublication WHERE ModelLine IS NOT NULL AND CommitTime IS NULL
-- comment: New raw publications do not use sidecars. Keep existing columns and values
-- so databases that applied the original migration can also upgrade.

ALTER TABLE ImpressionScrubPublication ALTER COLUMN SidecarUris ARRAY<STRING(MAX)>;
ALTER TABLE ImpressionScrubPublication ALTER COLUMN SidecarGenerations ARRAY<INT64>;
