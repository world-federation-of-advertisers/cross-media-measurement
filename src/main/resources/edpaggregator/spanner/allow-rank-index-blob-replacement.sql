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

-- changeset stevenwarejones:add-rank-index-blob-replacement-metadata dbms:cloudspanner
ALTER TABLE RankIndexBlob ADD COLUMN SnapshotTime TIMESTAMP;
ALTER TABLE RankIndexBlob ADD COLUMN ReplacementRankIndexBlobId INT64;
ALTER TABLE RankIndexBlob ADD COLUMN UnreplacedDayOnlyPoolOffset INT64 AS (
  IF(CAST(BlobType AS INT64) = 1 AND ReplacementRankIndexBlobId IS NULL, PoolOffset, NULL)
) STORED;

-- changeset stevenwarejones:add-unreplaced-day-only-rank-index-key dbms:cloudspanner
-- Keep the existing active natural key. Ordinary soft-deleted day-only maps
-- still own their slot; only a journaled replacement transfers it.
CREATE UNIQUE NULL_FILTERED INDEX RankIndexBlobByUnreplacedDayOnlyNaturalKey
  ON RankIndexBlob(
    DataProviderResourceId,
    RawImpressionUploadId,
    CmmsModelLine,
    UnreplacedDayOnlyPoolOffset
  );

-- changeset stevenwarejones:drop-original-day-only-rank-index-key dbms:cloudspanner
DROP INDEX RankIndexBlobByDayOnlyNaturalKey;
ALTER TABLE RankIndexBlob DROP COLUMN DayOnlyPoolOffset;

-- changeset stevenwarejones:13 dbms:cloudspanner
-- comment: Carry stable ordering across journaled replacements of tied snapshots.
ALTER TABLE RankIndexBlob ADD COLUMN SnapshotOrderKey STRING(MAX);
