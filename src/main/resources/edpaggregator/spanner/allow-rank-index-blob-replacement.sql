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
ALTER TABLE RankIndexBlob ADD COLUMN LogicalPoolOffset INT64 AS
  (IF(ReplacementRankIndexBlobId IS NULL, PoolOffset, NULL)) STORED;

-- changeset stevenwarejones:add-rank-index-blob-logical-key dbms:cloudspanner
-- Ordinary soft-deleted rows still own their slot. A journaled swap transfers
-- it to the replacement while retaining the old row and its immutable fields.
CREATE UNIQUE NULL_FILTERED INDEX RankIndexBlobByLogicalKey
  ON RankIndexBlob(DataProviderResourceId, RawImpressionUploadId, CmmsModelLine, BlobType, LogicalPoolOffset);

-- changeset stevenwarejones:drop-rank-index-blob-natural-key dbms:cloudspanner
DROP INDEX RankIndexBlobByNaturalKey;

-- changeset stevenwarejones:13 dbms:cloudspanner
-- comment: Carry stable ordering across journaled replacements of tied snapshots.
ALTER TABLE RankIndexBlob ADD COLUMN SnapshotOrderKey STRING(MAX);
