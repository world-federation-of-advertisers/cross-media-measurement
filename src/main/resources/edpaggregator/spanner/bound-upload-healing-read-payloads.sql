-- liquibase formatted sql

-- Copyright 2026 The Cross-Media Measurement Authors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--      http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- changeset marcopremier:28 dbms:cloudspanner
-- comment: Bound persisted fields used by the metadata and step read APIs.

START BATCH DDL;

ALTER TABLE UploadHealingOperation ADD CONSTRAINT UploadHealingOperationReadPayloadBound
  CHECK (
    BYTE_LENGTH(Reason) <= 8192
    AND BYTE_LENGTH(LabeledImpressionsBlobPrefix) <= 2048
    AND ARRAY_LENGTH(RawImpressionUploadCorrectionCandidateIds) <= 512
  );

ALTER TABLE UploadHealingStep ADD CONSTRAINT UploadHealingStepReadPayloadBound
  CHECK (
    BYTE_LENGTH(LabeledOutputManifest) <= 1048576
    AND BYTE_LENGTH(CmmsModelLine) <= 1024
  );

RUN BATCH;
