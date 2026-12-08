-- liquibase formatted sql

-- changeset stevenwarejones:16 dbms:cloudspanner
START BATCH DDL;

ALTER TABLE ImpressionScrubPublication ADD COLUMN RawReplacementUri STRING(1024);
ALTER TABLE RawImpressionUploadFile ADD COLUMN CreateBlobUri STRING(MAX);

RUN BATCH;

-- changeset stevenwarejones:impression-scrub-replacement-source dbms:cloudspanner
START BATCH DDL;

-- The original upload location is distinct from the create-request identity
-- when healing registers a retained replacement under a new upload.
ALTER TABLE RawImpressionUploadFile ADD COLUMN ReplacementSourceBlobUri STRING(MAX);
ALTER TABLE RawImpressionUploadFile ADD COLUMN ReplacementSourceBlobGeneration INT64;
ALTER TABLE ImpressionScrubPublication ADD COLUMN VerifiedOriginalBlobCreateTime TIMESTAMP;

RUN BATCH;
