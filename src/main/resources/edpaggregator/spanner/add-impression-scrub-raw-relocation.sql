-- liquibase formatted sql

-- changeset stevenwarejones:16 dbms:cloudspanner
START BATCH DDL;

ALTER TABLE ImpressionScrubPublication ADD COLUMN RawReplacementUri STRING(1024);
ALTER TABLE RawImpressionUploadFile ADD COLUMN CreateBlobUri STRING(MAX);

RUN BATCH;
