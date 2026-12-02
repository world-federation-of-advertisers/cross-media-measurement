-- liquibase formatted sql

-- changeset spanner:create-impression-deletion-schema dbms:cloudspanner
START BATCH DDL;

CREATE TABLE ImpressionDeletions (
  DataProviderResourceId STRING(63) NOT NULL,
  ImpressionDeletionResourceId STRING(63) NOT NULL,
  Details BYTES(MAX) NOT NULL,
  State INT64 NOT NULL,
  CreateTime TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp=true),
  UpdateTime TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp=true),
  PreviousEtag STRING(128),
) PRIMARY KEY (DataProviderResourceId, ImpressionDeletionResourceId);

-- The reservation points to the one request that can change files for a DataProvider.
CREATE TABLE ActiveImpressionDeletions (
  DataProviderResourceId STRING(63) NOT NULL,
  ImpressionDeletionResourceId STRING(63) NOT NULL,
  CONSTRAINT ActiveImpressionDeletionRequest
    FOREIGN KEY (DataProviderResourceId, ImpressionDeletionResourceId)
    REFERENCES ImpressionDeletions (DataProviderResourceId, ImpressionDeletionResourceId),
) PRIMARY KEY (DataProviderResourceId);

RUN BATCH;
