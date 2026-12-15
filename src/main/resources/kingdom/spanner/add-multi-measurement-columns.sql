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

-- changeset raimundoltdf:37 dbms:cloudspanner
-- comment: Add columns for Measurements of type MULTI, which may have one Requisition per base vector.

START BATCH DDL;

-- Identifier of the base vector that the Requisition is for, or NULL if the Measurement is not of
-- type MULTI.
ALTER TABLE Requisitions ADD COLUMN VectorIndex INT64;

-- Not NULL_FILTERED, so that NULL VectorIndex values collide and a Measurement of any other type
-- still has at most one Requisition per DataProvider.
CREATE UNIQUE INDEX RequisitionsByDataProviderIdAndVectorIndex
  ON Requisitions(MeasurementConsumerId, MeasurementId, DataProviderId, VectorIndex);

-- ModelLine of a Measurement of type MULTI, or NULL for any other type.
ALTER TABLE Measurements ADD COLUMN ModelProviderId INT64;
ALTER TABLE Measurements ADD COLUMN ModelSuiteId INT64;
ALTER TABLE Measurements ADD COLUMN ModelLineId INT64;
ALTER TABLE Measurements
  ADD CONSTRAINT FKey_Measurements_ModelLines
  FOREIGN KEY (ModelProviderId, ModelSuiteId, ModelLineId)
  REFERENCES ModelLines(ModelProviderId, ModelSuiteId, ModelLineId);

-- Population of the latest ModelRollout of the ModelLine when the Measurement was created, or NULL
-- if the Measurement is not of type MULTI.
ALTER TABLE Measurements ADD COLUMN PopulationDataProviderId INT64;
ALTER TABLE Measurements ADD COLUMN PopulationId INT64;
ALTER TABLE Measurements
  ADD CONSTRAINT FKey_Measurements_Populations
  FOREIGN KEY (PopulationDataProviderId, PopulationId)
  REFERENCES Populations(DataProviderId, PopulationId);

-- Serialized wfa.measurement.internal.kingdom.Measurement.ResultInfo of a succeeded Measurement of
-- type MULTI, whose result is neither signed nor encrypted, or NULL for any other Measurement. It
-- has no aggregator certificate, so it is not in DuchyMeasurementResults, and is kept out of
-- MeasurementDetails, which every Measurement update rewrites. BYTES rather than a PROTO column,
-- because Measurement.ResultInfo belongs to the internal API and is not in the Details proto
-- bundle.
ALTER TABLE Measurements ADD COLUMN PlaintextResult BYTES(MAX);

DROP INDEX RequisitionsByDataProviderId;

RUN BATCH;
