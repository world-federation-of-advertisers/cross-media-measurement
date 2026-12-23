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

-- changeset raimundoltdf:38 dbms:cloudspanner
-- comment: Add columns for Measurements of type MULTI, which may have one Requisition per base vector.

START BATCH DDL;

-- Identifier of the base vector that the Requisition is for, or NULL if the Measurement is not of
-- type MULTI.
ALTER TABLE Requisitions ADD COLUMN VectorIndex INT64;

-- Enforces that a Measurement has at most one Requisition per (DataProvider, base vector) if it is
-- of type MULTI, or at most one Requisition per DataProvider otherwise. Hence the index is not
-- NULL_FILTERED.
CREATE UNIQUE INDEX RequisitionsByDataProviderIdAndVectorIndex
  ON Requisitions(MeasurementConsumerId, MeasurementId, DataProviderId, VectorIndex);

-- ModelLine of a Measurement that does not use consent signaling (type MULTI), or NULL otherwise.
ALTER TABLE Measurements ADD COLUMN ModelProviderId INT64;
ALTER TABLE Measurements ADD COLUMN ModelSuiteId INT64;
ALTER TABLE Measurements ADD COLUMN ModelLineId INT64;
ALTER TABLE Measurements
  ADD CONSTRAINT FKey_Measurements_ModelLines
  FOREIGN KEY (ModelProviderId, ModelSuiteId, ModelLineId)
  REFERENCES ModelLines(ModelProviderId, ModelSuiteId, ModelLineId);

-- Population associated with the Measurement. Set if and only if the ModelLine is set.
ALTER TABLE Measurements ADD COLUMN PopulationDataProviderId INT64;
ALTER TABLE Measurements ADD COLUMN PopulationId INT64;
ALTER TABLE Measurements
  ADD CONSTRAINT FKey_Measurements_Populations
  FOREIGN KEY (PopulationDataProviderId, PopulationId)
  REFERENCES Populations(DataProviderId, PopulationId);

-- Details of the result of a succeeded Measurement whose result is plaintext, or NULL otherwise.
ALTER TABLE Measurements
  ADD COLUMN PlaintextResultDetails `wfa.measurement.internal.kingdom.PlaintextResultDetails`;

DROP INDEX RequisitionsByDataProviderId;

RUN BATCH;
