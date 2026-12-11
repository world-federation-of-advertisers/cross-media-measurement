# Copyright 2025 The Cross-Media Measurement Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""A tool for fetching, correcting, and updating a report."""

from dataclasses import asdict
from dataclasses import dataclass
import json
import traceback
from typing import Any
from typing import Optional
from typing import TypeAlias
from collections.abc import Iterable

from absl import logging
from google.protobuf import json_format

from noiseninja import noise_correction_value_logging
from noiseninja.noised_measurements import Measurement
from noiseninja.noised_measurements import MeasurementSet
from report.report import ConstraintViolation
from wfa.measurement.internal.reporting.postprocessing import \
    report_summary_v2_pb2
from wfa.measurement.internal.reporting.postprocessing import \
    report_post_processor_result_pb2
from tools import report_conversion
from tools import post_process_report_summary_v2
from tools.potential_direct_result_minimum_thresholds import (
    PotentialDirectResultMinimumThresholds,
)
from wfa.measurement.internal.reporting.v2 import noise_mechanism_pb2
from wfa.measurement.internal.reporting.v2 import report_result_pb2
from wfa.measurement.internal.reporting.v2 import report_results_service_pb2
from wfa.measurement.internal.reporting.v2 import report_results_service_pb2_grpc
from wfa.measurement.internal.reporting.v2 import reporting_set_pb2
from wfa.measurement.internal.reporting.v2 import reporting_sets_service_pb2
from wfa.measurement.internal.reporting.v2 import reporting_sets_service_pb2_grpc
from wfa.measurement.internal.reporting.v2 import result_group_pb2

ReportQuality = report_post_processor_result_pb2.ReportQuality
ReportingSet = reporting_set_pb2.ReportingSet
ReportPostProcessorStatus = report_post_processor_result_pb2.ReportPostProcessorStatus
ReportPostProcessorResult = report_post_processor_result_pb2.ReportPostProcessorResult
ReportSummaryV2 = report_summary_v2_pb2.ReportSummaryV2
ReportSummarySetResult = ReportSummaryV2.ReportSummarySetResult
ReportSummaryWindowResult = ReportSummarySetResult.ReportSummaryWindowResult
ReportSummaryV2Processor = post_process_report_summary_v2.ReportSummaryV2Processor
ListReportingSetResultsRequest = report_results_service_pb2.ListReportingSetResultsRequest

MeasurementPolicy: TypeAlias = str
AddProcessedResultValuesRequest = report_results_service_pb2.AddProcessedResultValuesRequest
BasicMetricSet = result_group_pb2.ResultGroup.MetricSet.BasicMetricSet
BatchGetReportingSetsRequest = reporting_sets_service_pb2.BatchGetReportingSetsRequest
ReportingWindowEntry = AddProcessedResultValuesRequest.ProcessedReportingSetResult.ReportingWindowEntry
ReportingSetResult = report_result_pb2.ReportingSetResult

_BATCH_GET_REPORTING_SETS_LIMIT = 1000

_SUCCESS_STATUS_CODES = frozenset({
    ReportPostProcessorStatus.SOLUTION_FOUND_WITH_HIGHS,
    ReportPostProcessorStatus.SOLUTION_FOUND_WITH_OSQP,
    ReportPostProcessorStatus.PARTIAL_SOLUTION_FOUND_WITH_HIGHS,
    ReportPostProcessorStatus.PARTIAL_SOLUTION_FOUND_WITH_OSQP,
    ReportPostProcessorStatus.CORRECTION_SKIPPED,
})


@dataclass(frozen=True)
class _ReportingSetMetadata:
    """Source ReportingSet properties needed for diagnostics and correction."""

    primitive_reporting_set_ids: frozenset[str]
    source_type: str
    source_operation: str


@dataclass(frozen=True)
class ReportingSetDiagnosticContext:
    """Source identifiers for one reporting-set result."""

    external_reporting_set_id: str
    external_reporting_set_result_id: int
    primitive_reporting_set_ids: tuple[str, ...]
    data_provider_resource_names: tuple[str, ...]
    window_end_dates: tuple[str, ...]


@dataclass(frozen=True)
class FrequencyBucketDiagnostic:
    """One populated pre-correction frequency bucket."""

    frequency: int
    value: int
    standard_deviation: float


@dataclass(frozen=True)
class MeasurementDiagnosticContext:
    """Classification and values for one input measurement set."""

    external_reporting_set_result_id: int
    impression_qualification_filter_type: str
    external_impression_qualification_filter_id: str
    venn_diagram_region_type: str
    source_reporting_set_type: str
    source_reporting_set_root_operation: str
    metric_frequency: str
    window_type: str
    is_cumulative: bool
    measurement_type: str
    data_provider_count: int
    window_end_date: str
    reach_value: int | None
    reach_standard_deviation: float | None
    impression_count_value: int | None
    impression_count_standard_deviation: float | None
    frequency_buckets: tuple[FrequencyBucketDiagnostic, ...]
    frequency_bucket_count: int | None
    frequency_bucket_sum: int | None
    reach_minus_frequency_bucket_sum: int | None
    minimum_impressions_from_frequency: int | None
    impressions_minus_minimum_from_frequency: int | None
    potential_direct_thresholding_eligible: bool
    threshold_uncertainty_applied_to: tuple[str, ...]
    threshold_uncertainty_skip_reason: str
    threshold_min_users: int | None
    threshold_min_impressions: int | None


@dataclass(frozen=True)
class ReportSummaryProcessingResult:
    """Result and bounded exception metadata for one report summary."""

    report_summary_index: int
    result: ReportPostProcessorResult
    constraint_violations: tuple[ConstraintViolation, ...]
    reporting_set_contexts: tuple[ReportingSetDiagnosticContext, ...]
    measurement_contexts: tuple[MeasurementDiagnosticContext, ...]
    internal_error_type: str | None
    internal_error_traceback: str | None


def _summary_failed(summary_result: ReportSummaryProcessingResult) -> bool:
    result = summary_result.result
    return (
        result.status.status_code not in _SUCCESS_STATUS_CODES
        or bool(result.large_corrections)
    )


class NoiseCorrectionFailure(ValueError):
    """Indicates that one or more report summaries could not be corrected."""

    def __init__(
        self, summary_results: Iterable[ReportSummaryProcessingResult]
    ):
        self.summary_results = tuple(summary_results)
        failed_count = sum(
            _summary_failed(summary_result)
            for summary_result in self.summary_results
        )
        super().__init__(
            f"Noise correction failed for {failed_count} of "
            f"{len(self.summary_results)} report summaries."
        )


def _get_cmms_data_provider_id(edp_name: str) -> str:
    """Converts an EDP resource name to a raw CMMS DataProvider ID."""
    return edp_name.split("/")[-1]


_MAX_LOGGED_CONSTRAINT_VIOLATIONS = 25
_MAX_INTERNAL_ERROR_TRACEBACK_FRAMES = 20
_MAX_INTERNAL_ERROR_TRACEBACK_CHARS = 4000


def _issue_codes(result: ReportPostProcessorResult) -> tuple[str, ...]:
    """Returns the legacy issue codes represented by a processor result."""
    issues = []
    if result.status.status_code == ReportPostProcessorStatus.SOLUTION_NOT_FOUND:
        issues.append("QP_SOLUTION_NOT_FOUND")
    if result.status.status_code == ReportPostProcessorStatus.INTERNAL_ERROR:
        issues.append("INTERNAL_ERROR")
    if (
        result.pre_correction_quality.zero_variance_measurements_status
        == ReportQuality.ZeroVarianceMeasurementsStatus.INCONSISTENT
    ):
        issues.append(
            "ZERO_VARIANCE_MEASUREMENTS_INCONSISTENT_PRE_CORRECTION"
        )
    if (
        result.post_correction_quality.zero_variance_measurements_status
        == ReportQuality.ZeroVarianceMeasurementsStatus.INCONSISTENT
    ):
        issues.append(
            "ZERO_VARIANCE_MEASUREMENTS_INCONSISTENT_POST_CORRECTION"
        )
    if (
        result.pre_correction_quality.union_status
        == ReportQuality.IndependenceCheckStatus.OUTSIDE_CONFIDENCE_RANGE
    ):
        issues.append("INDEPENDENCE_CHECK_FAILS_PRE_CORRECTION")
    if (
        result.post_correction_quality.union_status
        == ReportQuality.IndependenceCheckStatus.OUTSIDE_CONFIDENCE_RANGE
    ):
        issues.append("INDEPENDENCE_CHECK_FAILS_POST_CORRECTION")
    if result.large_corrections:
        issues.append("HAS_LARGE_CORRECTIONS")
    return tuple(issues)


def _bounded_traceback(error: BaseException) -> str:
    """Returns a bounded traceback without local variable values."""
    rendered = "".join(
        traceback.TracebackException.from_exception(
            error,
            limit=_MAX_INTERNAL_ERROR_TRACEBACK_FRAMES,
            capture_locals=False,
        ).format()
    )
    return rendered[-_MAX_INTERNAL_ERROR_TRACEBACK_CHARS:]


def _log_diagnostic_record(
    summary_result: ReportSummaryProcessingResult,
    record_type: str,
    record_index: int,
    payload: dict[str, Any],
) -> None:
    """Logs one bounded value-bearing record for a report summary."""
    report_summary = summary_result.result.pre_correction_report_summary_v2
    logging.warning(
        "xmm.lifecycle.stage=noise_correction xmm.outcome=failed "
        "xmm.noise_correction.report_summary_index=%d "
        "xmm.measurement_consumer.id=%s "
        "xmm.report_result.id=%d "
        "xmm.noise_correction.diagnostic_record_type=%s "
        "xmm.noise_correction.diagnostic_record_index=%d "
        "xmm.noise_correction.diagnostic=%s",
        summary_result.report_summary_index,
        report_summary.cmms_measurement_consumer_id,
        report_summary.external_report_result_id,
        record_type,
        record_index,
        json.dumps(payload, separators=(",", ":"), sort_keys=True),
    )


def log_noise_correction_diagnostic(
    summary_result: ReportSummaryProcessingResult,
) -> None:
    """Logs a summary diagnostic and bounded value-bearing detail records."""
    result = summary_result.result
    values_enabled = noise_correction_value_logging.is_enabled()
    status = result.status
    pre_quality = result.pre_correction_quality
    post_quality = result.post_correction_quality
    report_summary = result.pre_correction_report_summary_v2
    issue_codes = _issue_codes(result)
    constraint_codes = tuple(
        sorted({
            violation.constraint_name
            for violation in summary_result.constraint_violations
        })
    )
    logged_violation_count = min(
        len(summary_result.constraint_violations),
        _MAX_LOGGED_CONSTRAINT_VIOLATIONS,
    )
    constraint_attribution = (
        "PRE_CORRECTION_VIOLATIONS_FOUND"
        if summary_result.constraint_violations
        else (
            "SPECIFIC_SOLVER_CONSTRAINT_UNKNOWN"
            if _summary_failed(summary_result)
            else "NOT_APPLICABLE"
        )
    )
    logging.warning(
        "xmm.lifecycle.stage=noise_correction xmm.outcome=failed "
        "xmm.noise_correction.report_failed=true "
        "xmm.noise_correction.summary_failed=%s "
        "xmm.noise_correction.measurement_values_logging_enabled=%s "
        "xmm.noise_correction.report_summary_index=%d "
        "xmm.noise_correction.internal_error_type=%s "
        "xmm.measurement_consumer.id=%s "
        "xmm.report_result.id=%d "
        "xmm.noise_correction.status=%s "
        "xmm.noise_correction.issue_codes=%s "
        "xmm.noise_correction.constraint_codes=%s "
        "xmm.noise_correction.constraint_violation_count=%d "
        "xmm.noise_correction.logged_constraint_violation_count=%d "
        "xmm.noise_correction.constraint_violations_truncated=%s "
        "xmm.noise_correction.constraint_attribution=%s "
        "xmm.noise_correction.pre_zero_variance_quality=%s "
        "xmm.noise_correction.pre_union_quality=%s "
        "xmm.noise_correction.post_zero_variance_quality=%s "
        "xmm.noise_correction.post_union_quality=%s "
        "xmm.noise_correction.uncorrected_measurement_count=%d "
        "xmm.noise_correction.large_correction_count=%d "
        "xmm.noise_correction.measurement_record_count=%d",
        str(_summary_failed(summary_result)).lower(),
        str(values_enabled).lower(),
        summary_result.report_summary_index,
        summary_result.internal_error_type or "none",
        report_summary.cmms_measurement_consumer_id,
        report_summary.external_report_result_id,
        ReportPostProcessorStatus.StatusCode.Name(status.status_code),
        ",".join(issue_codes) or "none",
        ",".join(constraint_codes) or "none",
        len(summary_result.constraint_violations),
        logged_violation_count,
        str(
            len(summary_result.constraint_violations)
            > _MAX_LOGGED_CONSTRAINT_VIOLATIONS
        ).lower(),
        constraint_attribution,
        ReportQuality.ZeroVarianceMeasurementsStatus.Name(
            pre_quality.zero_variance_measurements_status
        ),
        ReportQuality.IndependenceCheckStatus.Name(pre_quality.union_status),
        ReportQuality.ZeroVarianceMeasurementsStatus.Name(
            post_quality.zero_variance_measurements_status
        ),
        ReportQuality.IndependenceCheckStatus.Name(post_quality.union_status),
        len(result.uncorrected_measurements),
        len(result.large_corrections),
        len(summary_result.measurement_contexts),
    )

    if not values_enabled:
        return

    report_context = {
        "population": report_summary.population,
        "groupings": [
            json_format.MessageToDict(
                grouping, preserving_proto_field_name=True
            )
            for grouping in report_summary.groupings
        ],
        "event_filters": [
            json_format.MessageToDict(
                event_filter, preserving_proto_field_name=True
            )
            for event_filter in report_summary.event_filters
        ],
        "error_message": result.error_message[:4000],
        "primal_equality_residual": status.primal_equality_residual,
        "primal_inequality_residual": status.primal_inequality_residual,
    }
    if summary_result.internal_error_traceback is not None:
        report_context["internal_error_traceback"] = (
            summary_result.internal_error_traceback[
                -_MAX_INTERNAL_ERROR_TRACEBACK_CHARS:
            ]
        )
    _log_diagnostic_record(
        summary_result,
        "REPORT_CONTEXT",
        0,
        report_context,
    )
    for index, context in enumerate(summary_result.reporting_set_contexts):
        _log_diagnostic_record(
            summary_result,
            "REPORTING_SET_CONTEXT",
            index,
            asdict(context),
        )
    for index, context in enumerate(summary_result.measurement_contexts):
        _log_diagnostic_record(
            summary_result,
            "MEASUREMENT",
            index,
            asdict(context),
        )
    for index, violation in enumerate(
        summary_result.constraint_violations[
            :_MAX_LOGGED_CONSTRAINT_VIOLATIONS
        ]
    ):
        _log_diagnostic_record(
            summary_result,
            "CONSTRAINT_VIOLATION",
            index,
            asdict(violation),
        )
    for index, (metric_name, corrected_value) in enumerate(
        sorted(result.updated_measurements.items())
    ):
        _log_diagnostic_record(
            summary_result,
            "CORRECTED_MEASUREMENT",
            index,
            {
                "metric_name": metric_name,
                "corrected_value": corrected_value,
            },
        )
    for index, correction in enumerate(result.large_corrections):
        _log_diagnostic_record(
            summary_result,
            "LARGE_CORRECTION",
            index,
            json_format.MessageToDict(
                correction, preserving_proto_field_name=True
            ),
        )


def _date_to_iso_string(date) -> str:
    return f"{date.year:04d}-{date.month:02d}-{date.day:02d}"


def _measurement_type(noisy_metric_set: Any) -> str:
    if (
        noisy_metric_set.HasField("frequency_histogram")
        or noisy_metric_set.HasField("impression_count")
    ):
        return "REACH_AND_FREQUENCY"
    if noisy_metric_set.HasField("reach"):
        return "REACH_ONLY"
    return "MEASUREMENT_TYPE_UNSPECIFIED"


def _to_measurement_set(noisy_metric_set: Any) -> MeasurementSet | None:
    """Converts raw result values for threshold-decision diagnostics."""
    reach = None
    if noisy_metric_set.HasField("reach"):
        reach = Measurement(
            noisy_metric_set.reach.value,
            noisy_metric_set.reach.univariate_statistics.standard_deviation,
            "reach",
        )
    impression = None
    if noisy_metric_set.HasField("impression_count"):
        impression = Measurement(
            noisy_metric_set.impression_count.value,
            noisy_metric_set.impression_count.univariate_statistics.standard_deviation,
            "impression_count",
        )
    k_reach = {}
    if noisy_metric_set.HasField("frequency_histogram"):
        k_reach = {
            frequency: Measurement(
                bin_result.value,
                bin_result.univariate_statistics.standard_deviation,
                f"frequency_bin_{frequency}",
            )
            for frequency, bin_result in (
                noisy_metric_set.frequency_histogram.bin_results.items()
            )
        }
    if reach is None and impression is None and not k_reach:
        return None
    return MeasurementSet(
        reach=reach,
        k_reach=k_reach,
        impression=impression,
    )


class PostProcessReportResult:
    """Correct a report result and write the processed results to the spanner.

    This class is responsible for:
    1. Fetching a report result from the `ReportResults` service.
    2. Converting the `ReportResult` into a list of `ReportSummaryV2` messages.
    3. Processing each `ReportSummaryV2`.
    4. Updating the `ReportSummaryV2` messages with the corrected measurement
       values.
    5. Write the processed results to the spanner.
    """

    def __init__(
        self,
        report_results_stub: report_results_service_pb2_grpc.ReportResultsStub,
        reporting_sets_stub: reporting_sets_service_pb2_grpc.ReportingSetsStub,
        potential_direct_result_minimum_thresholds: (
            PotentialDirectResultMinimumThresholds | None
        ) = None,
        potential_direct_thresholding_edps: Iterable[str] | None = None,
        *,
        enable_validation: bool,
        enable_correction: bool,
        skip_correction_for_noise_mechanisms: Iterable[int],
    ):
        self._report_results_stub = report_results_stub
        self._reporting_sets_stub = reporting_sets_stub
        self._enable_validation = enable_validation
        self._enable_correction = enable_correction
        self._skip_correction_for_noise_mechanisms = frozenset(
            skip_correction_for_noise_mechanisms
        )
        self._potential_direct_result_minimum_thresholds = (
            potential_direct_result_minimum_thresholds
        )
        self._potential_direct_thresholding_edps = set(
            potential_direct_thresholding_edps or []
        )
        if (potential_direct_result_minimum_thresholds is None) != (
            not self._potential_direct_thresholding_edps
        ):
            raise ValueError(
                "Potential Direct result thresholds and EDPs must be "
                "configured together."
            )

    def _threshold_diagnostic(
        self,
        noisy_metric_set: Any,
        data_provider_resource_names: tuple[str, ...],
    ) -> tuple[
        bool, tuple[str, ...], str, int | None, int | None
    ]:
        thresholds = self._potential_direct_result_minimum_thresholds
        if thresholds is None:
            return False, (), "THRESHOLD_MODEL_DISABLED", None, None
        if len(data_provider_resource_names) != 1:
            return False, (), "NOT_SINGLE_DATA_PROVIDER", None, None
        if (
            data_provider_resource_names[0]
            not in self._potential_direct_thresholding_edps
        ):
            return False, (), "DATA_PROVIDER_NOT_ELIGIBLE", None, None

        measurement_set = _to_measurement_set(noisy_metric_set)
        applications = (
            thresholds.get_uncertainty_applications(measurement_set)
            if measurement_set is not None
            else ()
        )
        skip_reason = "" if applications else "NO_ZERO_VALUE_WITH_ZERO_SIGMA"
        return (
            True,
            applications,
            skip_reason,
            thresholds.min_users,
            thresholds.min_impressions,
        )

    def _measurement_diagnostic_context(
        self,
        external_reporting_set_result_id: int,
        impression_qualification_filter_type: str,
        external_impression_qualification_filter_id: str,
        venn_diagram_region_type: str,
        metadata: _ReportingSetMetadata,
        metric_frequency: str,
        window_type: str,
        is_cumulative: bool,
        data_provider_resource_names: tuple[str, ...],
        window_end_date: str,
        noisy_metric_set: Any,
    ) -> MeasurementDiagnosticContext:
        frequency_buckets = ()
        frequency_bucket_count = None
        frequency_bucket_sum = None
        minimum_impressions_from_frequency = None
        if noisy_metric_set.HasField("frequency_histogram"):
            frequency_buckets = tuple(
                FrequencyBucketDiagnostic(
                    frequency=frequency,
                    value=bin_result.value,
                    standard_deviation=(
                        bin_result.univariate_statistics.standard_deviation
                    ),
                )
                for frequency, bin_result in sorted(
                    noisy_metric_set.frequency_histogram.bin_results.items()
                )
            )
            frequency_bucket_count = len(frequency_buckets)
            frequency_bucket_sum = sum(
                bucket.value for bucket in frequency_buckets
            )
            minimum_impressions_from_frequency = sum(
                bucket.frequency * bucket.value
                for bucket in frequency_buckets
            )

        reach_value = None
        reach_standard_deviation = None
        if noisy_metric_set.HasField("reach"):
            reach_value = noisy_metric_set.reach.value
            reach_standard_deviation = (
                noisy_metric_set.reach.univariate_statistics.standard_deviation
            )

        impression_count_value = None
        impression_count_standard_deviation = None
        if noisy_metric_set.HasField("impression_count"):
            impression_count_value = noisy_metric_set.impression_count.value
            impression_count_standard_deviation = (
                noisy_metric_set.impression_count.univariate_statistics
                .standard_deviation
            )

        (
            thresholding_eligible,
            threshold_applied_to,
            threshold_skip_reason,
            threshold_min_users,
            threshold_min_impressions,
        ) = self._threshold_diagnostic(
            noisy_metric_set,
            data_provider_resource_names,
        )

        return MeasurementDiagnosticContext(
            external_reporting_set_result_id=external_reporting_set_result_id,
            impression_qualification_filter_type=(
                impression_qualification_filter_type
            ),
            external_impression_qualification_filter_id=(
                external_impression_qualification_filter_id
            ),
            venn_diagram_region_type=venn_diagram_region_type,
            source_reporting_set_type=metadata.source_type,
            source_reporting_set_root_operation=metadata.source_operation,
            metric_frequency=metric_frequency,
            window_type=window_type,
            is_cumulative=is_cumulative,
            measurement_type=_measurement_type(noisy_metric_set),
            data_provider_count=len(data_provider_resource_names),
            window_end_date=window_end_date,
            reach_value=reach_value,
            reach_standard_deviation=reach_standard_deviation,
            impression_count_value=impression_count_value,
            impression_count_standard_deviation=(
                impression_count_standard_deviation
            ),
            frequency_buckets=frequency_buckets,
            frequency_bucket_count=frequency_bucket_count,
            frequency_bucket_sum=frequency_bucket_sum,
            reach_minus_frequency_bucket_sum=(
                reach_value - frequency_bucket_sum
                if reach_value is not None
                and frequency_bucket_sum is not None
                else None
            ),
            minimum_impressions_from_frequency=(
                minimum_impressions_from_frequency
            ),
            impressions_minus_minimum_from_frequency=(
                impression_count_value - minimum_impressions_from_frequency
                if impression_count_value is not None
                and minimum_impressions_from_frequency is not None
                else None
            ),
            potential_direct_thresholding_eligible=thresholding_eligible,
            threshold_uncertainty_applied_to=threshold_applied_to,
            threshold_uncertainty_skip_reason=threshold_skip_reason,
            threshold_min_users=threshold_min_users,
            threshold_min_impressions=threshold_min_impressions,
        )

    def _correction_enabled(
        self, reporting_set_results: Iterable[ReportingSetResult]
    ) -> bool:
        """Decides whether to correct any measurements in this report."""
        if not self._enable_correction:
            return False
        if not self._skip_correction_for_noise_mechanisms:
            return True

        for result in reporting_set_results:
            for window in result.reporting_window_results:
                values = window.value.unprocessed_report_result_values
                for metric_set in (
                    values.cumulative_results,
                    values.non_cumulative_results,
                ):
                    matches = self._skip_correction_for_noise_mechanisms.intersection(
                        metric_set.thresholded_noise_mechanisms
                    )
                    if matches:
                        logging.info(
                            "xmm.noise_correction.skip_reason=thresholded_noise_mechanism "
                            "xmm.noise_correction.matched_mechanisms=%s",
                            ",".join(
                                noise_mechanism_pb2.NoiseMechanism.Name(mechanism)
                                for mechanism in sorted(matches)
                            ),
                        )
                        return False
        return True

    def process(
        self,
        cmms_measurement_consumer_id: str,
        external_report_result_id: int,
        ami_mrc_exempted_edps: list[str] | None = None,
    ) -> Optional[AddProcessedResultValuesRequest]:
        """Executes the post-processing workflow.

        A list of reporting set results is fetched and groups by their
        dimension. Each group forms a report summary and will be processed. At
        the end, the combined updated measurements will be used to generate an
        AddProcessedResultValuesRequest.

        Args:
            cmms_measurement_consumer_id: The Measurement Consumer ID.
            external_report_result_id: The external ID of the report result.
            ami_mrc_exempted_edps: The list of EDPs for which
                AMI vs MRC consistency check is disabled.

        Returns:
            An AddProcessedResultValuesRequest message or None if there is no
            reporting set results. If any of the report summaries is failed to
            be processed, an exception will be raised.
        """
        # Gets the report result.
        reporting_set_results: list[
            ReportingSetResult] = self._get_report_result(
                cmms_measurement_consumer_id, external_report_result_id)

        enable_correction = self._correction_enabled(reporting_set_results)

        # Gets the set of the external_reporting_set_ids from the reporting sets.
        external_reporting_set_ids: set[str] = {
            result.dimension.external_reporting_set_id
            for result in reporting_set_results
        }
        reporting_set_metadata_by_id = self._get_reporting_set_metadata(
            cmms_measurement_consumer_id, external_reporting_set_ids
        )
        external_reporting_set_id_map = {
            reporting_set_id: set(metadata.primitive_reporting_set_ids)
            for reporting_set_id, metadata in reporting_set_metadata_by_id.items()
        }
        primitive_reporting_set_ids = {
            primitive_reporting_set_id
            for reporting_set_ids in external_reporting_set_id_map.values()
            for primitive_reporting_set_id in reporting_set_ids
        }

        configured_edps = set(ami_mrc_exempted_edps or []) | (
            self._potential_direct_thresholding_edps
        )
        values_enabled = noise_correction_value_logging.is_enabled()
        data_provider_ids_by_reporting_set_id = {}
        if configured_edps or values_enabled:
            data_provider_ids_by_reporting_set_id = (
                self._get_data_provider_ids_by_primitive_reporting_set_id(
                    cmms_measurement_consumer_id,
                    primitive_reporting_set_ids,
                )
            )
        ami_mrc_exempted_data_provider_ids = {
            _get_cmms_data_provider_id(edp)
            for edp in ami_mrc_exempted_edps or []
        }
        ami_mrc_exempted_reporting_set_ids = sorted({
            reporting_set_id
            for reporting_set_id, data_provider_ids in (
                data_provider_ids_by_reporting_set_id.items()
            )
            if data_provider_ids & ami_mrc_exempted_data_provider_ids
        })
        potential_direct_thresholding_data_provider_ids = {
            _get_cmms_data_provider_id(edp)
            for edp in self._potential_direct_thresholding_edps
        }

        # Converts report result to a list of report summary v2.
        report_summaries = report_conversion.report_summaries_from_reporting_set_results(
            reporting_set_results, external_reporting_set_id_map)

        if not report_summaries:
            logging.info("No report summaries were generated.")
            return

        reporting_set_results_by_id = {}
        if values_enabled:
            reporting_set_results_by_id = {
                result.external_reporting_set_result_id: result
                for result in reporting_set_results
            }

        # Runs report post processor on each report summary v2.
        all_updated_measurements: dict[str, float] = {}
        summary_results: list[ReportSummaryProcessingResult] = []
        summaries_to_process = (
            report_summaries
            if self._enable_validation or enable_correction
            else []
        )
        for report_summary_index, report_summary in enumerate(summaries_to_process):
            internal_error_type = None
            internal_error_traceback = None
            constraint_violations = ()
            try:
                summary_processor = ReportSummaryV2Processor(
                    report_summary,
                    ami_mrc_exempted_reporting_set_ids,
                    enable_validation=self._enable_validation,
                    enable_correction=enable_correction,
                    potential_direct_result_minimum_thresholds=(
                        self._potential_direct_result_minimum_thresholds
                    ),
                    potential_direct_thresholding_data_provider_ids=(
                        potential_direct_thresholding_data_provider_ids
                    ),
                    data_provider_ids_by_reporting_set_id=(
                        data_provider_ids_by_reporting_set_id
                    ),
                )
                result = summary_processor.process()
                if self._enable_validation and not enable_correction:
                    issues = _issue_codes(result)
                    if issues:
                        logging.warning(
                            "Report summary %d has validation issues: %s",
                            report_summary_index, ",".join(issues))
                constraint_violations = (
                    summary_processor.pre_correction_constraint_violations
                )
            except Exception as error:
                internal_error_type = type(error).__name__[:200]
                internal_error_traceback = _bounded_traceback(error)
                result = ReportPostProcessorResult(
                    status=ReportPostProcessorStatus(
                        status_code=ReportPostProcessorStatus.INTERNAL_ERROR
                    ),
                    error_message=f"{internal_error_type}: {error}",
                )
                result.pre_correction_report_summary_v2.CopyFrom(report_summary)

            reporting_set_contexts = []
            measurement_contexts = []
            diagnostic_set_results = (
                report_summary.report_summary_set_results
                if values_enabled
                else ()
            )
            for set_result in diagnostic_set_results:
                source_result = reporting_set_results_by_id.get(
                    set_result.external_reporting_set_result_id
                )
                if source_result is None:
                    continue
                external_reporting_set_id = (
                    source_result.dimension.external_reporting_set_id
                )
                metadata = reporting_set_metadata_by_id[external_reporting_set_id]
                primitive_reporting_set_ids = tuple(
                    sorted(
                        external_reporting_set_id_map.get(
                            external_reporting_set_id, set()
                        )
                    )
                )
                data_provider_resource_names = tuple(
                    f"dataProviders/{data_provider_id}"
                    for data_provider_id in sorted({
                        data_provider_id
                        for primitive_reporting_set_id in primitive_reporting_set_ids
                        for data_provider_id in data_provider_ids_by_reporting_set_id.get(
                            primitive_reporting_set_id, set()
                        )
                    })
                )
                window_end_dates = tuple(
                    sorted({
                        _date_to_iso_string(window.key.end)
                        for window in source_result.reporting_window_results
                    })
                )
                reporting_set_contexts.append(
                    ReportingSetDiagnosticContext(
                        external_reporting_set_id,
                        source_result.external_reporting_set_result_id,
                        primitive_reporting_set_ids,
                        data_provider_resource_names,
                        window_end_dates,
                    )
                )

                dimension = source_result.dimension
                iqf_field = dimension.WhichOneof(
                    "impression_qualification_filter"
                )
                if iqf_field == "custom":
                    impression_qualification_filter_type = "CUSTOM"
                    external_impression_qualification_filter_id = ""
                else:
                    impression_qualification_filter_type = "EXTERNAL"
                    external_impression_qualification_filter_id = (
                        dimension.external_impression_qualification_filter_id
                    )
                venn_diagram_region_type = (
                    ReportingSetResult.Dimension.VennDiagramRegionType.Name(
                        dimension.venn_diagram_region_type
                    )
                )
                metric_frequency = (
                    dimension.metric_frequency_spec.WhichOneof("selector")
                    or "METRIC_FREQUENCY_UNSPECIFIED"
                ).upper()
                for window in source_result.reporting_window_results:
                    noisy_values = (
                        window.value.unprocessed_report_result_values
                    )
                    window_end_date = _date_to_iso_string(window.key.end)
                    if noisy_values.HasField("cumulative_results"):
                        window_type = (
                            "WHOLE_CAMPAIGN"
                            if metric_frequency == "TOTAL"
                            else "CUMULATIVE"
                        )
                        measurement_contexts.append(
                            self._measurement_diagnostic_context(
                                source_result.external_reporting_set_result_id,
                                impression_qualification_filter_type,
                                external_impression_qualification_filter_id,
                                venn_diagram_region_type,
                                metadata,
                                metric_frequency,
                                window_type,
                                True,
                                data_provider_resource_names,
                                window_end_date,
                                noisy_values.cumulative_results,
                            )
                        )
                    if noisy_values.HasField("non_cumulative_results"):
                        measurement_contexts.append(
                            self._measurement_diagnostic_context(
                                source_result.external_reporting_set_result_id,
                                impression_qualification_filter_type,
                                external_impression_qualification_filter_id,
                                venn_diagram_region_type,
                                metadata,
                                metric_frequency,
                                "NON_CUMULATIVE",
                                False,
                                data_provider_resource_names,
                                window_end_date,
                                noisy_values.non_cumulative_results,
                            )
                        )


            summary_result = ReportSummaryProcessingResult(
                report_summary_index=report_summary_index,
                result=result,
                constraint_violations=tuple(constraint_violations),
                reporting_set_contexts=tuple(reporting_set_contexts),
                measurement_contexts=tuple(measurement_contexts),
                internal_error_type=internal_error_type,
                internal_error_traceback=internal_error_traceback,
            )
            summary_results.append(summary_result)
            if not _summary_failed(summary_result):
                all_updated_measurements.update(result.updated_measurements)

        if any(_summary_failed(result) for result in summary_results):
            raise NoiseCorrectionFailure(summary_results)

        # Creates AddProcessedResultValuesRequest for each report summary.
        request = self._create_add_processed_result_values_requests(
            report_summaries,
            all_updated_measurements,
            enable_correction=enable_correction,
        )

        # Snaps cross-window equality identities that may have been broken by
        # per-RSR rounding (e.g. whole_campaign.reach vs. last_cumulative_week
        # .reach).
        # TODO(world-federation-of-advertisers/cross-media-measurement#4059):
        # Add a Rule 5 snap pass here (or in a sibling helper) for
        # `ami >= [custom, mrc]` across IQF-varying RSRs that share
        # (reporting_set, venn_region, grouping, event_filters,
        # metric_frequency_spec).
        if request is not None and enable_correction:
            self._reconcile_cross_window_identities(request,
                                                    reporting_set_results)

        logging.info("Successfully added all processed results.")

        return request

    @staticmethod
    def _dimension_key_excluding_metric_frequency_spec(
            rsr: ReportingSetResult) -> tuple:
        """Returns a hashable identity key for an RSR's Dimension, ignoring
        the metric_frequency_spec selector.

        Two RSRs that differ only in metric_frequency_spec describe the same
        underlying slice (one whole-campaign, the other weekly cumulative) and
        must agree on the metric values their solver-declared identities
        require.

        Keys on the server-computed `grouping_dimension_fingerprint` and
        `filter_fingerprint` (populated by SpannerReportResultsService and
        used by the `ReportingSetResultsByDimensions` UNIQUE INDEX as the
        authoritative dim identity). This avoids relying on
        `SerializeToString()` of nested messages, which Python protobuf does
        not guarantee deterministic across map iteration orders.
        """
        iqf_field = rsr.dimension.WhichOneof(
            'impression_qualification_filter')
        if iqf_field == 'external_impression_qualification_filter_id':
            iqf_key = (
                'external',
                rsr.dimension.external_impression_qualification_filter_id)
        elif iqf_field == 'custom':
            iqf_key = ('custom', rsr.dimension.custom)
        else:
            # Unreachable for valid persisted data: SpannerReportResults
            # Service.validate() rejects RSRs whose IQF oneof is unset.
            # Reaching here means either that validator was bypassed or
            # a new IQF variant was added to the proto without updating
            # this dim-key code -- in the latter case a silent fall
            # through to a generic 'none' key would collide a new-variant
            # RSR with an unset-IQF RSR (or each other), causing
            # mis-reconciliation. Fail loud so the proto-evolution
            # contributor is forced to update this function.
            raise ValueError(
                f"Unknown impression_qualification_filter oneof variant "
                f"{iqf_field!r} on ReportingSetResult "
                f"{rsr.external_reporting_set_result_id}; update "
                "_dimension_key_excluding_metric_frequency_spec to "
                "handle the new variant.")

        return (
            rsr.dimension.external_reporting_set_id,
            rsr.dimension.venn_diagram_region_type,
            iqf_key,
            rsr.grouping_dimension_fingerprint,
            rsr.filter_fingerprint,
        )

    def _reconcile_cross_window_identities(
        self,
        request: AddProcessedResultValuesRequest,
        reporting_set_results: list[ReportingSetResult],
    ) -> None:
        """Reconciles cumulative-reach identities across the
        whole-campaign and weekly RSRs of each underlying dimension.

        Runs three passes per dim, each enforcing an Issue #4049
        invariant that independent per-RSR rounding can otherwise
        break:

        1. Cross-window snap. whole_campaign.reach and the last
           weekly cumulative reach are constrained to be equal by
           the QP solver (report.py:_add_cumulative_whole_campaign
           _relations_to_spec) but rounded independently in
           post_process_report_summary_v2.process(); the solver
           TOLERANCE (0.1) can amplify into a 1-unit integer drift.
           Snap both sides to min(whole_campaign.reach,
           last_weekly.reach) so neither is pulled upward, which
           would risk re-breaking sum(k_plus_reach) <= impressions
           (Rule 4). Skipped (as a no-op) when the values already
           agree.

        2. Derived-field recompute. _snap_cumulative_reach routes
           every mutation through _recompute_derived_fields -- the
           same helper compute_basic_metric_set uses -- so
           percent_reach, percent_k_plus_reach, average_frequency,
           and grps stay consistent with the snapped reach. The
           two derivation paths (construction and mutation) never
           drift.

        3. Rule 1 sweep. Walks the weekly series newest-to-oldest
           and clamps any earlier window whose reach exceeds its
           successor's. Runs unconditionally (not just after a
           snap-down) so a pre-existing cumulative non-decreasing
           violation is fixed even when the cross-window snap was
           a no-op. _snap_cumulative_reach only lowers values, so
           Rule 4 stays intact and derived fields stay consistent.

        Skip semantics:
        - Empty total RSR, empty weekly RSR, either side's reach <= 0,
          or missing population_size: this dim has no cross-window
          identity to reconcile; warn (where the cause is data-model
          incomplete) and continue with the next dim.

        Raise semantics (data-model violations that imply upstream
        corruption -- see Issue #4056):
        - Two RSRs share dim key + selector kind: the post-processor
          collapsed two cadences' solver inputs into one and shipped
          values that do not correspond to either RSR's own
          measurements. PR #4057 rejects the input shape that
          produces this; reaching here means the validator was
          bypassed.
        - total RSR has > 1 reporting windows: _group_results_by_
          window misbehaved. A "total" selector covers the full
          reporting interval, so exactly one window is the data-
          model contract.

        TODO(world-federation-of-advertisers/cross-media-measurement
        #4059): Add a Rule 5 snap pass for ami >= [custom, mrc]
        across IQF-varying RSRs sharing (reporting_set, venn_region,
        grouping, event_filters, metric_frequency_spec).
        """
        # Group reporting_set_result IDs by dimension (excluding the
        # weekly/total selector) so we can match a whole_campaign RSR
        # to its corresponding weekly RSR. The dim-key collision case
        # (same dim + same selector kind, distinct full
        # metric_frequency values) raises in the loop body below --
        # see the docstring's "Raise semantics" section.
        dim_to_rsrs: dict[tuple, dict[str, int | None]] = {}
        # Population is needed for the derived-field recompute on each snap.
        population_by_rsr_id: dict[int, int] = {}
        for rsr in reporting_set_results:
            population_by_rsr_id[rsr.external_reporting_set_result_id] = (
                rsr.population_size)
            dim = rsr.dimension
            selector = dim.metric_frequency_spec.WhichOneof('selector')
            if selector not in ('total', 'weekly'):
                continue
            key = self._dimension_key_excluding_metric_frequency_spec(rsr)
            bucket = dim_to_rsrs.setdefault(key, {})
            if selector in bucket:
                # Two RSRs that share both the dim key (excluding
                # metric_frequency_spec) AND the selector kind imply the
                # upstream data was already corrupted: the post-processor
                # groups solver input by (impression_filter,
                # edp_combination) only, so two cadences for the same slice
                # (e.g. weekly=MONDAY and weekly=TUESDAY) silently
                # overwrite each other and both RSRs receive processed
                # values derived from one cadence's solver run -- not just
                # a 1-unit drift but values that do not correspond to that
                # RSR's own measurements (Issue #4056). PR #4057 rejects
                # the only known input shape that produces this at the API
                # layer, so reaching this branch means the validator was
                # bypassed or a new input path was added without going
                # through it. Either way it is a bug and the report should
                # fail rather than ship inconsistent data.
                raise ValueError(
                    "Multiple ReportingSetResults share dimension key "
                    f"with selector={selector} (ids {bucket[selector]} "
                    f"and {rsr.external_reporting_set_result_id}); the "
                    "post-processor cannot disambiguate cadences for the "
                    "same slice. See Issue #4056.")
            bucket[selector] = rsr.external_reporting_set_result_id

        for selectors in dim_to_rsrs.values():
            total_id = selectors.get('total')
            weekly_id = selectors.get('weekly')
            if total_id is None or weekly_id is None:
                continue
            total = request.reporting_set_results.get(total_id)
            weekly = request.reporting_set_results.get(weekly_id)
            if total is None or weekly is None:
                continue
            if not total.reporting_window_results:
                # A 'total' RSR with no reporting windows means the spec
                # was set but the request-builder had nothing to write
                # (e.g. all of cumulative_results / non_cumulative_results
                # / whole_campaign_result were empty for this RSR). There
                # is no cross-window identity to reconcile in that case --
                # same category as the whole_reach <= 0 skip below.
                continue
            if len(total.reporting_window_results) > 1:
                # A 'total' selector reports over the full reporting
                # interval, so _group_results_by_window must produce
                # exactly one window key. More than one means that helper
                # itself misbehaved -- a data-model violation, not a
                # legitimate config. Fail rather than ship un-reconciled
                # data that hides the upstream bug.
                raise ValueError(
                    f"Total-selector ReportingSetResult {total_id} has "
                    f"{len(total.reporting_window_results)} reporting "
                    "windows (expected 1); _group_results_by_window must "
                    "produce one window for a 'total' selector.")
            if not weekly.reporting_window_results:
                logging.warning(
                    "Weekly-selector ReportingSetResult %d has no reporting "
                    "windows; skipping cross-window reconciliation for this "
                    "dimension.", weekly_id)
                continue
            # Sort once and reuse: last_weekly is the highest-end-date
            # entry, and the Rule 1 sweep below walks the same list
            # newest-to-oldest. Duplicate end dates would themselves
            # be a data-model violation; sorted()[-1] resolves ties
            # to the last duplicate, max() would resolve to the first
            # -- academic, since the sweep treats them as equal anyway.
            sorted_weekly = sorted(
                weekly.reporting_window_results,
                key=lambda w: (w.key.end.year, w.key.end.month, w.key.end.day),
            )
            last_weekly = sorted_weekly[-1]
            whole = total.reporting_window_results[0]
            whole_reach = whole.value.cumulative_results.reach
            last_weekly_reach = last_weekly.value.cumulative_results.reach
            # reach is a scalar int64 with proto default 0; we cannot
            # distinguish 'absent' from 'real zero'. If either side has
            # reach <= 0 (e.g. the total-selector spec did not request
            # whole-campaign cumulative reach but did request impressions /
            # GRPs / etc.), snapping to min(...) would zero out the other
            # sides legitimate reach and cascade through k_plus_reach /
            # percent_reach / average_frequency. Skip: there is no
            # cross-window reach identity to reconcile when one side has
            # no cumulative reach measurement.
            if whole_reach <= 0 or last_weekly_reach <= 0:
                if noise_correction_value_logging.is_enabled():
                    logging.info(
                        'Skipping cross-window reach reconciliation for dim '
                        '(total=%d weekly=%d): one side has no positive '
                        'cumulative reach (whole=%d, last_weekly=%d).',
                        total_id, weekly_id, whole_reach, last_weekly_reach)
                else:
                    logging.info(
                        'Skipping cross-window reach reconciliation for dim '
                        '(total=%d weekly=%d): one side has no positive '
                        'cumulative reach.', total_id, weekly_id)
                continue
            # Population gates everything below: both the cross-window
            # snap and the Rule 1 sweep mutate via _snap_cumulative_reach,
            # which needs population to recompute derived fields.
            total_population = population_by_rsr_id.get(total_id, 0)
            weekly_population = population_by_rsr_id.get(weekly_id, 0)
            if total_population <= 0 or weekly_population <= 0:
                logging.warning(
                    "Missing population_size for RSR (total=%d weekly=%d); "
                    "skipping cross-window reconciliation for this dimension.",
                    total_id, weekly_id)
                continue
            # Cross-window snap. Skipping when the values already agree
            # avoids spurious mutation traffic; the Rule 1 sweep below
            # runs either way so pre-existing weekly monotonicity
            # violations (not introduced by the snap) are still caught.
            if whole_reach != last_weekly_reach:
                snapped_reach = min(whole_reach, last_weekly_reach)
                self._snap_cumulative_reach(
                    whole.value.cumulative_results, snapped_reach,
                    total_population)
                self._snap_cumulative_reach(
                    last_weekly.value.cumulative_results, snapped_reach,
                    weekly_population)
            # Rule 1 sweep: walk weekly windows newest-to-oldest and
            # clamp any earlier window whose reach exceeds its
            # successor's. Runs unconditionally (not just after a
            # snap-down) so a pre-existing cumulative non-decreasing
            # violation in the weekly series is fixed even when the
            # cross-window reaches happened to agree.
            # _snap_cumulative_reach only lowers values, so Rule 4
            # (sum(k_plus_reach) <= impressions) stays intact and
            # derived fields stay consistent.
            for i in range(len(sorted_weekly) - 2, -1, -1):
                later = sorted_weekly[i + 1].value.cumulative_results
                earlier = sorted_weekly[i].value.cumulative_results
                if earlier.reach > later.reach:
                    self._snap_cumulative_reach(earlier, later.reach,
                                                weekly_population)

    @staticmethod
    def _snap_cumulative_reach(
            cumulative_results: BasicMetricSet, snapped_reach: int,
            population: int) -> None:
        """Snaps reach (and k_plus_reach[0]) to snapped_reach on one side of a
        cross-window pair. Re-clamps the rest of k_plus_reach forward so that
        lowering k_plus_reach[0] does not break the non-increasing invariant
        established by compute_basic_metric_set (Issue #4049 Rule 3 +
        k_plus_reach monotonicity). The clamp only lowers buckets, so it
        cannot re-break sum(k_plus_reach) <= impressions (Rule 4) either.

        After mutating the raw values, derived fields (percent_reach,
        percent_k_plus_reach, average_frequency, grps) are recomputed from
        the same helper compute_basic_metric_set uses, so the two derivation
        paths stay in lock-step (Issue #4049).
        """
        cumulative_results.reach = snapped_reach
        k_plus_reach = cumulative_results.k_plus_reach
        if k_plus_reach:
            k_plus_reach[0] = snapped_reach
            # Unconditional forward-clamp: take min() at every position
            # rather than breaking when the local pair is already
            # non-increasing. The early-break form is only safe when the
            # input is itself non-increasing -- a precondition the helper
            # currently has (every BasicMetricSet here was built by
            # compute_basic_metric_set, which enforces it) but the
            # docstring promises general-purpose forward-clamping. A
            # future caller passing an unprocessed BasicMetricSet would
            # silently leak a Rule 3 / monotonicity violation past the
            # break. Unconditional min() removes the precondition for
            # the same O(n) cost.
            for i in range(1, len(k_plus_reach)):
                k_plus_reach[i] = min(k_plus_reach[i], k_plus_reach[i - 1])
        _recompute_derived_fields(cumulative_results, population)

    def _get_report_result(
            self, cmms_measurement_consumer_id: str,
            external_report_result_id: int) -> list[ReportingSetResult]:
        """Fetches all reporting set results for a given report result.

        Args:
            cmms_measurement_consumer_id: The Measurement Consumer ID.
            external_report_result_id: The external ID of the report result.

        Returns:
            A list of ReportingSetResult messages.
        """
        logging.info(f"Fetching report result {external_report_result_id}...")
        request = ListReportingSetResultsRequest(
            cmms_measurement_consumer_id=cmms_measurement_consumer_id,
            external_report_result_id=external_report_result_id,
            view=report_result_pb2.ReportingSetResultView.
            REPORTING_SET_RESULT_VIEW_UNPROCESSED,
        )
        results: list[ReportingSetResult] = []
        response = self._report_results_stub.ListReportingSetResults(request)
        results.extend(response.reporting_set_results)

        # TODO(@ple13): Support pagination when the internal API supports it.

        return results

    def _get_reporting_set_metadata(
        self,
        cmms_measurement_consumer_id: str,
        external_reporting_set_ids: Iterable[str],
    ) -> dict[str, _ReportingSetMetadata]:
        """Fetches source ReportingSet metadata used by the processor.

        Args:
            cmms_measurement_consumer_id: The MC's ID.
            external_reporting_set_ids: A list of external reporting set IDs.

        Returns:
            Metadata keyed by external ReportingSet ID.
        """
        if not external_reporting_set_ids:
            return {}
        request = BatchGetReportingSetsRequest(
            cmms_measurement_consumer_id=cmms_measurement_consumer_id,
            external_reporting_set_ids=external_reporting_set_ids,
        )
        response = self._reporting_sets_stub.BatchGetReportingSets(request)

        reporting_set_map: dict[str, ReportingSet] = {
            reporting_set.external_reporting_set_id: reporting_set
            for reporting_set in response.reporting_sets
        }

        def _get_primitive_ids(reporting_set: ReportingSet) -> set[str]:
            """Recursively finds all primitive reporting set IDs."""
            if reporting_set.WhichOneof("value") == "primitive":
                return {reporting_set.external_reporting_set_id}
            else:
                primitive_ids: set[str] = set()
                for weighted_subset_union in reporting_set.weighted_subset_unions:
                    for primitive_reporting_set_base in weighted_subset_union.primitive_reporting_set_bases:
                        primitive_ids.add(primitive_reporting_set_base.
                                          external_reporting_set_id)
                return primitive_ids

        metadata_by_id = {}
        for reporting_set_id in external_reporting_set_ids:
            if reporting_set_id not in reporting_set_map:
                continue
            reporting_set = reporting_set_map[reporting_set_id]
            source_type = reporting_set.WhichOneof("value")
            if source_type == "composite":
                source_operation = ReportingSet.SetExpression.Operation.Name(
                    reporting_set.composite.operation
                )
            else:
                source_operation = ""
            metadata_by_id[reporting_set_id] = _ReportingSetMetadata(
                primitive_reporting_set_ids=frozenset(
                    _get_primitive_ids(reporting_set)
                ),
                source_type=(
                    source_type.upper()
                    if source_type is not None
                    else "REPORTING_SET_TYPE_UNSPECIFIED"
                ),
                source_operation=source_operation,
            )

        return metadata_by_id

    def _get_data_provider_ids_by_primitive_reporting_set_id(
        self,
        cmms_measurement_consumer_id: str,
        primitive_reporting_set_ids: Iterable[str],
    ) -> dict[str, set[str]]:
        """Gets CMMS DataProvider IDs keyed by primitive reporting set ID.

        Args:
            cmms_measurement_consumer_id: The MC's ID.
            primitive_reporting_set_ids: External primitive reporting set IDs.

        Returns:
            CMMS DataProvider IDs keyed by external primitive reporting set ID.
        """
        requested_reporting_set_ids = sorted(set(primitive_reporting_set_ids))
        if not requested_reporting_set_ids:
            return {}
        data_provider_ids_by_reporting_set_id: dict[str, set[str]] = {}

        for offset in range(
            0,
            len(requested_reporting_set_ids),
            _BATCH_GET_REPORTING_SETS_LIMIT,
        ):
            batch = requested_reporting_set_ids[
                offset : offset + _BATCH_GET_REPORTING_SETS_LIMIT
            ]
            request = BatchGetReportingSetsRequest(
                cmms_measurement_consumer_id=cmms_measurement_consumer_id,
                external_reporting_set_ids=batch,
            )
            response = self._reporting_sets_stub.BatchGetReportingSets(request)
            requested_batch_ids = set(batch)

            for reporting_set in response.reporting_sets:
                if (
                    reporting_set.external_reporting_set_id
                    not in requested_batch_ids
                    or reporting_set.WhichOneof("value") != "primitive"
                ):
                    continue
                data_provider_ids_by_reporting_set_id[
                    reporting_set.external_reporting_set_id
                ] = {
                    key.cmms_data_provider_id
                    for key in reporting_set.primitive.event_group_keys
                }

        return data_provider_ids_by_reporting_set_id

    def _process_window_results(
        self,
        window_results: list[ReportSummaryWindowResult],
        prefix: str,
        updated_measurements: dict[str, int],
        results_by_window: dict[str, dict[str, Any]],
        *,
        enable_correction: bool,
    ):
        """Processes a list of window results and groups them by window key.

        This helper function iterates through a list of
        `ReportSummaryWindowResult`, extracts the corrected measurements, and
        organizes them into the `results_by_window` dictionary.

        Args:
            window_results: A list of `ReportSummaryWindowResult` to process.
            prefix: The prefix to use for keys (e.g., 'cumulative').
            updated_measurements: A map of corrected measurement names to values.
            results_by_window: The dictionary to populate with grouped results.
        """
        for result in window_results:
            window_key_str = result.key.SerializeToString()
            if window_key_str not in results_by_window:
                results_by_window[window_key_str] = {'key': result.key}

            if result.HasField('reach'):
                results_by_window[window_key_str][f'{prefix}_reach'] = (
                    updated_measurements[result.reach.metric]
                    if enable_correction else result.reach.value)
            if result.HasField('impression_count'):
                results_by_window[window_key_str][f'{prefix}_impressions'] = (
                    updated_measurements[result.impression_count.metric]
                    if enable_correction else result.impression_count.value)
            if result.HasField('frequency'):
                frequency_key = f'{prefix}_frequency'
                if frequency_key not in results_by_window[window_key_str]:
                    results_by_window[window_key_str][frequency_key] = {}
                for bin_label, bin_result in result.frequency.bins.items():
                    name = f'{result.frequency.metric}-bin-{bin_label}'
                    results_by_window[window_key_str][frequency_key][
                        bin_label] = updated_measurements.get(
                            name, bin_result.value
                        ) if enable_correction else bin_result.value

    def _group_results_by_window(
        self,
        reporting_summary_set_result: ReportSummarySetResult,
        updated_measurements: dict[str, int],
        *,
        enable_correction: bool,
    ) -> dict[str, dict[str, Any]]:
        """Groups corrected results by their reporting window.

        Args:
            reporting_summary_set_result: The `ReportSummarySetResult` to
              process.
            updated_measurements: A map of corrected measurement names to values.

        Returns:
            A dictionary with results grouped by serialized window key.
        """
        results_by_window: dict[str, dict[str, Any]] = {}

        self._process_window_results(
            reporting_summary_set_result.cumulative_results,
            'cumulative',
            updated_measurements,
            results_by_window,
            enable_correction=enable_correction,
        )

        self._process_window_results(
            reporting_summary_set_result.non_cumulative_results,
            'non_cumulative',
            updated_measurements,
            results_by_window,
            enable_correction=enable_correction,
        )

        if reporting_summary_set_result.HasField('whole_campaign_result'):
            self._process_window_results(
                [reporting_summary_set_result.whole_campaign_result],
                'cumulative',
                updated_measurements,
                results_by_window,
                enable_correction=enable_correction,
            )

        return results_by_window

    def _create_add_processed_result_values_requests(
        self,
        report_summaries: list[ReportSummaryV2],
        updated_measurements: dict[str, int],
        *,
        enable_correction: bool,
    ) -> Optional[AddProcessedResultValuesRequest]:
        """Creates AddProcessedResultValuesRequest messages from corrected measurements.

        Args:
            report_summaries: The list of report summaries that were processed.
            updated_measurements: A dictionary of corrected measurement values.

        Returns:
            An AddProcessedResultValuesRequest message.
        """
        # TODO(@ple13): When no report summary exists, write the error message to the
        # output log.
        if not report_summaries:
            logging.warning(
                "No report summaries were provided; skipping update.")
            return None

        if enable_correction and not updated_measurements:
            logging.warning(
                "No updated measurements were provided; skipping update.")
            return None

        # Gets the cmms_measurement_consumer_id and external_report_result_id
        # from the first report summary.
        report_summary = report_summaries[0]
        request = AddProcessedResultValuesRequest(
            cmms_measurement_consumer_id=report_summary.
            cmms_measurement_consumer_id,
            external_report_result_id=report_summary.external_report_result_id,
        )

        # Generates the AddProcessedResultValuesRequest from all the report
        # summaries.
        for report_summary in report_summaries:
            # Each ReportSummarySetResult corresponds to a ReportingSetResult.
            for reporting_summary_set_result in report_summary.report_summary_set_results:
                processed_set_result = request.reporting_set_results[
                    reporting_summary_set_result.
                    external_reporting_set_result_id]

                # Groups results by their reporting window.
                results_by_window = self._group_results_by_window(
                    reporting_summary_set_result,
                    updated_measurements,
                    enable_correction=enable_correction,
                )

                # Generates the corresponding processed window entries.
                for window_data in results_by_window.values():
                    processed_window_entry = processed_set_result.reporting_window_results.add(
                    )
                    self._populate_processed_window_results(
                        window_data,
                        report_summary.population,
                        processed_window_entry,
                        enable_correction=enable_correction,
                    )

        return request

    def _populate_processed_window_results(
        self,
        window_data: dict,
        population: int,
        processed_window_entry: ReportingWindowEntry,
        *,
        enable_correction: bool,
    ) -> None:
        """Populates a single processed window entry with updated metrics.

        Args:
            window_data: A dictionary containing the data for a single window.
            population: The total population for the demographic group.
            processed_window_entry: The `ReportingWindowEntry` to populate with
              updated metrics.
        """
        processed_window_entry.key.CopyFrom(window_data['key'])

        if population == 0:
            raise ValueError('Population must be a positive number.')

        self._populate_basic_metric_set(
            window_data,
            'cumulative',
            population,
            processed_window_entry.value.cumulative_results,
            enable_correction=enable_correction,
        )

        no_non_cumulative_values = True
        for key, val in window_data.items():
            if key.startswith('non_cumulative'):
                no_non_cumulative_values = False

        if not no_non_cumulative_values:
            self._populate_basic_metric_set(
                window_data,
                'non_cumulative',
                population,
                processed_window_entry.value.non_cumulative_results,
                enable_correction=enable_correction,
            )

    def _populate_basic_metric_set(
        self,
        window_data: dict[str, Any],
        prefix: str,
        population: int,
        basic_metric_set: BasicMetricSet,
        *,
        enable_correction: bool,
    ) -> None:
        """Populates a BasicMetricSet with calculated and corrected metrics.

        Args:
            window_data: A dictionary containing the data for a single window.
            prefix: The prefix to use for keys (e.g., 'cumulative').
            population: The total population for the demographic group.
            basic_metric_set: The `BasicMetricSet` to populate.
        """
        reach_key = f'{prefix}_reach'
        impressions_key = f'{prefix}_impressions'
        frequency_key = f'{prefix}_frequency'

        reach = round(
            window_data[reach_key]) if reach_key in window_data else None

        impressions = round(window_data[impressions_key]
                            ) if impressions_key in window_data else None

        frequency_values = None

        if frequency_key in window_data:
            sorted_freqs = sorted(window_data[frequency_key].items())
            frequency_values = [val for _, val in sorted_freqs]

        computed_metrics = compute_basic_metric_set(
            reach, frequency_values, impressions, population,
            enable_correction=enable_correction,
        )

        basic_metric_set.CopyFrom(computed_metrics)


def compute_basic_metric_set(
    reach: int | None,
    frequency_values: list[int] | None,
    impressions: int | None,
    population: int,
    enable_correction: bool,
) -> BasicMetricSet:
    """Computes a BasicMetricSet from reach, frequencies, and impressions.
 
    Args:
        reach: The reach value.
        frequency_values: The frequency histogram.
        impressions: The impressions.
        population: The total population for the demographic group.
        enable_correction: Whether to reconcile frequency and impression identities.

    Returns:
        A populated BasicMetricSet message. If population is not provided, an
        exception will be raised.
    """
    if population <= 0:
        raise ValueError("Population must be a positive number.")

    basic_metric_set = BasicMetricSet()

    if reach is not None:
        basic_metric_set.reach = reach

    if impressions is not None:
        basic_metric_set.impressions = impressions

    if frequency_values is not None:
        k_plus_reach_values = [
            round(sum(frequency_values[i:]))
            for i in range(len(frequency_values))
        ]
        # The post-processor solver returns reach and the frequency
        # histogram as independent floats; rounding each separately can
        # break three algebraic identities consumers rely on:
        #
        # 1. k_plus_reach[0] (the "1+ reach") must equal reach.
        # 2. The weighted sum of frequency buckets must not exceed
        #    impressions (it is conceptually equal, but rounding can push
        #    it slightly above).
        # 3. k_plus_reach is non-increasing: k_plus_reach[i] >=
        #    k_plus_reach[i+1] ("N+ reach" cannot exceed "(N-1)+ reach").
        #
        # Snap to enforce all three. The reach value is the canonical 1+
        # reach, so overwrite k_plus_reach[0]; that overwrite plus
        # independent rounding can leave k_plus_reach[1] > k_plus_reach[0],
        # so forward-clamp each bucket to its predecessor. Then, for the
        # impression identity, absorb any positive residue starting at the
        # highest-frequency bucket (which has the loosest physical
        # interpretation: "saw it at least N times for large N"). If a
        # single bucket can't absorb the full residue (e.g. it would go
        # below zero), cascade into the next-highest bucket. Stop before
        # index 0 so the reach == k_plus_reach[0] identity is preserved
        # even in the (unrealistic) case where the residue exceeds the
        # total capacity of all higher-frequency buckets. The forward-
        # clamp must run before the cascade because clamping reduces
        # sum(k_plus_reach) and thus changes the excess. See Issue #4049.
        if enable_correction and k_plus_reach_values:
            if reach is not None:
                k_plus_reach_values[0] = reach
                for i in range(1, len(k_plus_reach_values)):
                    k_plus_reach_values[i] = min(k_plus_reach_values[i],
                                                 k_plus_reach_values[i - 1])
            if impressions is not None:
                excess = sum(k_plus_reach_values) - impressions
                # Walk high index -> low. This direction is load-bearing:
                # only lowering k[i] for i descending keeps the non-
                # increasing invariant (k[i-1] >= k[i]) intact, because
                # k[i-1] is either untouched or about to be lowered next.
                # A low->high or proportional rewrite would silently
                # break Rule 3 / monotonicity.
                i = len(k_plus_reach_values) - 1
                while excess > 0 and i >= 1:
                    absorbed = min(excess, k_plus_reach_values[i])
                    k_plus_reach_values[i] -= absorbed
                    excess -= absorbed
                    i -= 1
                if excess > 0:
                    # The histogram's weighted sum exceeds impressions and
                    # the cascade ran out of buckets to absorb the residue
                    # (cascade stops before index 0 to preserve rule 1 when
                    # reach is set). Upstream data is inconsistent; surface
                    # it as a warning rather than silently producing a
                    # BasicMetricSet that violates rule 2. Use %s for reach
                    # because reach may be None when only the histogram and
                    # impressions were supplied.
                    if noise_correction_value_logging.is_enabled():
                        logging.warning(
                            "Could not fully reconcile sum(k_plus_reach) <= "
                            "impressions: leftover residue %d (reach=%s, "
                            "impressions=%d). Preserving reach == "
                            "k_plus_reach[0]; sum(k_plus_reach) will exceed "
                            "impressions by this residue.",
                            excess, reach, impressions)
                    else:
                        logging.warning(
                            "Could not fully reconcile sum(k_plus_reach) <= "
                            "impressions. Preserving reach == "
                            "k_plus_reach[0]; sum(k_plus_reach) will exceed "
                            "impressions."
                        )
        basic_metric_set.k_plus_reach.extend(k_plus_reach_values)

    _recompute_derived_fields(basic_metric_set, population)
    return basic_metric_set


def _recompute_derived_fields(bms: BasicMetricSet, population: int) -> None:
    """Single source of truth for BasicMetricSet derived fields.

    percent_X = X / population * 100; average_frequency = impressions / reach;
    percent_k_plus_reach is rebuilt from k_plus_reach. Call after any
    mutation of reach, impressions, or k_plus_reach so the two derivation
    paths (construction in compute_basic_metric_set and post-construction
    mutation in _snap_cumulative_reach) stay in lock-step (Issue #4049).

    Always assigns (rather than only-on-truthy), so a drop of reach or
    impressions to zero clears the now-stale percent / average_frequency
    rather than leaving the old value behind.
    """
    if population <= 0:
        raise ValueError("Population must be a positive number.")
    bms.percent_reach = bms.reach / population * 100 if bms.reach else 0
    bms.grps = (bms.impressions / population * 100) if bms.impressions else 0
    if bms.reach and bms.impressions:
        bms.average_frequency = bms.impressions / bms.reach
    else:
        bms.average_frequency = 0
    del bms.percent_k_plus_reach[:]
    bms.percent_k_plus_reach.extend(
        v / population * 100 for v in bms.k_plus_reach)
