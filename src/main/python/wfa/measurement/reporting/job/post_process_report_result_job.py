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
"""A job for fetching, correcting, and updating a report."""

from absl import logging
from contextlib import contextmanager
from contextvars import ContextVar
import logging as stdlib_logging
from typing import Iterable, Optional
import grpc
from grpc_status import rpc_status

from google.rpc import error_details_pb2
from noiseninja import noise_correction_value_logging
from noiseninja.solver import SolverTimeLimitError
from wfa.measurement.internal.reporting.v2 import basic_report_pb2
from wfa.measurement.internal.reporting.v2 import basic_reports_service_pb2
from wfa.measurement.internal.reporting.v2 import basic_reports_service_pb2_grpc
from wfa.measurement.internal.reporting.v2 import report_results_service_pb2_grpc
from wfa.measurement.internal.reporting.v2 import reporting_sets_service_pb2_grpc
from tools import post_process_report_result
from tools.potential_direct_result_minimum_thresholds import (
    PotentialDirectResultMinimumThresholds,
)

_MAX_PAGE_SIZE = 50

_REPORT_TRACE_CONTEXT: ContextVar[str] = ContextVar(
    "xmm_report_trace_context", default=""
)


class _ReportTraceFilter(stdlib_logging.Filter):
    """Prefixes every nested noise-correction log with report identifiers."""

    def filter(self, record: stdlib_logging.LogRecord) -> bool:
        trace_context = _REPORT_TRACE_CONTEXT.get()
        if trace_context and not getattr(record, "_xmm_report_trace_added", False):
            record.msg = f"{trace_context} {record.msg}"
            record._xmm_report_trace_added = True
        return True


logging.get_absl_logger().addFilter(_ReportTraceFilter())


@contextmanager
def _report_trace_logging_context(
    basic_report: basic_report_pb2.BasicReport,
):
    measurement_consumer = basic_report.cmms_measurement_consumer_id
    identifiers = [
        "xmm.basic_report.name="
        f"measurementConsumers/{measurement_consumer}/basicReports/"
        f"{basic_report.external_basic_report_id}"
    ]
    if basic_report.external_report_id:
        identifiers.append(
            "xmm.report.name="
            f"measurementConsumers/{measurement_consumer}/reports/"
            f"{basic_report.external_report_id}"
        )
    token = _REPORT_TRACE_CONTEXT.set(" ".join(identifiers))
    try:
        yield
    finally:
        _REPORT_TRACE_CONTEXT.reset(token)

# Domain, reason, and metadata key emitted by the internal reporting server
# when the operation's precondition on BasicReport state fails. See
# org.wfanet.measurement.reporting.service.internal.Errors in the Kotlin
# source.
_INTERNAL_REPORTING_ERROR_DOMAIN = "internal.reporting.halo-cmm.org"
_BASIC_REPORT_STATE_INVALID_REASON = "BASIC_REPORT_STATE_INVALID"
_BASIC_REPORT_STATE_METADATA_KEY = "basicReportState"
_STATES_PAST_UNPROCESSED = frozenset({
    basic_report_pb2.BasicReport.State.Name(
        basic_report_pb2.BasicReport.State.SUCCEEDED
    ),
    basic_report_pb2.BasicReport.State.Name(
        basic_report_pb2.BasicReport.State.FAILED
    ),
})

_RETRYABLE_GRPC_STATUS_CODES = frozenset({
    grpc.StatusCode.ABORTED,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.INTERNAL,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
    grpc.StatusCode.UNAVAILABLE,
})


def _extract_error_info(
    rpc_error: grpc.RpcError,
) -> Optional[error_details_pb2.ErrorInfo]:
    """Returns the first ErrorInfo attached to [rpc_error]'s status details,
    or None if the call did not carry a google.rpc.Status with an ErrorInfo.

    Uses grpcio-status' rpc_status.from_call to parse the
    grpc-status-details-bin trailer; see google.rpc.status.proto and
    google.rpc.error_details.proto for the wire format.
    """
    try:
        status = rpc_status.from_call(rpc_error)
    except (ValueError, TypeError):
        # rpc_status.from_call raises ValueError if the trailer is present but
        # the gRPC status code does not match what's encoded inside, and may
        # raise TypeError for malformed inputs. Either way the trailer is not
        # usable; surface as "no ErrorInfo available" rather than letting the
        # caller treat the error as a non-state-precondition one (which would
        # FAIL the BasicReport).
        logging.warning(
            "Failed to parse google.rpc.Status from grpc-status-details-bin"
            " trailer",
            exc_info=noise_correction_value_logging.is_enabled(),
        )
        return None
    if status is None:
        return None
    for detail in status.details:
        if not detail.Is(error_details_pb2.ErrorInfo.DESCRIPTOR):
            continue
        error_info = error_details_pb2.ErrorInfo()
        detail.Unpack(error_info)
        return error_info
    return None


def _basic_report_state_past_unprocessed(
    rpc_error: grpc.RpcError,
) -> Optional[str]:
    """If [rpc_error] carries a BASIC_REPORT_STATE_INVALID ErrorInfo whose
    basicReportState metadata indicates a state past
    UNPROCESSED_RESULTS_READY (SUCCEEDED or FAILED), returns that state name.
    Otherwise returns None.
    """
    error_info = _extract_error_info(rpc_error)
    if error_info is None:
        return None
    if error_info.domain != _INTERNAL_REPORTING_ERROR_DOMAIN:
        return None
    if error_info.reason != _BASIC_REPORT_STATE_INVALID_REASON:
        return None
    state = error_info.metadata.get(_BASIC_REPORT_STATE_METADATA_KEY)
    if state in _STATES_PAST_UNPROCESSED:
        return state
    return None


def _error_type(error: BaseException) -> str:
    """Returns a bounded error type suitable for structured trace output."""
    return type(error).__name__[:200]


def _error_code(error: BaseException) -> Optional[str]:
    """Returns the gRPC status from an error or its cause chain, if any."""
    current: Optional[BaseException] = error
    visited: set[int] = set()
    while current is not None and len(visited) < 20:
        identity = id(current)
        if identity in visited:
            break
        visited.add(identity)
        if isinstance(current, grpc.RpcError):
            status_code = current.code()
            return f"grpc.{status_code.name if status_code is not None else 'UNKNOWN'}"
        current = current.__cause__ or current.__context__
    return None


def _error_fields(error: BaseException) -> str:
    """Returns structured error fields for report-trace log parsing."""
    fields = f"xmm.error.type={_error_type(error)}"
    error_code = _error_code(error)
    if error_code is not None:
        fields += f" xmm.error.code={error_code}"
    return fields


class PostProcessReportResultJob:
    """A job for fetching, correcting, and updating a report."""

    def __init__(
        self,
        internal_reporting_channel: grpc.Channel,
        log_noise_correction_values: bool,
        ami_mrc_exempted_edps: Iterable[str] | None = None,
        potential_direct_result_minimum_thresholds: (
            PotentialDirectResultMinimumThresholds | None
        ) = None,
        potential_direct_thresholding_edps: Iterable[str] | None = None,
        *,
        enable_validation: bool,
        enable_correction: bool,
    ):
        """Initializes the job with the necessary gRPC stubs.

        Args:
            internal_reporting_channel: A gRPC channel to the internal reporting
                server.
            log_noise_correction_values: Whether to log post-noise,
                pre-correction report-result values and corrected values.
            enable_validation: Whether to run report quality and large-correction checks.
            enable_correction: Whether to correct measurements before assembling results.
            ami_mrc_exempted_edps: The list of EDPs resource name for which the
                AMI >= MRC consistency checks are disabled.
            potential_direct_result_minimum_thresholds: Conservative upper
                bounds on the minimum thresholds that may have suppressed any
                pending single-EDP Direct result.
            potential_direct_thresholding_edps: EDP resource names whose Direct
                results may have been thresholded.
        """
        self._report_results_stub = (
            report_results_service_pb2_grpc.ReportResultsStub(
                internal_reporting_channel
            )
        )
        self._reporting_sets_stub = (
            reporting_sets_service_pb2_grpc.ReportingSetsStub(
                internal_reporting_channel
            )
        )
        self._basic_reports_stub = (
            basic_reports_service_pb2_grpc.BasicReportsStub(
                internal_reporting_channel
            )
        )
        self._post_processor = self._build_post_processor(
            enable_validation=enable_validation,
            enable_correction=enable_correction,
            potential_direct_result_minimum_thresholds=(
                potential_direct_result_minimum_thresholds
            ),
            potential_direct_thresholding_edps=(
                potential_direct_thresholding_edps
            ),
        )
        # Multimeasurement BasicReports are released by TrusTEE v2 without
        # noise correction, so their results are never corrected. Validation
        # follows the job's setting and only logs the issues it finds. Their
        # 1+ reach is the released reach.
        self._multimeasurement_post_processor = self._build_post_processor(
            enable_validation=enable_validation,
            enable_correction=False,
            one_plus_reach_from_reach=True,
            potential_direct_result_minimum_thresholds=(
                potential_direct_result_minimum_thresholds
            ),
            potential_direct_thresholding_edps=(
                potential_direct_thresholding_edps
            ),
        )
        self._log_noise_correction_values = log_noise_correction_values
        self._processing_flags = self._format_processing_flags(
            enable_validation=enable_validation,
            enable_correction=enable_correction,
        )
        self._multimeasurement_processing_flags = (
            self._format_processing_flags(
                enable_validation=enable_validation, enable_correction=False
            )
        )
        self._ami_mrc_exempted_edps = ami_mrc_exempted_edps or []

    def _build_post_processor(
        self,
        *,
        enable_validation: bool,
        enable_correction: bool,
        potential_direct_result_minimum_thresholds: (
            PotentialDirectResultMinimumThresholds | None
        ),
        potential_direct_thresholding_edps: Iterable[str] | None,
        one_plus_reach_from_reach: bool = False,
    ) -> post_process_report_result.PostProcessReportResult:
        return post_process_report_result.PostProcessReportResult(
            self._report_results_stub,
            self._reporting_sets_stub,
            enable_validation=enable_validation,
            enable_correction=enable_correction,
            potential_direct_result_minimum_thresholds=(
                potential_direct_result_minimum_thresholds
            ),
            potential_direct_thresholding_edps=(
                potential_direct_thresholding_edps
            ),
            one_plus_reach_from_reach=one_plus_reach_from_reach,
        )

    @staticmethod
    def _format_processing_flags(
        *, enable_validation: bool, enable_correction: bool
    ) -> str:
        return (
            "xmm.noise_correction.validation_enabled="
            f"{str(enable_validation).lower()} "
            "xmm.noise_correction.correction_enabled="
            f"{str(enable_correction).lower()}"
        )

    @staticmethod
    def _is_multimeasurement(
        basic_report: basic_report_pb2.BasicReport,
    ) -> bool:
        """Returns whether `basic_report` took the multimeasurement path.

        Only the `Report` path associates a `Report` with a `BasicReport`.
        """
        return not basic_report.external_report_id

    def _process_basic_report(
        self, basic_report: basic_report_pb2.BasicReport
    ) -> bool:
        with _report_trace_logging_context(
            basic_report
        ), noise_correction_value_logging.measurement_value_logging(
            self._log_noise_correction_values
        ):
            return self._process_basic_report_with_trace(basic_report)

    def _process_basic_report_with_trace(
        self, basic_report: basic_report_pb2.BasicReport
    ) -> bool:
        """Processes a single basic report.

        This method calls the post-processor to correct the report results. If
        successful, it updates the report with the processed values. If an
        permanent error occurs, it marks the report as FAILED. Solver timeouts
        preserve UNPROCESSED_RESULTS_READY for the next job invocation.

        Args:
            basic_report: The basic_report_pb2.BasicReport to process.

        Returns:
            True if the report was processed successfully, False otherwise.
        """
        succeeded = True
        if self._is_multimeasurement(basic_report):
            post_processor = self._multimeasurement_post_processor
            processing_flags = self._multimeasurement_processing_flags
        else:
            post_processor = self._post_processor
            processing_flags = self._processing_flags

        try:
            logging.info(
                "xmm.lifecycle.stage=noise_correction xmm.outcome=started "
                "%s Processing ReportResult %s",
                processing_flags,
                basic_report.external_report_result_id,
            )
            add_processed_result_values_request = post_processor.process(
                basic_report.cmms_measurement_consumer_id,
                basic_report.external_report_result_id,
                self._ami_mrc_exempted_edps,
            )
        except SolverTimeLimitError as error:
            # Measurements and unprocessed results are already stored. Leaving
            # the state unchanged lets the next scan retry, including after an
            # operator increases or disables the solver's time allowance.
            logging.warning(
                "xmm.lifecycle.stage=noise_correction xmm.outcome=in_progress "
                "xmm.error.retryable=true %s "
                "Solver time budget exhausted; will retry next tick",
                _error_fields(error),
            )
            return False
        except post_process_report_result.NoiseCorrectionFailure as error:
            for summary_result in error.summary_results:
                post_process_report_result.log_noise_correction_diagnostic(
                    summary_result
                )
            self._fail_basic_report(basic_report)
            return False
        except Exception as error:
            # The post-processor itself (solver, data parsing) failed. This
            # BasicReport cannot be processed; mark it FAILED so downstream
            # consumers don't wait forever.
            logging.warning(
                "xmm.lifecycle.stage=noise_correction xmm.outcome=failed "
                "%s "
                "Failed to process BasicReport %s for MeasurementConsumer %s",
                _error_fields(error),
                basic_report.external_basic_report_id,
                basic_report.cmms_measurement_consumer_id,
                exc_info=self._log_noise_correction_values,
            )
            self._fail_basic_report(basic_report)
            return False

        if not add_processed_result_values_request:
            logging.info(
                "xmm.lifecycle.stage=noise_correction "
                "xmm.outcome=succeeded xmm.operation.result=no_update_required "
                "%s",
                processing_flags,
            )
            return succeeded

        logging.info(
            "xmm.lifecycle.stage=noise_correction xmm.outcome=succeeded %s",
            processing_flags,
        )

        logging.info(
            "xmm.lifecycle.stage=processed_result_writeback "
            "xmm.outcome=started Updating ReportResult %s",
            basic_report.external_report_result_id,
        )
        try:
            self._report_results_stub.AddProcessedResultValues(
                add_processed_result_values_request
            )
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.FAILED_PRECONDITION:
                # FAILED_PRECONDITION can mean (a) the BasicReport state is no
                # longer UNPROCESSED_RESULTS_READY -- typically because another
                # writer already advanced it -- in which case the work is
                # done and we should skip silently, or (b) a real data
                # integrity error such as a missing ReportingSetResult /
                # ReportingWindowResult, which we must not swallow. The server
                # attaches a google.rpc.ErrorInfo with reason and a
                # basicReportState metadata field that disambiguates.
                advanced_state = _basic_report_state_past_unprocessed(e)
                if advanced_state is not None:
                    logging.info(
                        "xmm.lifecycle.stage=processed_result_writeback "
                        "xmm.outcome=succeeded "
                        "xmm.operation.result=already_completed "
                        "Skipping BasicReport %s "
                        "for MeasurementConsumer %s:"
                        " already advanced past UNPROCESSED_RESULTS_READY"
                        " (now %s)",
                        basic_report.external_basic_report_id,
                        basic_report.cmms_measurement_consumer_id,
                        advanced_state,
                    )
                    return True
                # State precondition was NOT the cause -- fall through to
                # treat as a real failure (e.g. missing ReportingSetResult).
                logging.warning(
                    "xmm.lifecycle.stage=processed_result_writeback "
                    "xmm.outcome=failed %s "
                    "AddProcessedResultValues failed for BasicReport %s,"
                    " MeasurementConsumer %s with FAILED_PRECONDITION but"
                    " state has not advanced; marking FAILED",
                    _error_fields(e),
                    basic_report.external_basic_report_id,
                    basic_report.cmms_measurement_consumer_id,
                    exc_info=self._log_noise_correction_values,
                )
                self._fail_basic_report(basic_report)
                return False
            if e.code() not in _RETRYABLE_GRPC_STATUS_CODES:
                logging.warning(
                    "xmm.lifecycle.stage=processed_result_writeback "
                    "xmm.outcome=failed %s "
                    "Permanent gRPC failure (%s) updating ReportResult for "
                    "BasicReport %s, MeasurementConsumer %s; marking FAILED",
                    _error_fields(e),
                    e.code().name,
                    basic_report.external_basic_report_id,
                    basic_report.cmms_measurement_consumer_id,
                    exc_info=self._log_noise_correction_values,
                )
                self._fail_basic_report(basic_report)
                return False
            # Retry transient service and transport failures on the next tick.
            logging.warning(
                "xmm.lifecycle.stage=processed_result_writeback "
                "xmm.outcome=in_progress xmm.error.retryable=true "
                "%s "
                "Transient failure (%s) updating "
                "ReportResult for BasicReport"
                " %s, MeasurementConsumer %s; will retry next tick",
                _error_fields(e),
                e.code().name,
                basic_report.external_basic_report_id,
                basic_report.cmms_measurement_consumer_id,
                exc_info=self._log_noise_correction_values,
            )
            return False
        except Exception as error:
            logging.warning(
                "xmm.lifecycle.stage=processed_result_writeback "
                "xmm.outcome=failed %s "
                "Non-gRPC failure updating ReportResult for BasicReport %s, "
                "MeasurementConsumer %s; marking FAILED",
                _error_fields(error),
                basic_report.external_basic_report_id,
                basic_report.cmms_measurement_consumer_id,
                exc_info=self._log_noise_correction_values,
            )
            self._fail_basic_report(basic_report)
            return False

        logging.info(
            "xmm.lifecycle.stage=processed_result_writeback "
            "xmm.outcome=succeeded Finished post-processing BasicReport"
        )
        return succeeded

    def _fail_basic_report(
        self, basic_report: basic_report_pb2.BasicReport
    ) -> bool:
        logging.info(
            "xmm.lifecycle.stage=basic_report_failure_writeback "
            "xmm.outcome=started Marking BasicReport %s for "
            "MeasurementConsumer %s as FAILED",
            basic_report.external_basic_report_id,
            basic_report.cmms_measurement_consumer_id,
        )
        try:
            self._basic_reports_stub.FailBasicReport(
                basic_reports_service_pb2.FailBasicReportRequest(
                    cmms_measurement_consumer_id=(
                        basic_report.cmms_measurement_consumer_id
                    ),
                    external_basic_report_id=(
                        basic_report.external_basic_report_id
                    ),
                )
            )
            logging.info(
                "xmm.lifecycle.stage=basic_report_failure_writeback "
                "xmm.outcome=succeeded Marked BasicReport %s for "
                "MeasurementConsumer %s as FAILED",
                basic_report.external_basic_report_id,
                basic_report.cmms_measurement_consumer_id,
            )
            return True
        except Exception as error:
            logging.error(
                "xmm.lifecycle.stage=basic_report_failure_writeback "
                "xmm.outcome=failed %s "
                "Failed to mark BasicReport %s for MeasurementConsumer %s as FAILED",
                _error_fields(error),
                basic_report.external_basic_report_id,
                basic_report.cmms_measurement_consumer_id,
                exc_info=self._log_noise_correction_values,
            )
            return False

    def execute(self) -> bool:
        """Runs the post-processing job.

        This method lists all basic reports in the UNPROCESSED_RESULTS_READY
        state, iterates through them, and attempts to process each one. It
        handles pagination to ensure all reports are processed.

        Returns:
            True if all reports were processed successfully, False otherwise.
        """
        job_succeeded = True

        # Initial requests.
        basic_reports_request = basic_reports_service_pb2.ListBasicReportsRequest(
            page_size=_MAX_PAGE_SIZE,
            filter=basic_reports_service_pb2.ListBasicReportsRequest.Filter(
                state=basic_report_pb2.BasicReport.State.UNPROCESSED_RESULTS_READY
            ),
        )

        while True:
            response = self._basic_reports_stub.ListBasicReports(
                basic_reports_request
            )

            # Processes basic report in this page.
            for report in response.basic_reports:
                if not self._process_basic_report(report):
                    job_succeeded = False

            # Gets the request for the next page or breaks when there is no
            # more basic reports to process.
            if response.HasField("next_page_token"):
                basic_reports_request.page_token.CopyFrom(
                    response.next_page_token
                )
            else:
                break

        return job_succeeded
