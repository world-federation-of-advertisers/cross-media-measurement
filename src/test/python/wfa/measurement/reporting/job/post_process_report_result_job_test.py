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

from absl import logging
import logging as stdlib_logging
import unittest
from unittest import mock
import grpc

from wfa.measurement.internal.reporting.v2 import basic_report_pb2
from wfa.measurement.internal.reporting.v2 import basic_reports_service_pb2
from wfa.measurement.internal.reporting.v2 import report_results_service_pb2
from google.rpc import error_details_pb2
from google.rpc import status_pb2
from google.protobuf import any_pb2
from noiseninja import noise_correction_value_logging
from noiseninja.solver import SolverTimeLimitError
from job import post_process_report_result_job
from tools import post_process_report_result
from tools.potential_direct_result_minimum_thresholds import (
    PotentialDirectResultMinimumThresholds,
)

BasicReport = basic_report_pb2.BasicReport


class PostProcessReportResultJobTest(unittest.TestCase):

    def test_exception_logs_omit_values_when_disabled(self):
        self._assert_exception_value_logging(False)

    def test_exception_logs_include_values_when_enabled(self):
        self._assert_exception_value_logging(True)

    def _assert_exception_value_logging(self, enabled: bool):
        for stage in ("post_process", "writeback"):
            with self.subTest(stage=stage):
                job = post_process_report_result_job.PostProcessReportResultJob(
                    mock.create_autospec(grpc.Channel),
                    log_noise_correction_values=enabled,
                    enable_validation=True,
                    enable_correction=True,
                )
                basic_report = BasicReport(
                    cmms_measurement_consumer_id="mc_id_1",
                    external_basic_report_id="basic_report_1",
                    external_report_result_id=101,
                )
                self.mock_post_processor.process.side_effect = None
                self.mock_report_results_stub.AddProcessedResultValues.side_effect = None
                if stage == "post_process":
                    self.mock_post_processor.process.side_effect = ValueError(
                        "Invalid reach=938475629"
                    )
                else:
                    self.mock_post_processor.process.return_value = (
                        report_results_service_pb2.AddProcessedResultValuesRequest(
                            cmms_measurement_consumer_id="mc_id_1",
                            external_report_result_id=101,
                        )
                    )
                    self.mock_report_results_stub.AddProcessedResultValues.side_effect = (
                        ValueError("Invalid reach=938475629")
                    )

                with self.assertLogs(level="WARNING") as captured:
                    self.assertFalse(job._process_basic_report(basic_report))

                output = "\n".join(captured.output)
                self.assertIn("xmm.error.type=ValueError", output)
                self.assertIn("basic_report_1", output)
                if enabled:
                    self.assertIn("reach=938475629", output)
                else:
                    self.assertNotIn("938475629", output)
                    self.assertNotIn("Traceback", output)

    def test_mismatched_status_trailer_omits_values_when_disabled(self):
        self._assert_mismatched_status_trailer_logging(False)

    def test_mismatched_status_trailer_includes_values_when_enabled(self):
        self._assert_mismatched_status_trailer_logging(True)

    def _assert_mismatched_status_trailer_logging(self, enabled: bool):
        job = post_process_report_result_job.PostProcessReportResultJob(
            mock.create_autospec(grpc.Channel),
            log_noise_correction_values=enabled,
            enable_validation=True,
            enable_correction=True,
        )
        basic_report = BasicReport(
            cmms_measurement_consumer_id="mc_id_1",
            external_basic_report_id="basic_report_1",
            external_report_result_id=101,
        )
        self.mock_post_processor.process.return_value = (
            report_results_service_pb2.AddProcessedResultValuesRequest(
                cmms_measurement_consumer_id="mc_id_1",
                external_report_result_id=101,
            )
        )
        rpc_error = self._make_rpc_error_with_error_info(
            grpc.StatusCode.FAILED_PRECONDITION,
            reason="BASIC_REPORT_STATE_INVALID",
            metadata={"basicReportState": "SUCCEEDED"},
            details_text="Invalid reach=938475629",
        )
        rpc_error.details = lambda: "Different status text"
        self.mock_report_results_stub.AddProcessedResultValues.side_effect = rpc_error

        with self.assertLogs(level="WARNING") as captured:
            self.assertFalse(job._process_basic_report(basic_report))

        output = "\n".join(captured.output)
        self.assertIn("Failed to parse google.rpc.Status", output)
        self.assertIn("FAILED_PRECONDITION", output)
        self.mock_basic_reports_stub.FailBasicReport.assert_called_once()
        if enabled:
            self.assertIn("reach=938475629", output)
            self.assertIn("ValueError", output)
        else:
            self.assertNotIn("938475629", output)
            self.assertNotIn("Traceback", output)

    def test_assembly_only_writes_processed_results(self):
        job = post_process_report_result_job.PostProcessReportResultJob(
            mock.create_autospec(grpc.Channel),
            log_noise_correction_values=False,
            enable_validation=False,
            enable_correction=False,
        )
        request = report_results_service_pb2.AddProcessedResultValuesRequest(
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101
        )
        self.mock_post_processor.process.return_value = request
        basic_report = BasicReport(
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101
        )

        self.assertTrue(job._process_basic_report(basic_report))

        self.assertFalse(
            self.mock_post_processor_class.call_args.kwargs["enable_validation"]
        )
        self.assertFalse(
            self.mock_post_processor_class.call_args.kwargs["enable_correction"]
        )
        self.mock_report_results_stub.AddProcessedResultValues.assert_called_once_with(
            request
        )
        self.mock_basic_reports_stub.FailBasicReport.assert_not_called()

    def test_report_trace_filter_adds_basic_report_and_report_names(self):
        basic_report = BasicReport(
            cmms_measurement_consumer_id="mc_id_1",
            external_basic_report_id="basic_report_1",
            external_report_id="report_1",
        )
        record = stdlib_logging.LogRecord(
            name="test",
            level=stdlib_logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="xmm.lifecycle.stage=noise_correction xmm.outcome=started",
            args=(),
            exc_info=None,
        )

        with post_process_report_result_job._report_trace_logging_context(
            basic_report
        ):
            post_process_report_result_job._ReportTraceFilter().filter(record)

        self.assertIn(
            "xmm.basic_report.name=measurementConsumers/mc_id_1/"
            "basicReports/basic_report_1",
            record.getMessage(),
        )
        self.assertIn(
            "xmm.report.name=measurementConsumers/mc_id_1/reports/report_1",
            record.getMessage(),
        )
        self.assertIn("xmm.lifecycle.stage=noise_correction", record.getMessage())

    @staticmethod
    def _make_rpc_error_with_error_info(
        code: grpc.StatusCode,
        reason: str,
        metadata: dict,
        details_text: str = "",
        domain: str = "internal.reporting.halo-cmm.org",
    ) -> grpc.RpcError:
        """Builds a grpc.RpcError that carries a google.rpc.Status with an
        ErrorInfo in its trailing metadata, matching the wire format the
        Reporting server emits.
        """
        error_info = error_details_pb2.ErrorInfo(
            domain=domain,
            reason=reason,
            metadata=metadata,
        )
        any_detail = any_pb2.Any()
        any_detail.Pack(error_info)
        status = status_pb2.Status(
            code=code.value[0],
            message=details_text,
            details=[any_detail],
        )
        rpc_error = grpc.RpcError()
        rpc_error.code = lambda c=code: c
        rpc_error.details = lambda d=details_text: d
        rpc_error.trailing_metadata = lambda b=status.SerializeToString(): (
            ("grpc-status-details-bin", b),
        )
        return rpc_error

    def setUp(self):
        super().setUp()
        self.mock_report_results_stub = mock.MagicMock()
        self.mock_reporting_sets_stub = mock.MagicMock()
        self.mock_basic_reports_stub = mock.MagicMock()

        self.mock_post_processor = mock.MagicMock(
            spec=post_process_report_result.PostProcessReportResult
        )

        # Mocks the gRPC channels and stubs.
        self.patches = [
            mock.patch(
                "wfa.measurement.internal.reporting.v2.report_results_service_pb2_grpc.ReportResultsStub",
                return_value=self.mock_report_results_stub,
            ),
            mock.patch(
                "wfa.measurement.internal.reporting.v2.reporting_sets_service_pb2_grpc.ReportingSetsStub",
                return_value=self.mock_reporting_sets_stub,
            ),
            mock.patch(
                "wfa.measurement.internal.reporting.v2.basic_reports_service_pb2_grpc.BasicReportsStub",
                return_value=self.mock_basic_reports_stub,
            ),
            mock.patch(
                "tools.post_process_report_result.PostProcessReportResult",
                return_value=self.mock_post_processor,
            ),
        ]
        started_patches = [patch.start() for patch in self.patches]
        self.mock_post_processor_class = started_patches[-1]

        mock_channel = mock.create_autospec(grpc.Channel)
        self.job = post_process_report_result_job.PostProcessReportResultJob(
            mock_channel,
            log_noise_correction_values=False,
            enable_validation=True,
            enable_correction=True,
        )

    def tearDown(self):
        for patch in self.patches:
            patch.stop()
        super().tearDown()

    def test_value_logging_context_is_enabled_only_during_processing(self):
        mock_channel = mock.create_autospec(grpc.Channel)
        job = post_process_report_result_job.PostProcessReportResultJob(
            mock_channel,
            log_noise_correction_values=True,
            enable_validation=True,
            enable_correction=True,
        )
        basic_report = BasicReport(
            cmms_measurement_consumer_id="mc_id_1",
            external_basic_report_id="basic_report_1",
            external_report_result_id=101,
        )

        def process(*unused_args):
            self.assertTrue(noise_correction_value_logging.is_enabled())
            return None

        self.mock_post_processor.process.side_effect = process

        self.assertTrue(job._process_basic_report(basic_report))
        self.assertFalse(noise_correction_value_logging.is_enabled())

    def test_solver_timeout_retries_same_report_and_continues_other_reports(self):
        reports = [
            BasicReport(
                cmms_measurement_consumer_id="mc_id_1",
                external_basic_report_id=f"basic_report_{i}",
                external_report_result_id=i,
                state=BasicReport.UNPROCESSED_RESULTS_READY,
            )
            for i in (1, 2)
        ]
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(basic_reports=reports)
        )
        requests = [
            report_results_service_pb2.AddProcessedResultValuesRequest(
                cmms_measurement_consumer_id="mc_id_1",
                external_report_result_id=i,
            )
            for i in (1, 2)
        ]
        self.mock_post_processor.process.side_effect = [
            SolverTimeLimitError("allowance exhausted"),
            requests[1],
            requests[0],
            requests[1],
        ]

        with self.assertLogs(level="WARNING") as captured:
            self.assertFalse(self.job.execute())
        self.assertIn("xmm.error.retryable=true", "\n".join(captured.output))
        self.mock_basic_reports_stub.FailBasicReport.assert_not_called()
        self.mock_report_results_stub.AddProcessedResultValues.assert_called_once_with(
            requests[1]
        )

        # The next invocation sees the same ready results, without recreating
        # measurements. A longer allowance or a successful retry can finish it.
        self.assertTrue(self.job.execute())
        self.mock_basic_reports_stub.FailBasicReport.assert_not_called()
        self.mock_report_results_stub.AddProcessedResultValues.assert_any_call(
            requests[0]
        )
        self.assertEqual(
            self.mock_report_results_stub.AddProcessedResultValues.call_count, 3
        )
        for call in self.mock_basic_reports_stub.ListBasicReports.call_args_list:
            self.assertEqual(
                call.args[0].filter.state, BasicReport.UNPROCESSED_RESULTS_READY
            )

    def test_execute_unprocessed_reports_successfully(self):
        # Sets up mock objects.
        mock_report1 = BasicReport(
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        mock_report2 = BasicReport(
            cmms_measurement_consumer_id="mc_id_2",
            external_report_result_id=102,
        )
        self.mock_basic_reports_stub.ListBasicReports.side_effect = [
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report1],
                next_page_token=basic_reports_service_pb2.ListBasicReportsPageToken(),
            ),
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report2],
            ),
        ]

        mock_request = (
            report_results_service_pb2.AddProcessedResultValuesRequest()
        )
        self.mock_post_processor.process.return_value = mock_request

        # Executes the job.
        result = self.job.execute()

        # Verifies the expected behavior.
        self.assertTrue(result)
        self.assertEqual(
            self.mock_basic_reports_stub.ListBasicReports.call_count, 2
        )
        self.assertEqual(self.mock_post_processor.process.call_count, 2)
        self.mock_post_processor.process.assert_any_call("mc_id_1", 101, [])
        self.mock_post_processor.process.assert_any_call("mc_id_2", 102, [])

        self.assertEqual(
            self.mock_report_results_stub.AddProcessedResultValues.call_count, 2
        )
        self.mock_report_results_stub.AddProcessedResultValues.assert_called_with(
            mock_request
        )

    def test_execute_with_exemption(self):
        # Sets up mock objects.
        mock_channel = mock.create_autospec(grpc.Channel)
        job_with_exemption = (
            post_process_report_result_job.PostProcessReportResultJob(
                mock_channel,
                log_noise_correction_values=False,
                ami_mrc_exempted_edps=[
                    "dataProviders/edp1",
                    "dataProviders/edp2",
                ],
                enable_validation=True,
                enable_correction=True,
            )
        )
        mock_report = BasicReport(
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report]
            )
        )

        mock_request = (
            report_results_service_pb2.AddProcessedResultValuesRequest()
        )
        self.mock_post_processor.process.return_value = mock_request

        # Executes the job.
        result = job_with_exemption.execute()

        # Verifies the expected behavior.
        self.assertTrue(result)
        self.mock_post_processor.process.assert_called_once_with(
            "mc_id_1",
            101,
            ["dataProviders/edp1", "dataProviders/edp2"],
        )

    def test_potential_direct_thresholds_are_passed_to_post_processor(self):
        mock_channel = mock.create_autospec(grpc.Channel)
        thresholds = PotentialDirectResultMinimumThresholds(
            min_users=100,
            min_impressions=1000,
        )

        post_process_report_result_job.PostProcessReportResultJob(
            mock_channel,
            log_noise_correction_values=False,
            potential_direct_result_minimum_thresholds=thresholds,
            potential_direct_thresholding_edps=["dataProviders/edp1"],
            enable_validation=True,
            enable_correction=True,
        )

        self.mock_post_processor_class.assert_any_call(
            self.mock_report_results_stub,
            self.mock_reporting_sets_stub,
            enable_validation=True,
            enable_correction=True,
            potential_direct_result_minimum_thresholds=thresholds,
            potential_direct_thresholding_edps=["dataProviders/edp1"],
            one_plus_reach_from_reach=False,
        )
        self.mock_post_processor_class.assert_any_call(
            self.mock_report_results_stub,
            self.mock_reporting_sets_stub,
            enable_validation=False,
            enable_correction=False,
            potential_direct_result_minimum_thresholds=thresholds,
            potential_direct_thresholding_edps=["dataProviders/edp1"],
            one_plus_reach_from_reach=True,
        )

    def _create_job_with_separate_post_processors(self):
        report_post_processor = mock.MagicMock()
        multimeasurement_post_processor = mock.MagicMock()
        self.mock_post_processor_class.side_effect = [
            report_post_processor,
            multimeasurement_post_processor,
        ]
        job = post_process_report_result_job.PostProcessReportResultJob(
            mock.create_autospec(grpc.Channel),
            log_noise_correction_values=False,
            enable_validation=True,
            enable_correction=True,
        )
        return job, report_post_processor, multimeasurement_post_processor

    def test_multimeasurement_basic_report_skips_validation_and_correction(
        self,
    ):
        job, report_post_processor, multimeasurement_post_processor = (
            self._create_job_with_separate_post_processors()
        )
        request = report_results_service_pb2.AddProcessedResultValuesRequest(
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        multimeasurement_post_processor.process.return_value = request
        basic_report = BasicReport(
            cmms_measurement_consumer_id="mc_id_1",
            external_basic_report_id="basic_report_1",
            external_report_result_id=101,
        )

        self.assertTrue(job._process_basic_report(basic_report))

        multimeasurement_post_processor.process.assert_called_once_with(
            "mc_id_1", 101, []
        )
        report_post_processor.process.assert_not_called()
        self.assertEqual(
            self.mock_post_processor_class.call_args_list[1].kwargs[
                "enable_validation"
            ],
            False,
        )
        self.assertEqual(
            self.mock_post_processor_class.call_args_list[1].kwargs[
                "enable_correction"
            ],
            False,
        )
        self.assertEqual(
            self.mock_post_processor_class.call_args_list[1].kwargs[
                "one_plus_reach_from_reach"
            ],
            True,
        )
        self.mock_report_results_stub.AddProcessedResultValues.assert_called_once_with(
            request
        )

    def test_report_basic_report_uses_configured_validation_and_correction(
        self,
    ):
        job, report_post_processor, multimeasurement_post_processor = (
            self._create_job_with_separate_post_processors()
        )
        request = report_results_service_pb2.AddProcessedResultValuesRequest(
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        report_post_processor.process.return_value = request
        basic_report = BasicReport(
            cmms_measurement_consumer_id="mc_id_1",
            external_basic_report_id="basic_report_1",
            external_report_id="report_1",
            external_report_result_id=101,
        )

        self.assertTrue(job._process_basic_report(basic_report))

        report_post_processor.process.assert_called_once_with(
            "mc_id_1", 101, []
        )
        multimeasurement_post_processor.process.assert_not_called()
        self.assertEqual(
            self.mock_post_processor_class.call_args_list[0].kwargs[
                "enable_validation"
            ],
            True,
        )
        self.assertEqual(
            self.mock_post_processor_class.call_args_list[0].kwargs[
                "enable_correction"
            ],
            True,
        )
        self.assertEqual(
            self.mock_post_processor_class.call_args_list[0].kwargs[
                "one_plus_reach_from_reach"
            ],
            False,
        )

    def test_execute_no_unprocessed_reports(self):
        # Sets up mock objects.
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(basic_reports=[])
        )

        # Executes the job.
        result = self.job.execute()

        # Verifies the expected behavior.
        self.assertTrue(result)
        self.mock_basic_reports_stub.ListBasicReports.assert_called_once()
        self.mock_post_processor.process.assert_not_called()
        self.mock_report_results_stub.AddProcessedResultValues.assert_not_called()

    @mock.patch.object(logging, "info", autospec=True)
    def test_no_update_logs_noise_correction_succeeded(self, mock_logging):
        mock_report = BasicReport(
            external_basic_report_id="basic_report_1",
            external_report_id="report_1",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report]
            )
        )
        self.mock_post_processor.process.return_value = None

        result = self.job.execute()

        self.assertTrue(result)
        self.assertTrue(
            any(
                call.args[0] % call.args[1:]
                == "xmm.lifecycle.stage=noise_correction "
                "xmm.outcome=succeeded "
                "xmm.operation.result=no_update_required "
                "xmm.noise_correction.validation_enabled=true "
                "xmm.noise_correction.correction_enabled=true"
                for call in mock_logging.call_args_list
            )
        )

    @mock.patch.object(logging, "warning", autospec=True)
    def test_execute_with_failure(self, mock_logging):
        # Sets up mock objects.
        mock_report1 = BasicReport(
            external_basic_report_id="basic_report_1",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        mock_report2 = BasicReport(
            external_basic_report_id="basic_report_2",
            cmms_measurement_consumer_id="mc_id_2",
            external_report_result_id=102,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report1, mock_report2]
            )
        )

        mock_request = (
            report_results_service_pb2.AddProcessedResultValuesRequest()
        )

        # The first call fails, the second succeeds.
        self.mock_post_processor.process.side_effect = [
            Exception("Error processing report"),
            mock_request,
        ]

        # Executes the job.
        result = self.job.execute()

        # Verifies the expected behavior.
        self.assertFalse(result)
        self.assertEqual(self.mock_post_processor.process.call_count, 2)

        # Verifies that the successful report was still updated.
        self.mock_report_results_stub.AddProcessedResultValues.assert_called_once_with(
            mock_request
        )
        self.mock_basic_reports_stub.FailBasicReport.assert_called_once_with(
            basic_reports_service_pb2.FailBasicReportRequest(
                cmms_measurement_consumer_id="mc_id_1",
                external_basic_report_id="basic_report_1",
            )
        )
        # Verifies that the exception was logged.
        mock_logging.assert_called_once_with(
            "xmm.lifecycle.stage=noise_correction xmm.outcome=failed "
            "%s "
            "Failed to process BasicReport %s for MeasurementConsumer %s",
            "xmm.error.type=Exception",
            "basic_report_1",
            "mc_id_1",
            exc_info=False,
        )

    def _noise_correction_failure(self):
        failed_result = post_process_report_result.ReportPostProcessorResult(
            status=post_process_report_result.ReportPostProcessorStatus(
                status_code=(
                    post_process_report_result.ReportPostProcessorStatus.SOLUTION_NOT_FOUND
                ),
                primal_equality_residual=3.5,
                primal_inequality_residual=4.5,
            )
        )
        failed_result.pre_correction_quality.zero_variance_measurements_status = (
            post_process_report_result.ReportQuality
            .ZeroVarianceMeasurementsStatus.INCONSISTENT
        )
        failed_summary = failed_result.pre_correction_report_summary_v2
        failed_summary.cmms_measurement_consumer_id = "mc_id_1"
        failed_summary.external_report_result_id = 101
        set_result = failed_summary.report_summary_set_results.add(
            external_reporting_set_result_id=123456789,
            impression_filter="ami",
            set_operation="union",
            data_providers=["reporting-set-1"],
        )
        set_result.whole_campaign_result.reach.value = 918273645
        set_result.whole_campaign_result.reach.standard_deviation = 12.5
        set_result.whole_campaign_result.reach.metric = "synthetic-reach"

        successful_result = post_process_report_result.ReportPostProcessorResult(
            status=post_process_report_result.ReportPostProcessorStatus(
                status_code=(
                    post_process_report_result.ReportPostProcessorStatus.SOLUTION_FOUND_WITH_HIGHS
                )
            )
        )
        successful_summary = successful_result.pre_correction_report_summary_v2
        successful_summary.cmms_measurement_consumer_id = "mc_id_1"
        successful_summary.external_report_result_id = 101

        context = post_process_report_result.ReportingSetDiagnosticContext(
            external_reporting_set_id="reporting-set-1",
            external_reporting_set_result_id=123456789,
            primitive_reporting_set_ids=("primitive-reporting-set-1",),
            data_provider_resource_names=("dataProviders/provider-1",),
            window_end_dates=("2026-09-30",),
        )
        measurement_context = (
            post_process_report_result.MeasurementDiagnosticContext(
                external_reporting_set_result_id=123456789,
                impression_qualification_filter_type="EXTERNAL",
                external_impression_qualification_filter_id="ami",
                venn_diagram_region_type="UNION",
                source_reporting_set_type="COMPOSITE",
                source_reporting_set_root_operation="DIFFERENCE",
                metric_frequency="WEEKLY",
                window_type="NON_CUMULATIVE",
                is_cumulative=False,
                measurement_type="REACH_AND_FREQUENCY",
                data_provider_count=1,
                window_end_date="2026-09-30",
                reach_value=820,
                reach_standard_deviation=12.5,
                impression_count_value=1000,
                impression_count_standard_deviation=20.0,
                frequency_buckets=(
                    post_process_report_result.FrequencyBucketDiagnostic(
                        frequency=1,
                        value=0,
                        standard_deviation=0.0,
                    ),
                ),
                frequency_bucket_count=1,
                frequency_bucket_sum=0,
                reach_minus_frequency_bucket_sum=820,
                minimum_impressions_from_frequency=0,
                impressions_minus_minimum_from_frequency=1000,
                potential_direct_thresholding_eligible=True,
                threshold_uncertainty_applied_to=("REACH",),
                threshold_uncertainty_skip_reason="",
                threshold_min_users=100,
                threshold_min_impressions=1000,
            )
        )
        violation = post_process_report_result.ConstraintViolation(
            constraint_name="REACH_EQUALS_FREQUENCY_BUCKET_SUM",
            relation="EQUAL",
            left_metric="ami",
            right_metric="ami",
            data_providers=("reporting-set-1",),
            window_type="NON_CUMULATIVE",
            period=0,
            left_measurement_names=("synthetic-reach",),
            right_measurement_names=("synthetic-frequency-bin-1",),
            left_value=820,
            right_value=0,
            difference=820,
            tolerance=1,
        )
        return post_process_report_result.NoiseCorrectionFailure([
            post_process_report_result.ReportSummaryProcessingResult(
                report_summary_index=0,
                result=failed_result,
                constraint_violations=(violation,),
                reporting_set_contexts=(context,),
                measurement_contexts=(measurement_context,),
                internal_error_type=None,
                internal_error_traceback=None,
            ),
            post_process_report_result.ReportSummaryProcessingResult(
                report_summary_index=1,
                result=successful_result,
                constraint_violations=(),
                reporting_set_contexts=(context,),
                measurement_contexts=(measurement_context,),
                internal_error_type=None,
                internal_error_traceback=None,
            ),
        ])

    def test_noise_correction_failure_logs_every_summary_without_values(self):
        basic_report = BasicReport(
            external_basic_report_id="basic_report_1",
            external_report_id="report_1",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[basic_report]
            )
        )
        self.mock_post_processor.process.side_effect = (
            self._noise_correction_failure()
        )

        with self.assertLogs(level="WARNING") as captured:
            result = self.job.execute()

        logs = "\n".join(captured.output)
        self.assertFalse(result)
        self.assertEqual(logs.count("report_failed=true"), 2)
        self.assertIn("summary_failed=true", logs)
        self.assertIn("summary_failed=false", logs)
        self.assertIn("measurement_values_logging_enabled=false", logs)
        self.assertIn("status=SOLUTION_NOT_FOUND", logs)
        self.assertNotIn("primal_equality_residual", logs)
        self.assertNotIn("primal_inequality_residual", logs)
        self.assertNotIn("3.5", logs)
        self.assertNotIn("4.5", logs)
        self.assertIn(
            "issue_codes=QP_SOLUTION_NOT_FOUND,"
            "ZERO_VARIANCE_MEASUREMENTS_INCONSISTENT_PRE_CORRECTION",
            logs,
        )
        self.assertIn(
            "constraint_codes=REACH_EQUALS_FREQUENCY_BUCKET_SUM", logs
        )
        self.assertIn(
            "constraint_attribution=PRE_CORRECTION_VIOLATIONS_FOUND", logs
        )
        self.assertIn(
            "constraint_attribution=NOT_APPLICABLE", logs
        )
        self.assertIn("constraint_violation_count=1", logs)
        self.assertNotIn("diagnostic_record_type=", logs)
        self.assertNotIn("918273645", logs)
        self.assertNotIn("12.5", logs)
        self.assertNotIn('"left_value":820', logs)
        self.assertNotIn("primitive-reporting-set-1", logs)
        self.assertNotIn("dataProviders/provider-1", logs)
        self.assertNotIn("2026-09-30", logs)
        self.assertNotIn("REACH_AND_FREQUENCY", logs)
        self.assertNotIn("NON_CUMULATIVE", logs)
        self.assertNotIn("DIFFERENCE", logs)
        self.assertNotIn('"policy"', logs)
        self.mock_basic_reports_stub.FailBasicReport.assert_called_once()

    def test_noise_correction_failure_logs_values_when_enabled(self):
        mock_channel = mock.create_autospec(grpc.Channel)
        job = post_process_report_result_job.PostProcessReportResultJob(
            mock_channel,
            log_noise_correction_values=True,
            enable_validation=True,
            enable_correction=True,
        )
        basic_report = BasicReport(
            external_basic_report_id="basic_report_1",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[basic_report]
            )
        )
        self.mock_post_processor.process.side_effect = (
            self._noise_correction_failure()
        )

        with self.assertLogs(level="WARNING") as captured:
            result = job.execute()

        logs = "\n".join(captured.output)
        self.assertFalse(result)
        self.assertEqual(logs.count("report_failed=true"), 2)
        self.assertIn("measurement_values_logging_enabled=true", logs)
        self.assertNotIn("pre_correction_report_summary_v2", logs)
        self.assertIn("diagnostic_record_type=REPORT_CONTEXT", logs)
        self.assertIn('"primal_equality_residual":3.5', logs)
        self.assertIn(
            '"primal_inequality_residual":4.5',
            logs,
        )
        self.assertIn("diagnostic_record_type=REPORTING_SET_CONTEXT", logs)
        self.assertIn("diagnostic_record_type=MEASUREMENT", logs)
        self.assertIn("diagnostic_record_type=CONSTRAINT_VIOLATION", logs)
        self.assertIn('"reach_value":820', logs)
        self.assertIn('"reach_standard_deviation":12.5', logs)
        self.assertIn('"frequency_bucket_sum":0', logs)
        self.assertIn('"reach_minus_frequency_bucket_sum":820', logs)
        self.assertIn('"threshold_uncertainty_applied_to":["REACH"]', logs)
        self.assertIn('"threshold_min_users":100', logs)
        self.assertIn('"left_value":820', logs)
        self.assertIn("reporting-set-1", logs)
        self.assertIn("primitive-reporting-set-1", logs)
        self.assertIn("dataProviders/provider-1", logs)
        self.assertIn("2026-09-30", logs)
        self.assertIn("REACH_AND_FREQUENCY", logs)
        self.assertIn("NON_CUMULATIVE", logs)
        self.assertIn("DIFFERENCE", logs)
        self.assertIn('"impression_qualification_filter_type":"EXTERNAL"', logs)
        self.assertIn(
            '"external_impression_qualification_filter_id":"ami"', logs
        )
        self.assertNotIn('"policy"', logs)
        self.assertNotIn("UNIQUE", logs)
        self.assertNotIn("INCREMENTAL", logs)

    @mock.patch.object(logging, "info", autospec=True)
    def test_fail_basic_report_logs_started_and_succeeded(self, mock_info):
        mock_report = BasicReport(
            external_basic_report_id="basic_report_1",
            cmms_measurement_consumer_id="mc_id_1",
        )

        result = self.job._fail_basic_report(mock_report)

        self.assertTrue(result)
        mock_info.assert_has_calls(
            [
                mock.call(
                    "xmm.lifecycle.stage=basic_report_failure_writeback "
                    "xmm.outcome=started Marking BasicReport %s for "
                    "MeasurementConsumer %s as FAILED",
                    "basic_report_1",
                    "mc_id_1",
                ),
                mock.call(
                    "xmm.lifecycle.stage=basic_report_failure_writeback "
                    "xmm.outcome=succeeded Marked BasicReport %s for "
                    "MeasurementConsumer %s as FAILED",
                    "basic_report_1",
                    "mc_id_1",
                ),
            ]
        )

    @mock.patch.object(logging, "error", autospec=True)
    def test_fail_basic_report_failure_is_structured(self, mock_error):
        mock_report = BasicReport(
            external_basic_report_id="basic_report_1",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report]
            )
        )
        self.mock_post_processor.process.side_effect = ValueError("bad input")
        self.mock_basic_reports_stub.FailBasicReport.side_effect = RuntimeError(
            "write failed"
        )

        result = self.job.execute()

        self.assertFalse(result)
        self.assertTrue(
            any(
                "xmm.lifecycle.stage=basic_report_failure_writeback "
                "xmm.outcome=failed %s" in call.args[0]
                and call.args[1] == "xmm.error.type=RuntimeError"
                for call in mock_error.call_args_list
            )
        )

    @mock.patch.object(logging, "info", autospec=True)
    def test_execute_skips_basic_report_already_processed(self, mock_logging):
        """Regression test: if AddProcessedResultValues fails because the
        BasicReport state is no longer UNPROCESSED_RESULTS_READY (e.g. it was
        already advanced to SUCCEEDED by another writer between the list call
        and the add call), the job should NOT mark the BasicReport as FAILED.
        That would corrupt a BasicReport that already has valid processed
        results. Instead, the job should skip it and continue.
        """
        mock_report = BasicReport(
            external_basic_report_id="basic_report_already_done",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report]
            )
        )

        mock_request = (
            report_results_service_pb2.AddProcessedResultValuesRequest()
        )
        self.mock_post_processor.process.return_value = mock_request

        # Server emits FAILED_PRECONDITION with ErrorInfo whose
        # basicReportState says the BR is already past
        # UNPROCESSED_RESULTS_READY.
        rpc_error = self._make_rpc_error_with_error_info(
            code=grpc.StatusCode.FAILED_PRECONDITION,
            reason="BASIC_REPORT_STATE_INVALID",
            metadata={"basicReportState": "SUCCEEDED"},
            details_text=(
                "BasicReport with external key (mc_id_1,"
                " basic_report_already_done) is in state SUCCEEDED which is"
                " invalid for the operation"
            ),
        )
        self.mock_report_results_stub.AddProcessedResultValues.side_effect = (
            rpc_error
        )

        result = self.job.execute()

        # Job should succeed overall (the BR was already done by someone else).
        self.assertTrue(result)
        # The BasicReport must NOT be marked FAILED.
        self.mock_basic_reports_stub.FailBasicReport.assert_not_called()
        self.assertTrue(
            any(
                "xmm.outcome=succeeded "
                "xmm.operation.result=already_completed" in call.args[0]
                for call in mock_logging.call_args_list
            )
        )

    def test_execute_fails_basic_report_on_other_failed_precondition(self):
        """When AddProcessedResultValues returns FAILED_PRECONDITION for a
        cause OTHER than the BasicReport state having advanced (e.g. missing
        ReportingSetResult/ReportingWindowResult -- real data integrity
        error), the BasicReport state is still UNPROCESSED_RESULTS_READY. The
        job must NOT silently skip; it should mark the BasicReport FAILED so
        the issue is surfaced.
        """
        mock_report = BasicReport(
            external_basic_report_id="basic_report_missing_data",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report]
            )
        )

        mock_request = (
            report_results_service_pb2.AddProcessedResultValuesRequest()
        )
        self.mock_post_processor.process.return_value = mock_request

        # Server emits FAILED_PRECONDITION with a DIFFERENT reason -- this
        # is a real data-integrity error, not "already advanced", and the
        # BasicReport must be marked FAILED.
        rpc_error = self._make_rpc_error_with_error_info(
            code=grpc.StatusCode.FAILED_PRECONDITION,
            reason="REPORTING_SET_RESULT_NOT_FOUND",
            metadata={},
            details_text="ReportingSetResult with external id (...) not found",
        )
        self.mock_report_results_stub.AddProcessedResultValues.side_effect = (
            rpc_error
        )

        result = self.job.execute()

        # Job should surface the failure.
        self.assertFalse(result)
        # The BasicReport must be marked FAILED so the integrity issue is
        # visible rather than silently retried forever.
        self.mock_basic_reports_stub.FailBasicReport.assert_called_once_with(
            basic_reports_service_pb2.FailBasicReportRequest(
                cmms_measurement_consumer_id="mc_id_1",
                external_basic_report_id="basic_report_missing_data",
            )
        )

    def test_execute_fails_basic_report_when_state_reason_comes_from_other_domain(
        self,
    ):
        """When AddProcessedResultValues returns FAILED_PRECONDITION with an
        ErrorInfo whose reason text matches BASIC_REPORT_STATE_INVALID but the
        domain is NOT the reporting server's, the BasicReport must NOT be
        silently skipped: the reason name is only meaningful within its own
        domain. Treat as a real failure -- mark FAILED.
        """
        mock_report = BasicReport(
            external_basic_report_id="basic_report_wrong_domain",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report]
            )
        )

        mock_request = (
            report_results_service_pb2.AddProcessedResultValuesRequest()
        )
        self.mock_post_processor.process.return_value = mock_request

        rpc_error = self._make_rpc_error_with_error_info(
            code=grpc.StatusCode.FAILED_PRECONDITION,
            reason="BASIC_REPORT_STATE_INVALID",
            metadata={"basicReportState": "SUCCEEDED"},
            details_text="lookalike error from some other subsystem",
            domain="other.example.com",
        )
        self.mock_report_results_stub.AddProcessedResultValues.side_effect = (
            rpc_error
        )

        result = self.job.execute()

        self.assertFalse(result)
        self.mock_basic_reports_stub.FailBasicReport.assert_called_once_with(
            basic_reports_service_pb2.FailBasicReportRequest(
                cmms_measurement_consumer_id="mc_id_1",
                external_basic_report_id="basic_report_wrong_domain",
            )
        )

    @mock.patch.object(logging, "warning", autospec=True)
    def test_execute_does_not_fail_on_transient_grpc_error(
        self, mock_warning
    ):
        """If AddProcessedResultValues fails with a transient gRPC error such
        as UNAVAILABLE, the BasicReport should be left in
        UNPROCESSED_RESULTS_READY for the next tick to retry; it must not be
        marked FAILED.
        """
        mock_report = BasicReport(
            external_basic_report_id="basic_report_transient",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report]
            )
        )

        mock_request = (
            report_results_service_pb2.AddProcessedResultValuesRequest()
        )
        self.mock_post_processor.process.return_value = mock_request

        rpc_error = grpc.RpcError()
        rpc_error.code = lambda: grpc.StatusCode.UNAVAILABLE
        rpc_error.details = lambda: "connection reset"
        self.mock_report_results_stub.AddProcessedResultValues.side_effect = (
            rpc_error
        )

        result = self.job.execute()

        self.assertFalse(result)
        # Transient failure should not fail the BasicReport.
        self.mock_basic_reports_stub.FailBasicReport.assert_not_called()
        self.assertTrue(
            any(
                "%s" in call.args[0]
                and call.args[1]
                == "xmm.error.type=RpcError xmm.error.code=grpc.UNAVAILABLE"
                for call in mock_warning.call_args_list
            )
        )

    @mock.patch.object(logging, "warning", autospec=True)
    def test_execute_fails_basic_report_on_permanent_grpc_error(
        self, mock_warning
    ):
        mock_report = BasicReport(
            external_basic_report_id="basic_report_invalid",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report]
            )
        )
        request = report_results_service_pb2.AddProcessedResultValuesRequest()
        self.mock_post_processor.process.return_value = request
        rpc_error = grpc.RpcError()
        rpc_error.code = lambda: grpc.StatusCode.INVALID_ARGUMENT
        rpc_error.details = lambda: "invalid result"
        self.mock_report_results_stub.AddProcessedResultValues.side_effect = (
            rpc_error
        )

        result = self.job.execute()

        self.assertFalse(result)
        self.mock_basic_reports_stub.FailBasicReport.assert_called_once_with(
            basic_reports_service_pb2.FailBasicReportRequest(
                cmms_measurement_consumer_id="mc_id_1",
                external_basic_report_id="basic_report_invalid",
            )
        )
        self.assertTrue(
            any(
                "Permanent gRPC failure" in call.args[0]
                and call.args[2] == "INVALID_ARGUMENT"
                for call in mock_warning.call_args_list
            )
        )

    @mock.patch.object(logging, "warning", autospec=True)
    def test_execute_structures_non_grpc_writeback_failure(
        self, mock_warning
    ):
        mock_report = BasicReport(
            external_basic_report_id="basic_report_writeback",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report]
            )
        )
        request = report_results_service_pb2.AddProcessedResultValuesRequest()
        self.mock_post_processor.process.return_value = request
        self.mock_report_results_stub.AddProcessedResultValues.side_effect = (
            ValueError("serialization failed")
        )

        result = self.job.execute()

        self.assertFalse(result)
        self.mock_basic_reports_stub.FailBasicReport.assert_called_once()
        self.assertTrue(
            any(
                "xmm.lifecycle.stage=processed_result_writeback "
                "xmm.outcome=failed %s" in call.args[0]
                and call.args[1] == "xmm.error.type=ValueError"
                for call in mock_warning.call_args_list
            )
        )

    @mock.patch.object(logging, "warning", autospec=True)
    def test_execute_records_wrapped_grpc_error_code(self, mock_warning):
        mock_report = BasicReport(
            external_basic_report_id="basic_report_wrapped_error",
            cmms_measurement_consumer_id="mc_id_1",
            external_report_result_id=101,
        )
        self.mock_basic_reports_stub.ListBasicReports.return_value = (
            basic_reports_service_pb2.ListBasicReportsResponse(
                basic_reports=[mock_report]
            )
        )
        rpc_error = grpc.RpcError()
        rpc_error.code = lambda: grpc.StatusCode.PERMISSION_DENIED
        try:
            raise RuntimeError("post-processing failed") from rpc_error
        except RuntimeError as error:
            wrapped_error = error
        self.mock_post_processor.process.side_effect = wrapped_error

        result = self.job.execute()

        self.assertFalse(result)
        self.assertTrue(
            any(
                call.args[1]
                == "xmm.error.type=RuntimeError "
                "xmm.error.code=grpc.PERMISSION_DENIED"
                for call in mock_warning.call_args_list
            )
        )


if __name__ == "__main__":
    unittest.main()
