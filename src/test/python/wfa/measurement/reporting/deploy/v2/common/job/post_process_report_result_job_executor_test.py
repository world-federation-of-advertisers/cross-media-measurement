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

import os
import unittest
from absl.testing import parameterized
from unittest import mock
from absl import flags
from absl.testing import flagsaver

from job import post_process_report_result_job_executor
from job import post_process_report_result_job
from noiseninja import solver
from noiseninja.noised_measurements import Measurement
from tools.potential_direct_result_minimum_thresholds import (
    PotentialDirectResultMinimumThresholds,
)


class PostProcessReportResultJobExecutorTest(parameterized.TestCase):

    @parameterized.named_parameters(
        ("default", 60.0, [60.0, 60.0]),
        ("override", 2.5, [2.5, 2.5]),
        ("unbounded", 0.0, [None] * (2 * solver.MAX_ATTEMPTS)),
    )
    @flagsaver.flagsaver(
        internal_api_target="internal_api_target",
        tls_cert_file="client_cert",
        tls_key_file="client_key",
        cert_collection_file="root_ca_cert",
    )
    @mock.patch("os.path.exists", return_value=True)
    @mock.patch("job.post_process_report_result_job.PostProcessReportResultJob")
    @mock.patch(
        "job.post_process_report_result_job_executor._get_secure_credentials"
    )
    @mock.patch(
        "job.post_process_report_result_job_executor._create_secure_channel"
    )
    def test_job_propagates_solver_time_budget(
        self,
        limit,
        expected,
        mock_channel,
        mock_credentials,
        mock_job,
        mock_exists,
    ):
        spec = solver.SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(10, 1, "test"))
        now = [0.0]
        budgets = []

        def backend(name, values, time_limit):
            budgets.append(time_limit)
            if time_limit is not None:
                now[0] += time_limit
            return mock.Mock(found=False)

        mock_job.return_value.execute.side_effect = lambda: solver.Solver(
            spec
        ).solve()
        with flagsaver.flagsaver(solver_time_limit_seconds=limit), mock.patch(
            "noiseninja.solver.monotonic", side_effect=lambda: now[0]
        ), mock.patch.object(
            solver.Solver, "_solve_with_initial_value", side_effect=backend
        ):
            if limit > 0:
                # Exhaustion propagates so the processor can retry this report.
                with self.assertRaises(solver.SolverTimeLimitError):
                    post_process_report_result_job_executor.main(["test_main"])
            else:
                post_process_report_result_job_executor.main(["test_main"])
        self.assertEqual(budgets, expected)
        self.assertEqual(solver._SOLVER_TIME_LIMIT_SECONDS.get(), 60.0)

    @parameterized.named_parameters(
        ("negative", "-1"),
        ("infinite", "inf"),
        ("nan", "nan"),
    )
    @flagsaver.flagsaver
    def test_invalid_solver_time_limit_flag_fails(self, value):
        with self.assertRaises(flags.IllegalFlagValueError):
            flags.FLAGS([
                "test_main",
                "--internal-api-target=test",
                "--tls-cert-file=test",
                "--tls-key-file=test",
                "--cert-collection-file=test",
                "--solver-time-limit-seconds=" + value,
            ])

    @flagsaver.flagsaver
    def test_solver_time_limit_alias_and_default(self):
        self.assertEqual(flags.FLAGS["solver_time_limit_seconds"].default, 60.0)
        flags.FLAGS([
            "test_main",
            "--internal-api-target=test",
            "--tls-cert-file=test",
            "--tls-key-file=test",
            "--cert-collection-file=test",
            "--solver-time-limit-seconds=0",
        ])
        self.assertEqual(flags.FLAGS["solver_time_limit_seconds"].value, 0.0)

    @parameterized.named_parameters(
        ("validation_and_correction", True, True),
        ("validation_only", True, False),
        ("correction_only", False, True),
        ("assembly_only", False, False),
    )
    @flagsaver.flagsaver(
        internal_api_target="internal_api_target",
        tls_cert_file="client_cert",
        tls_key_file="client_key",
        cert_collection_file="root_ca_cert",
    )
    @mock.patch("os.path.exists", return_value=True)
    @mock.patch("job.post_process_report_result_job.PostProcessReportResultJob")
    @mock.patch(
        "job.post_process_report_result_job_executor._get_secure_credentials"
    )
    @mock.patch(
        "job.post_process_report_result_job_executor._create_secure_channel"
    )
    def test_post_processor_runs_in_every_mode(
        self,
        enable_validation,
        enable_correction,
        mock_create_channel,
        mock_get_credentials,
        mock_job_class,
        mock_exists,
    ):
        with flagsaver.flagsaver(
            enable_validation=enable_validation,
            enable_correction=enable_correction,
        ):
            post_process_report_result_job_executor.main(["test_main"])

        self.assertEqual(
            mock_job_class.call_args.kwargs["enable_validation"],
            enable_validation,
        )
        self.assertEqual(
            mock_job_class.call_args.kwargs["enable_correction"],
            enable_correction,
        )
        mock_job_class.return_value.execute.assert_called_once()

    @flagsaver.flagsaver(
        internal_api_target="internal_api_target",
        tls_cert_file="client_cert",
        tls_key_file="client_key",
        cert_collection_file="root_ca_cert",
        internal_api_cert_host="cert_host",
        log_noise_correction_values=True,
    )
    @mock.patch("os.path.exists", return_value=True)
    @mock.patch("job.post_process_report_result_job.PostProcessReportResultJob")
    @mock.patch(
        "job.post_process_report_result_job_executor._get_secure_credentials"
    )
    @mock.patch(
        "job.post_process_report_result_job_executor._create_secure_channel"
    )
    def test_post_process_report_result_with_internal_api_cert_host_success(
        self,
        mock_create_channel,
        mock_get_credentials,
        mock_job_class,
        mock_exists,
    ):
        # Sets up mock objects.
        mock_credentials = mock.MagicMock()
        mock_get_credentials.return_value = mock_credentials
        mock_job_instance = mock.MagicMock()
        mock_job_class.return_value = mock_job_instance
        mock_channel_instance = mock.MagicMock(name="secure_channel_instance")
        mock_create_channel.return_value.__enter__.return_value = (
            mock_channel_instance
        )

        # Calls the main function.
        post_process_report_result_job_executor.main(["test_main"])

        # Verifies the expected behavior.
        mock_exists.assert_has_calls([
            mock.call("client_cert"),
            mock.call("client_key"),
            mock.call("root_ca_cert"),
        ])
        mock_get_credentials.assert_called_once_with(
            "client_key", "client_cert", "root_ca_cert"
        )
        expected_options = [("grpc.ssl_target_name_override", "cert_host")]
        mock_create_channel.assert_called_once_with(
            "internal_api_target", mock_credentials, expected_options
        )

        mock_job_class.assert_called_once_with(
            mock_channel_instance,
            enable_validation=True,
            enable_correction=True,
            log_noise_correction_values=True,
            ami_mrc_exempted_edps=[],
            potential_direct_result_minimum_thresholds=None,
            potential_direct_thresholding_edps=[],
        )
        mock_job_instance.execute.assert_called_once()

    @flagsaver.flagsaver(
        internal_api_target="internal_api_target",
        tls_cert_file="client_cert",
        tls_key_file="client_key",
        cert_collection_file="root_ca_cert",
    )
    @mock.patch("os.path.exists", return_value=True)
    @mock.patch("job.post_process_report_result_job.PostProcessReportResultJob")
    @mock.patch(
        "job.post_process_report_result_job_executor._get_secure_credentials"
    )
    @mock.patch(
        "job.post_process_report_result_job_executor._create_secure_channel"
    )
    def test_post_process_report_result_job_executor_no_internal_api_cert_host_success(
        self,
        mock_create_channel,
        mock_get_credentials,
        mock_job_class,
        mock_exists,
    ):
        # Sets up mock objects.
        mock_credentials = mock.MagicMock()
        mock_get_credentials.return_value = mock_credentials
        mock_job_instance = mock.MagicMock()
        mock_job_class.return_value = mock_job_instance
        mock_channel_instance = mock.MagicMock(name="secure_channel_instance")
        mock_create_channel.return_value.__enter__.return_value = (
            mock_channel_instance
        )

        # Calls the main function.
        post_process_report_result_job_executor.main(["test_main"])

        # Verifies the expected behavior.
        mock_exists.assert_has_calls([
            mock.call("client_cert"),
            mock.call("client_key"),
            mock.call("root_ca_cert"),
        ])
        mock_get_credentials.assert_called_once_with(
            "client_key", "client_cert", "root_ca_cert"
        )
        mock_create_channel.assert_called_once_with(
            "internal_api_target", mock_credentials, []
        )
        mock_job_class.assert_called_once_with(
            mock_channel_instance,
            enable_validation=True,
            enable_correction=True,
            log_noise_correction_values=False,
            ami_mrc_exempted_edps=[],
            potential_direct_result_minimum_thresholds=None,
            potential_direct_thresholding_edps=[],
        )
        mock_job_instance.execute.assert_called_once()

    @flagsaver.flagsaver(
        internal_api_target="internal_api_target",
        tls_cert_file="client_cert",
        tls_key_file="client_key",
        cert_collection_file="root_ca_cert",
        ami_mrc_exempted_edps=[
            "dataProviders/edp1",
            "dataProviders/edp2",
        ],
        potential_direct_result_min_users=100,
        potential_direct_result_min_impressions=1000,
        potential_direct_thresholding_edp=[
            "dataProviders/edp1",
            "dataProviders/edp2",
        ],
    )
    @mock.patch("os.path.exists", return_value=True)
    @mock.patch("job.post_process_report_result_job.PostProcessReportResultJob")
    @mock.patch(
        "job.post_process_report_result_job_executor._get_secure_credentials"
    )
    @mock.patch(
        "job.post_process_report_result_job_executor._create_secure_channel"
    )
    def test_post_process_report_result_job_executor_with_edp_configuration_success(
        self,
        mock_create_channel,
        mock_get_credentials,
        mock_job_class,
        mock_exists,
    ):
        # Sets up mock objects.
        mock_credentials = mock.MagicMock()
        mock_get_credentials.return_value = mock_credentials
        mock_job_instance = mock.MagicMock()
        mock_job_class.return_value = mock_job_instance
        mock_channel_instance = mock.MagicMock(name="secure_channel_instance")
        mock_create_channel.return_value.__enter__.return_value = (
            mock_channel_instance
        )

        # Calls the main function.
        post_process_report_result_job_executor.main(["test_main"])

        # Verifies the expected behavior.
        mock_create_channel.assert_called_once_with(
            "internal_api_target", mock_credentials, []
        )
        mock_job_class.assert_called_once_with(
            mock_channel_instance,
            enable_validation=True,
            enable_correction=True,
            log_noise_correction_values=False,
            ami_mrc_exempted_edps=["dataProviders/edp1", "dataProviders/edp2"],
            potential_direct_result_minimum_thresholds=(
                PotentialDirectResultMinimumThresholds(
                    min_users=100,
                    min_impressions=1000,
                )
            ),
            potential_direct_thresholding_edps=[
                "dataProviders/edp1",
                "dataProviders/edp2",
            ],
        )
        mock_job_instance.execute.assert_called_once()

    @parameterized.named_parameters(
        ("missing_internal_api_target_flag", "internal_api_target"),
        ("missing_tls_cert_file_flag", "tls_cert_file"),
        ("missing_tls_key_file_flag", "tls_key_file"),
        ("missing_cert_collection_file_flag", "cert_collection_file"),
    )
    @flagsaver.flagsaver(
        internal_api_target="internal_api_target",
        tls_cert_file="client_cert",
        tls_key_file="client_key",
        cert_collection_file="root_ca_cert",
    )
    def test_post_process_report_result_job_executor_missing_flag_raises_error(
        self, flag_to_omit
    ):
        flags.FLAGS[flag_to_omit].value = None

        with self.assertRaises(flags.Error):
            post_process_report_result_job_executor.main(["test_program"])

    @parameterized.named_parameters(
        ("missing_tls_cert", "tls_cert_file", "client_cert"),
        ("missing_tls_key", "tls_key_file", "client_key"),
        ("missing_cert_collection", "cert_collection_file", "root_ca_cert"),
    )
    @flagsaver.flagsaver(
        internal_api_target="internal_api_target",
        tls_cert_file="client_cert",
        tls_key_file="client_key",
        cert_collection_file="root_ca_cert",
    )
    @mock.patch("os.path.exists")
    def test_post_process_report_result_job_executor_raises_error_if_cert_not_found(
        self, flag_to_make_missing, missing_file_path, mock_exists
    ):
        mock_exists.side_effect = lambda path: path != missing_file_path
        with self.assertRaises(ValueError):
            post_process_report_result_job_executor.main(["test_program"])

    @parameterized.named_parameters(
        ("missing_prefix", ["edp1"]),
        ("invalid_prefix", ["dataProvider/edp1"]),
        ("too_many_slashes", ["dataProviders/edp1/extra"]),
        ("empty_id", ["dataProviders/"]),
    )
    def test_post_process_report_result_job_executor_invalid_ami_mrc_exempted_edps_raises_error(
        self, invalid_entries
    ):
        with flagsaver.flagsaver():
            with self.assertRaisesRegex(
                flags.IllegalFlagValueError,
                r"--ami_mrc_exempted_edps entries must be of the form"
                r" dataProviders/\{id\}",
            ):
                with flagsaver.flagsaver(ami_mrc_exempted_edps=invalid_entries):
                    pass

    @parameterized.named_parameters(
        ("thresholds_without_edp", 100, 1000, []),
        ("edp_without_thresholds", 0, 0, ["dataProviders/edp1"]),
        ("users_only", 100, 0, ["dataProviders/edp1"]),
        ("impressions_only", 0, 1000, ["dataProviders/edp1"]),
        ("negative_users", -1, 1000, ["dataProviders/edp1"]),
        ("negative_impressions", 100, -1, ["dataProviders/edp1"]),
    )
    def test_invalid_potential_direct_thresholds_raise_error(
        self, min_users, min_impressions, thresholding_edps
    ):
        with flagsaver.flagsaver():
            with self.assertRaisesRegex(
                flags.IllegalFlagValueError,
                "must all be set or all be disabled",
            ):
                with flagsaver.flagsaver(
                    potential_direct_result_min_users=min_users,
                    potential_direct_result_min_impressions=min_impressions,
                    potential_direct_thresholding_edp=thresholding_edps,
                ):
                    pass

    @parameterized.named_parameters(
        ("missing_prefix", ["edp1"]),
        ("invalid_prefix", ["dataProvider/edp1"]),
        ("too_many_slashes", ["dataProviders/edp1/extra"]),
        ("empty_id", ["dataProviders/"]),
    )
    def test_invalid_potential_direct_thresholding_edp_raises_error(
        self, invalid_entries
    ):
        with flagsaver.flagsaver():
            with self.assertRaisesRegex(
                flags.IllegalFlagValueError,
                r"--potential_direct_thresholding_edp entries must be of the"
                r" form dataProviders/\{id\}",
            ):
                with flagsaver.flagsaver(
                    potential_direct_result_min_users=100,
                    potential_direct_result_min_impressions=1000,
                    potential_direct_thresholding_edp=invalid_entries,
                ):
                    pass


if __name__ == "__main__":
    unittest.main()
