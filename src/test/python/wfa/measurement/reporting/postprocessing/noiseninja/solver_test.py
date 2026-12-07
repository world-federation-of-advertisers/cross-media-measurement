# Copyright 2024 The Cross-Media Measurement Authors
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

import time
import unittest
import numpy as np

from threading import Semaphore
from unittest.mock import MagicMock
from unittest.mock import patch

from qpsolvers import Solution
from qpsolvers import solve_problem

from noiseninja import noise_correction_value_logging
from noiseninja.noised_measurements import Measurement
from noiseninja.noised_measurements import OrderedSets
from noiseninja.noised_measurements import SetMeasurementsSpec
from noiseninja import solver as solver_module
from noiseninja.solver import MAX_ATTEMPTS
from noiseninja.solver import Solver
from wfa.measurement.internal.reporting.postprocessing import (
    report_post_processor_result_pb2)

ReportPostProcessorStatus = report_post_processor_result_pb2.ReportPostProcessorStatus
StatusCode = ReportPostProcessorStatus.StatusCode

HIGHS_SOLVER = "highs"
TOLERANCE = 1e-1


class SolverTest(unittest.TestCase):

    def test_sparse_loss_terms_match_dense_quadratic(self):
        solver = Solver.__new__(Solver)
        solver._init_qp(7)
        terms = [
            (np.array([0, 2, -0.5, 0, 0, 3, 0]), -4),
            (np.array([0, 0, 0, 0, 1.5, 0, -2]), 0.75),
            (np.array([0, 0, 1e-50, 0, 0, 0, 0]), 1e-50),
            (np.zeros(7), 10),
        ]
        expected_p = np.zeros((7, 7))
        expected_q = np.zeros((1, 7))
        for coefficients, constant in terms:
            expected_p += np.outer(coefficients, coefficients)
            expected_q[0] += coefficients * constant
            solver._add_loss_term(coefficients, constant)
        np.testing.assert_array_equal(solver.P, expected_p)
        np.testing.assert_array_equal(solver.q, expected_q)

    def test_loss_terms_preserve_nonfinite_input_behavior(self):
        for coefficients, constant in [
            (np.array([0, 1, 0]), np.inf),
            (np.array([0, np.inf, 1]), 2),
            (np.array([0, np.nan, 2]), -1),
        ]:
            with self.subTest(coefficients=coefficients, constant=constant):
                solver = Solver.__new__(Solver)
                solver._init_qp(3)
                with np.errstate(invalid="ignore"):
                    expected_p = np.outer(coefficients, coefficients)
                    expected_q = (coefficients * constant).reshape(1, 3)
                    solver._add_loss_term(coefficients, constant)
                np.testing.assert_array_equal(solver.P, expected_p)
                np.testing.assert_array_equal(solver.q, expected_q)

    def test_targets_preserve_weighted_losses_and_exact_measurements(self):
        spec = SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(50, 2, "first"))
        spec.add_measurement(1, Measurement(100, 4, "repeated"))
        spec.add_measurement(2, Measurement(20, 0, "exact"))
        spec.add_measurement(3, Measurement(10, 1, "third"))
        solver = Solver(spec)
        np.testing.assert_array_equal(solver.P, np.diag([5 / 16, 0, 1]))
        np.testing.assert_array_equal(solver.q, [[-18.75, 0, -10]])
        np.testing.assert_array_equal(solver.A, [[0, 1, 0]])
        np.testing.assert_array_equal(solver.b, [20])

    def test_many_independent_targets_build_the_expected_objective(self):
        count = 512
        spec = SetMeasurementsSpec()
        for i in range(count):
            spec.add_measurement(i, Measurement(i + 10, 2, f"measurement_{i}"))
        # Time construction only, without solving the quadratic program. CPU time
        # excludes unrelated load on shared test hosts. The sparse construction
        # takes milliseconds; ten seconds leaves generous headroom while rejecting
        # the old 512 * 512 * 512 dense objective updates.
        start = time.process_time()
        solver = Solver(spec)
        construction_cpu_seconds = time.process_time() - start
        self.assertLess(construction_cpu_seconds, 10.0)
        np.testing.assert_array_equal(solver.P, np.eye(count) / 4)
        np.testing.assert_array_equal(
            solver.q, -(np.arange(count) + 10).reshape(1, count) / 4)

    @patch("noiseninja.solver.logging.debug")
    def test_base_vector_values_are_logged_only_when_enabled(self, mock_debug):
        spec = SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(918273, 1, "measurement_01"))

        Solver(spec)

        self.assertNotIn("918273", str(mock_debug.call_args_list))
        self.assertIn(
            "Initialized the solver base vector", str(mock_debug.call_args_list)
        )

        mock_debug.reset_mock()
        with noise_correction_value_logging.measurement_value_logging(True):
            Solver(spec)

        self.assertIn("918273", str(mock_debug.call_args_list))

    def test_solve_when_highs_solver_fails_to_converge(self):
        spec = SetMeasurementsSpec()
        spec.add_subset_relation(1, 2)
        spec.add_subset_relation(1, 3)
        spec.add_cover(1, [2, 3])
        spec.add_equal_relation(1, [4])
        spec.add_measurement(1, Measurement(50, 1, "measurement_01"))
        spec.add_measurement(2, Measurement(48, 0, "measurement_02"))
        spec.add_measurement(3, Measurement(1, 1, "measurement_03"))
        spec.add_measurement(4, Measurement(51, 1, "measurement_04"))

        solver = Solver(spec)

        # Stores the original function.
        original_solve = solver._solve

        def side_effect(solver_name):
            if solver_name == HIGHS_SOLVER:
                return Solution(
                    x=None, found=False,
                    problem=solver._problem()), ReportPostProcessorStatus(
                        status_code=StatusCode.SOLUTION_NOT_FOUND)
            else:
                # Call the original function for other solvers.
                return original_solve(solver_name)

        # The mock function executes the method _solve() normally for all solvers
        # other than HIGHS. For the HIGHS solver, it returns a non-solution.
        mock_solve = MagicMock(side_effect=side_effect)
        solver._solve = mock_solve

        # Verifies that the HIGHS solver returns a non-solution.
        highs_solution, report_post_processor_status = solver._solve(
            HIGHS_SOLVER)
        self.assertFalse(highs_solution.found)
        self.assertEqual(report_post_processor_status.status_code,
                         StatusCode.SOLUTION_NOT_FOUND)

        # Due to the fact that HIGHS solver returns a non-solution, the back-up
        # solver (OSQP) will be called.
        solution, report_post_processor_status = solver.solve_and_translate()

        self.assertEqual(report_post_processor_status.status_code,
                         StatusCode.SOLUTION_FOUND_WITH_OSQP)
        self.assertLess(
            max(report_post_processor_status.primal_equality_residual,
                report_post_processor_status.primal_inequality_residual),
            TOLERANCE)

        # Verifies that a valid solution is obtained.
        self.assertAlmostEqual(solution[1], 50.000, places=2, msg=solution)
        self.assertAlmostEqual(solution[2], 48.000, places=2, msg=solution)
        self.assertAlmostEqual(solution[3], 2.000, places=2, msg=solution)
        self.assertAlmostEqual(solution[1],
                               solution[4],
                               places=2,
                               msg=solution)

    def test_solve_uses_accurate_fallback_after_highs_exhausts_budget(self):
        spec = SetMeasurementsSpec()
        spec.add_equal_relation(1, [2, 3])
        spec.add_measurement(1, Measurement(1000000, 1, "total"))
        spec.add_measurement(2, Measurement(800000, 1, "first"))
        spec.add_measurement(3, Measurement(300000, 1, "second"))
        solver = Solver(spec)
        now = [0.0]
        attempts = []

        def bounded_backend(problem, solver, **options):
            attempts.append(solver)
            if solver == HIGHS_SOLVER:
                now[0] += options["time_limit"]
                return Solution(problem=problem, found=False)
            return solve_problem(problem, solver=solver, **options)

        with patch("noiseninja.solver.monotonic", side_effect=lambda: now[0]), (
            patch("noiseninja.solver.solve_problem", side_effect=bounded_backend)
        ):
            values, status = solver.solve_and_translate()

        self.assertEqual(attempts, ["highs", "osqp"])
        self.assertEqual(status.status_code, StatusCode.SOLUTION_FOUND_WITH_OSQP)
        self.assertLess(status.primal_equality_residual, TOLERANCE)
        self.assertLess(status.primal_inequality_residual, TOLERANCE)
        self.assertAlmostEqual(values[1], values[2] + values[3], places=2)
        self.assertTrue(all(value >= -TOLERANCE for value in values.values()))

    def test_solve_raises_retryable_timeout_when_both_backends_exhaust_budget(self):
        spec = SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(10, 1, "measurement"))
        now = [0.0]
        attempts = []

        def bounded_backend(problem, solver, **options):
            attempts.append(solver)
            now[0] += options["time_limit"]
            return Solution(problem=problem, found=False)

        with patch("noiseninja.solver.monotonic", side_effect=lambda: now[0]), (
            patch("noiseninja.solver.solve_problem", side_effect=bounded_backend)
        ):
            with self.assertRaises(solver_module.SolverTimeLimitError):
                Solver(spec).solve_and_translate()

        self.assertEqual(attempts, ["highs", "osqp"])

    def test_solve_uses_accurate_osqp_after_partial_highs_solution(self):
        spec = SetMeasurementsSpec()
        spec.add_equal_relation(1, [2])
        spec.add_measurement(1, Measurement(10, 1, "first"))
        spec.add_measurement(2, Measurement(30, 1, "second"))
        solver = Solver(spec)
        attempts = []

        def backend(problem, solver, **options):
            attempts.append(solver)
            if solver == HIGHS_SOLVER:
                # Positive values, but the equality residual is above tolerance.
                return Solution(problem=problem, found=True, x=np.array([10, 30]))
            return solve_problem(problem, solver=solver, **options)

        with patch("noiseninja.solver.solve_problem", side_effect=backend):
            values, status = solver.solve_and_translate()

        self.assertEqual(attempts, ["highs"] * MAX_ATTEMPTS + ["osqp"])
        self.assertEqual(status.status_code, StatusCode.SOLUTION_FOUND_WITH_OSQP)
        self.assertLess(status.primal_equality_residual, TOLERANCE)
        self.assertAlmostEqual(values[1], values[2], places=2)

    def test_timeout_with_partial_solution_still_requires_retry(self):
        spec = SetMeasurementsSpec()
        spec.add_equal_relation(1, [2])
        spec.add_measurement(1, Measurement(10, 1, "first"))
        spec.add_measurement(2, Measurement(30, 1, "second"))
        now = [0.0]

        def backend(problem, solver, **options):
            now[0] += options["time_limit"]
            return Solution(problem=problem, found=True, x=np.array([10, 30]))

        with patch("noiseninja.solver.monotonic", side_effect=lambda: now[0]), (
            patch("noiseninja.solver.solve_problem", side_effect=backend)
        ):
            with self.assertRaises(solver_module.SolverTimeLimitError):
                Solver(spec).solve()

    def test_solution_at_time_limit_is_accepted(self):
        spec = SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(10, 1, "measurement"))
        now = [0.0]

        def backend(problem, solver, **options):
            result = solve_problem(problem, solver=solver, **options)
            now[0] += options["time_limit"]
            return result

        with patch("noiseninja.solver.monotonic", side_effect=lambda: now[0]), (
            patch("noiseninja.solver.solve_problem", side_effect=backend)
        ):
            values, status = Solver(spec).solve_and_translate()

        self.assertEqual(status.status_code, StatusCode.SOLUTION_FOUND_WITH_HIGHS)
        self.assertAlmostEqual(values[1], 10.0, places=2)

    def test_timeout_then_unsuccessful_fallback_remains_retryable(self):
        spec = SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(10, 1, "measurement"))
        now = [0.0]

        def backend(problem, solver, **options):
            if solver == HIGHS_SOLVER:
                now[0] += options["time_limit"]
            return Solution(problem=problem, found=False)

        with patch("noiseninja.solver.monotonic", side_effect=lambda: now[0]), (
            patch("noiseninja.solver.solve_problem", side_effect=backend)
        ):
            with self.assertRaises(solver_module.SolverTimeLimitError):
                Solver(spec).solve()

    def test_solve_shares_backend_budget_across_attempts(self):
        spec = SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(10, 1, "measurement"))
        now = [0.0]
        budgets = []

        def bounded_backend(problem, solver, **options):
            if solver != HIGHS_SOLVER:
                return solve_problem(problem, solver=solver, **options)
            budgets.append(options["time_limit"])
            now[0] += min(10.0, options["time_limit"])
            return Solution(problem=problem, found=False)

        with patch("noiseninja.solver.monotonic", side_effect=lambda: now[0]), (
            patch("noiseninja.solver.solve_problem", side_effect=bounded_backend)
        ):
            values, status = Solver(spec).solve_and_translate()

        self.assertEqual(budgets, [60.0, 50.0, 40.0, 30.0, 20.0, 10.0])
        self.assertEqual(status.status_code, StatusCode.SOLUTION_FOUND_WITH_OSQP)
        self.assertAlmostEqual(values[1], 10.0, places=2)

    def test_configured_budget_reaches_both_backends_and_resets(self):
        spec = SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(10, 1, "measurement"))
        now = [0.0]
        budgets = []

        def backend(problem, solver, **options):
            budgets.append(options["time_limit"])
            now[0] += options["time_limit"]
            return Solution(problem=problem, found=False)

        with patch("noiseninja.solver.monotonic", side_effect=lambda: now[0]), (
            patch("noiseninja.solver.solve_problem", side_effect=backend)
        ):
            with solver_module.solver_time_limit(2.5):
                with self.assertRaises(solver_module.SolverTimeLimitError):
                    Solver(spec).solve()
            with self.assertRaises(solver_module.SolverTimeLimitError):
                Solver(spec).solve()

        self.assertEqual(budgets, [2.5, 2.5, 60.0, 60.0])

    def test_zero_disables_backend_and_queue_time_limits(self):
        spec = SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(10, 1, "measurement"))
        semaphore = MagicMock()
        options_seen = []

        def backend(problem, solver, **options):
            options_seen.append(options)
            return Solution(problem=problem, found=False)

        with solver_module.solver_time_limit(0), (
            patch("noiseninja.solver.SEMAPHORE", semaphore)
        ), patch("noiseninja.solver.monotonic", side_effect=AssertionError), (
            patch("noiseninja.solver.solve_problem", side_effect=backend)
        ):
            _, status = Solver(spec).solve()

        self.assertEqual(len(options_seen), 2 * MAX_ATTEMPTS)
        self.assertTrue(all("time_limit" not in options for options in options_seen))
        self.assertTrue(all(call.args == () and call.kwargs == {}
                            for call in semaphore.acquire.call_args_list))
        self.assertEqual(semaphore.release.call_count, 2 * MAX_ATTEMPTS)
        self.assertEqual(status.status_code, StatusCode.SOLUTION_NOT_FOUND)

    def test_time_budget_restores_after_nested_exception(self):
        with solver_module.solver_time_limit(5):
            with self.assertRaises(RuntimeError):
                with solver_module.solver_time_limit(0):
                    raise RuntimeError("test")
            self.assertEqual(solver_module._SOLVER_TIME_LIMIT_SECONDS.get(), 5)
        self.assertEqual(solver_module._SOLVER_TIME_LIMIT_SECONDS.get(), 60)

    def test_invalid_time_budgets_are_rejected(self):
        for value in (-1, float("inf"), float("-inf"), float("nan")):
            with self.subTest(value=value), self.assertRaises(ValueError):
                with solver_module.solver_time_limit(value):
                    self.fail("Invalid budget was accepted.")

    def test_solve_releases_backend_access_after_exception(self):
        spec = SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(10, 1, "measurement"))
        semaphore = Semaphore()
        with patch("noiseninja.solver.SEMAPHORE", semaphore):
            with patch("noiseninja.solver.solve_problem", side_effect=ValueError):
                with self.assertRaises(ValueError):
                    Solver(spec).solve()
            # Check without waiting so a leaked slot fails immediately.
            self.assertTrue(semaphore.acquire(blocking=False))
            semaphore.release()
            values, status = Solver(spec).solve_and_translate()

        self.assertEqual(status.status_code, StatusCode.SOLUTION_FOUND_WITH_HIGHS)
        self.assertAlmostEqual(values[1], 10.0, places=2)

    def test_solve_same_sigma_one_constraint(self):
        spec = SetMeasurementsSpec()
        spec.add_subset_relation(1, 2)
        spec.add_subset_relation(1, 3)
        spec.add_cover(1, [2, 3])
        spec.add_equal_relation(1, [2, 4])
        spec.add_weighted_sum_upperbound_relation(
            5, [[1, 1.0], [2, 2.0], [3, 3.0]])

        spec.add_measurement(1, Measurement(50, 1, "measurement_01"))
        spec.add_measurement(2, Measurement(48, 0, "measurement_02"))
        spec.add_measurement(3, Measurement(1, 1, "measurement_03"))
        spec.add_measurement(4, Measurement(51, 1, "measurement_04"))
        spec.add_measurement(5, Measurement(51, 1, "measurement_05"))

        solution, report_post_processor_status = Solver(
            spec).solve_and_translate()

        self.assertIn(report_post_processor_status.status_code, [
            StatusCode.SOLUTION_FOUND_WITH_HIGHS,
            StatusCode.SOLUTION_FOUND_WITH_OSQP
        ])
        self.assertLess(
            max(report_post_processor_status.primal_equality_residual,
                report_post_processor_status.primal_inequality_residual),
            TOLERANCE)

        # Verifies tha all constraints are met.
        self.assertAlmostEqual(solution[1], 48.000, places=3, msg=solution)
        self.assertAlmostEqual(solution[2], 48.000, places=3, msg=solution)
        self.assertAlmostEqual(solution[3], 0.000, places=3, msg=solution)
        self.assertAlmostEqual(solution[1],
                               solution[2] + solution[4],
                               places=3,
                               msg=solution)
        self.assertGreaterEqual(
            solution[5], solution[1] + 2 * solution[2] + 3 * solution[3])

    def test_solve_with_different_sigma_one_constraint(self):
        spec = SetMeasurementsSpec()
        spec.add_subset_relation(1, 2)
        spec.add_subset_relation(1, 3)
        spec.add_cover(1, [2, 3])
        spec.add_equal_relation(1, [2, 4])
        spec.add_weighted_sum_upperbound_relation(
            5, [[1, 1.0], [2, 2.0], [3, 3.0]])

        spec.add_measurement(1, Measurement(50, 1, "measurement_01"))
        spec.add_measurement(2, Measurement(48, 0, "measurement_02"))
        spec.add_measurement(3, Measurement(1, 1e-6, "measurement_03"))
        spec.add_measurement(4, Measurement(51, 1, "measurement_04"))
        spec.add_measurement(5, Measurement(51, 1, "measurement_05"))

        solution, report_post_processor_status = Solver(
            spec).solve_and_translate()

        self.assertIn(report_post_processor_status.status_code, [
            StatusCode.SOLUTION_FOUND_WITH_HIGHS,
            StatusCode.SOLUTION_FOUND_WITH_OSQP
        ])

        self.assertLess(
            max(report_post_processor_status.primal_equality_residual,
                report_post_processor_status.primal_inequality_residual),
            TOLERANCE)

        # Verifies tha all constraints are met.
        self.assertAlmostEqual(solution[1], 48, msg=solution)
        self.assertAlmostEqual(solution[2], 48, msg=solution)
        # set 3 has very small sigma, therefore should not change much.
        self.assertAlmostEqual(solution[3], 1, places=4, msg=solution)
        self.assertAlmostEqual(solution[1],
                               solution[2] + solution[4],
                               places=3,
                               msg=solution)
        self.assertGreaterEqual(
            solution[5], solution[1] + 2 * solution[2] + 3 * solution[3])

    def test_solve_solution_does_not_have_negative_values(self):
        spec = SetMeasurementsSpec()
        spec.add_subset_relation(1, 2)
        spec.add_subset_relation(1, 3)
        spec.add_cover(1, [2, 3])
        spec.add_equal_relation(1, [4])

        # The measurement values are set to meet the above constraints.
        spec.add_measurement(1, Measurement(-1, 1, "measurement_01"))
        spec.add_measurement(2, Measurement(-1, 1, "measurement_02"))
        spec.add_measurement(3, Measurement(-1, 1, "measurement_03"))
        spec.add_measurement(4, Measurement(-1, 1, "measurement_04"))

        solution, report_post_processor_status = Solver(
            spec).solve_and_translate()

        self.assertIn(report_post_processor_status.status_code, [
            StatusCode.SOLUTION_FOUND_WITH_HIGHS,
            StatusCode.SOLUTION_FOUND_WITH_OSQP
        ])

        self.assertLess(
            max(report_post_processor_status.primal_equality_residual,
                report_post_processor_status.primal_inequality_residual),
            TOLERANCE)

        # Verifies that the solutions are greater than or equal to 0 due to the
        # lower bound constraints.
        self.assertGreaterEqual(solution[1], 0.0)
        self.assertGreaterEqual(solution[2], 0.0)
        self.assertGreaterEqual(solution[3], 0.0)
        self.assertGreaterEqual(solution[4], 0.0)

    def test_solve_enforces_ordered_sets_relation(self):
        spec = SetMeasurementsSpec()
        spec.add_ordered_sets_relation(OrderedSets({1, 2, 3}, {3, 4, 5}))
        spec.add_measurement(1, Measurement(10, 1, "larger_set_01"))
        spec.add_measurement(2, Measurement(10, 1, "larger_set_02"))
        spec.add_measurement(3, Measurement(100, 1, "shared_set"))
        spec.add_measurement(4, Measurement(20, 1, "smaller_set_01"))
        spec.add_measurement(5, Measurement(20, 1, "smaller_set_02"))

        solution, report_post_processor_status = Solver(
            spec).solve_and_translate()

        self.assertIn(report_post_processor_status.status_code, [
            StatusCode.SOLUTION_FOUND_WITH_HIGHS,
            StatusCode.SOLUTION_FOUND_WITH_OSQP
        ])
        self.assertLess(
            max(report_post_processor_status.primal_equality_residual,
                report_post_processor_status.primal_inequality_residual),
            TOLERANCE)
        self.assertGreaterEqual(
            solution[1] + solution[2] + solution[3],
            solution[3] + solution[4] + solution[5] - TOLERANCE)
        # The shared measurement cancels from the ordered-sets constraint.
        self.assertAlmostEqual(solution[3], 100, places=2)

    def test_solver_rejects_empty_ordered_set(self):
        spec = SetMeasurementsSpec()
        spec.add_ordered_sets_relation(OrderedSets(set(), {1}))
        spec.add_measurement(1, Measurement(10, 1, "measurement"))

        with self.assertRaisesRegex(
            ValueError, "empty larger set or empty smaller set"):
            Solver(spec)

    def test_solver_rejects_ordered_sets_of_different_lengths(self):
        spec = SetMeasurementsSpec()
        spec.add_ordered_sets_relation(OrderedSets({1}, {2, 3}))
        spec.add_measurement(1, Measurement(10, 1, "measurement_01"))
        spec.add_measurement(2, Measurement(20, 1, "measurement_02"))
        spec.add_measurement(3, Measurement(30, 1, "measurement_03"))

        with self.assertRaisesRegex(
            ValueError, "sets of different length"):
            Solver(spec)

    def test_solve_retains_partial_solution_with_smallest_residual(self):
        spec = SetMeasurementsSpec()
        spec.add_measurement(1, Measurement(10, 1, "measurement"))
        solver = Solver(spec)

        worse_solution = MagicMock()
        worse_solution.found = True
        worse_solution.x = np.array([1.0])
        worse_solution.primal_residual.return_value = 0.5
        best_solution = MagicMock()
        best_solution.found = True
        best_solution.x = np.array([2.0])
        best_solution.primal_residual.return_value = 0.2
        later_worse_solution = MagicMock()
        later_worse_solution.found = True
        later_worse_solution.x = np.array([3.0])
        later_worse_solution.primal_residual.return_value = 0.4
        solver._solve_with_initial_value = MagicMock(side_effect=[
            worse_solution,
            best_solution,
        ] + [later_worse_solution] * (MAX_ATTEMPTS - 2))

        solution, report_post_processor_status = solver._solve(HIGHS_SOLVER)

        self.assertIs(solution, best_solution)
        self.assertEqual(
            report_post_processor_status.status_code,
            StatusCode.PARTIAL_SOLUTION_FOUND_WITH_HIGHS)

    def test_solve_fails_when_solution_has_negative_results(self):
        spec = SetMeasurementsSpec()
        # x1 = x2 + x3
        spec.add_equal_relation(1, [2, 3])
        spec.add_measurement(1, Measurement(10, 1, "measurement_01"))
        spec.add_measurement(2, Measurement(20, 1, "measurement_02"))
        spec.add_measurement(3, Measurement(0, 1, "measurement_03"))

        solver = Solver(spec)

        # Verifies that a real solution can be found without mocking and the
        # solution is valid.
        real_solution, real_status = solver.solve_and_translate()
        self.assertIn(real_status.status_code, [
            StatusCode.SOLUTION_FOUND_WITH_HIGHS,
            StatusCode.SOLUTION_FOUND_WITH_OSQP,
            StatusCode.PARTIAL_SOLUTION_FOUND_WITH_HIGHS,
            StatusCode.PARTIAL_SOLUTION_FOUND_WITH_OSQP
        ])
        self.assertTrue(real_solution)
        self.assertTrue(all(value >= 0 for value in real_solution.values()))

        # Mocks the internal _solve_with_initial_value to return a solution with
        # negative values to simulate the case where the QP solver found a solution
        # that violates the non-negativity constraint.
        mock_solution_with_negatives = Solution(x=np.array([10.0, 20.0, -0.11]),
                                                found=True,
                                                problem=solver._problem())
        solver._solve_with_initial_value = MagicMock(
            return_value=mock_solution_with_negatives)

        solution, report_post_processor_status = solver.solve_and_translate()

        self.assertEqual(report_post_processor_status.status_code,
                         StatusCode.SOLUTION_NOT_FOUND)
        self.assertFalse(solution)

    def test_solve_accepts_solution_that_has_small_negative_results(self):
        spec = SetMeasurementsSpec()
        # x1 = x2 + x3
        spec.add_equal_relation(1, [2, 3])
        spec.add_measurement(1, Measurement(10, 1, "measurement_01"))
        spec.add_measurement(2, Measurement(20, 1, "measurement_02"))
        spec.add_measurement(3, Measurement(0, 1, "measurement_03"))

        solver = Solver(spec)

        # Mocks the internal _solve_with_initial_value to return a solution with
        # small negative values that is greater than the tolerance of -1e-1.
        mock_solution_with_negatives = Solution(x=np.array([10.0, 20.0, -0.09]),
                                                found=True,
                                                problem=solver._problem())
        solver._solve_with_initial_value = MagicMock(
            return_value=mock_solution_with_negatives)

        solution, report_post_processor_status = solver.solve_and_translate()

        self.assertEqual(report_post_processor_status.status_code,
                         StatusCode.PARTIAL_SOLUTION_FOUND_WITH_HIGHS)

        self.assertGreaterEqual(solution[1], 10.0)
        self.assertGreaterEqual(solution[2], 20.0)
        self.assertGreaterEqual(solution[3], -0.09)

if __name__ == "__main__":
    unittest.main()
