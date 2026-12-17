# Copyright 2026 The Cross-Media Measurement Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Regressions for ordinary and opt-in maintenance rollouts."""

import ast
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
import textwrap
import unittest

WORKFLOW = (
    Path(__file__).resolve().parents[5] / ".github/workflows/update-cmms.yml"
)
SOURCE = WORKFLOW.read_text()
# These helpers read only job-level fields and the boolean expressions under test.
# They deliberately do not implement a general YAML or Actions expression parser.
JOBS = dict(
    re.findall(
        r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:|\Z)",
        SOURCE.split("\njobs:\n")[1],
        re.M | re.S,
    )
)
MAINTENANCE = (
    "update-secure-computation-dlq-paused",
    "terraform-quiesced",
    "wait-for-tee-consumers-to-stop",
)


def field(job, name):
    match = re.search(rf"^    {name}: (.*(?:\n      .*\S)*)", JOBS[job], re.M)
    if not match:
        return ""
    value = match.group(1).replace(">-", "").replace("\n", " ").strip()
    return value.removeprefix("${{").removesuffix("}}").strip()


def dependencies(job):
    return re.findall(r"[\w-]+", field(job, "needs"))


def ancestors(job):
    parents = dependencies(job)
    return set(parents).union(*(ancestors(parent) for parent in parents))


def enabled(
    job,
    apply=True,
    drain=False,
    results=None,
    paused_at="",
    cancelled=False,
    run_tests=True,
    environment="dev",
):
    results = results or {}
    expression = field(job, "if")
    if not expression:
        return not cancelled and all(
            results.get(key, "success") == "success" for key in ancestors(job)
        )
    # Actions also considers skipped ancestors in its implicit success() guard.
    if not re.search(r"\b(cancelled|always)\(", expression):
        if cancelled or any(
            results.get(key, "success") != "success" for key in ancestors(job)
        ):
            return False
    expression = expression.replace("always()", "True").replace(
        "cancelled()", repr(cancelled)
    )
    expression = expression.replace("inputs.apply", repr(apply)).replace(
        "inputs.drain-workers", repr(drain)
    )
    expression = expression.replace(
        "needs.prepare-rollout.outputs.paused-at", repr(paused_at)
    )
    expression = expression.replace(
        "inputs.run-tests", repr(run_tests)
    ).replace("inputs.environment", repr(environment))
    expression = re.sub(
        r"needs\.([\w-]+)\.result",
        lambda m: repr(results.get(m[1], "success")),
        expression,
    )
    return evaluate(expression)


def evaluate(expression):
    expression = (
        re.sub(r"!(?!=)", " not ", expression)
        .replace("&&", " and ")
        .replace("||", " or ")
    )
    tree = ast.parse(expression.strip(), mode="eval")
    allowed = (
        ast.Expression,
        ast.BoolOp,
        ast.UnaryOp,
        ast.Compare,
        ast.Constant,
        ast.And,
        ast.Or,
        ast.Not,
        ast.Eq,
        ast.NotEq,
    )
    assert all(isinstance(node, allowed) for node in ast.walk(tree)), expression
    return eval(
        compile(tree, "<workflow condition>", "eval"), {"__builtins__": {}}
    )


def workflow_steps(workflow, job):
    # yq is provided by the Ubuntu runner used for the workflow helper tests.
    return json.loads(
        subprocess.check_output(
            ["yq", "-o=json", f".jobs[{json.dumps(job)}].steps", str(workflow)],
            text=True,
        )
    )


NORMAL_JOBS = (
    "update-kingdom",
    "update-population-fulfiller",
    "update-secure-computation",
    "update-edp-aggregator-service",
    "terraform",
    "update-aggregator-duchy",
    "update-worker1-duchy",
    "update-worker2-duchy",
    "update-simulators",
    "update-reporting-v2",
    "prepare-high-overlap-dataset",
    "run-tests",
    "run-edpa-cloud-test",
    "run-edpa-reporting-integration-test",
    "run-dashboard-isolation-test",
    "run-dashboard-compliance-check",
    "run-event-group-sync-scale-test",
)


class UpdateCmmsMaintenanceTest(unittest.TestCase):

    def test_kingdom_prerequisites_apply_only_before_normal_rollouts(self):
        job = "prepare-kingdom-prerequisites"
        self.assertIn(job, dependencies("update-kingdom"))
        self.assertIn("kingdom-prerequisites-only: true", JOBS[job])
        self.assertIn("prepare-rollout", dependencies(job))
        for apply in (False, True):
            for drain in (False, True):
                with self.subTest(apply=apply, drain=drain):
                    self.assertEqual(
                        enabled(job, apply=apply, drain=drain),
                        apply and not drain,
                    )

    def test_skipped_prerequisite_apply_does_not_skip_preview_or_maintenance(
        self,
    ):
        for apply, drain in ((False, False), (False, True), (True, True)):
            results = {"prepare-kingdom-prerequisites": "skipped"}
            if not apply:
                results.update({job: "skipped" for job in MAINTENANCE})
            for job in NORMAL_JOBS:
                with self.subTest(apply=apply, drain=drain, job=job):
                    self.assertTrue(
                        enabled(
                            job,
                            apply=apply,
                            drain=drain,
                            results=results,
                            environment="qa",
                        )
                    )

    def test_terraform_prerequisites_select_targets_and_skip_worker_outputs(
        self,
    ):
        workflow = WORKFLOW.with_name("terraform-cmms-v2.yml")
        steps = workflow_steps(workflow, "terraform")
        plan = next(step for step in steps if step.get("name") == "terraform plan")
        args = plan["env"]["TF_CLI_ARGS_plan"]
        outputs = next(
            step for step in steps if step.get("name") == "Read WorkItem TEE MIG names"
        )
        condition = outputs["if"].removeprefix(chr(36) + "{{").removesuffix("}}")
        targets = [
            "-target=module.kingdom_default_node_pool",
            "-target=module.kingdom.google_spanner_database_iam_member.kingdom_schema_reader",
        ]
        provider_addresses = [
            'module.edp_aggregator.time_static.edpa_fetcher_provider_enabled["dataProviders/alfa"]',
            'module.edp_aggregator.time_static.edpa_fetcher_provider_enabled["dataProviders/bravo"]',
        ]
        replace_clocks = " ".join(
            f"-replace={shlex.quote(address)}" for address in provider_addresses
        )
        for prerequisites_only, clock_flags, expected in (
            (True, "", targets),
            (False, "", []),
            (
                False,
                replace_clocks,
                [f"-replace={address}" for address in provider_addresses],
            ),
        ):
            with self.subTest(
                prerequisites_only=prerequisites_only,
                fetcher_resuming=bool(clock_flags),
            ):
                # Actions evaluates each interpolation independently. An output
                # is empty when the Fetcher step has no replacements to request.
                def expand(match):
                    expression = match[1].replace(
                        "inputs.kingdom-prerequisites-only", repr(prerequisites_only)
                    ).replace(
                        "steps.fetcher-resume.outputs.replace-clocks", repr(clock_flags)
                    )
                    return evaluate(expression)

                selected = re.sub(r"\$\{\{(.*?)\}\}", expand, args)
                self.assertEqual(shlex.split(selected), expected)
                for apply in (False, True):
                    selected = condition.replace(
                        "inputs.kingdom-prerequisites-only",
                        repr(prerequisites_only),
                    ).replace("inputs.apply", repr(apply))
                    self.assertEqual(
                        evaluate(selected), apply and not prerequisites_only
                    )

    def test_skipped_maintenance_does_not_skip_downstream_rollout_or_tests(
        self,
    ):
        results = {job: "skipped" for job in MAINTENANCE}
        for apply in (True, False):
            for job in NORMAL_JOBS:
                with self.subTest(apply=apply, job=job):
                    self.assertTrue(
                        enabled(
                            job, apply=apply, results=results, environment="qa"
                        )
                    )
        self.assertFalse(
            enabled(
                "run-event-group-sync-scale-test",
                results=results,
                environment="dev",
            )
        )

    def test_downstream_jobs_require_every_direct_prerequisite(self):
        for job in NORMAL_JOBS:
            for prerequisite in dependencies(job):
                if job == "update-kingdom" and prerequisite in MAINTENANCE:
                    continue
                for result in ("failure", "cancelled", "skipped"):
                    with self.subTest(
                        job=job, prerequisite=prerequisite, result=result
                    ):
                        results = {job: "skipped" for job in MAINTENANCE}
                        results[prerequisite] = result
                        self.assertFalse(
                            enabled(job, results=results, environment="qa")
                        )

    def test_cancellation_blocks_all_downstream_jobs(self):
        for job in NORMAL_JOBS:
            with self.subTest(job=job):
                self.assertFalse(enabled(job, cancelled=True, environment="qa"))

    def test_tests_can_be_disabled_without_disabling_deployment(self):
        results = {job: "skipped" for job in MAINTENANCE}
        for job in NORMAL_JOBS:
            with self.subTest(job=job):
                is_test_job = (
                    job.startswith("run-")
                    or job == "prepare-high-overlap-dataset"
                )
                self.assertEqual(
                    enabled(
                        job, results=results, environment="qa", run_tests=False
                    ),
                    not is_test_job,
                )

    def test_maintenance_defaults_off_for_both_entry_points(self):
        self.assertEqual(
            len(
                re.findall(
                    r"^      drain-workers:\n        description: .*\n       "
                    r" type: boolean\n        default: false$",
                    SOURCE,
                    re.M,
                )
            ),
            2,
        )

    def test_normal_and_plan_updates_skip_maintenance(self):
        for apply, drain in ((True, False), (False, False), (False, True)):
            with self.subTest(apply=apply, drain=drain):
                for job in MAINTENANCE:
                    self.assertFalse(enabled(job, apply=apply, drain=drain))
                self.assertTrue(
                    enabled(
                        "update-kingdom",
                        apply=apply,
                        drain=drain,
                        results={MAINTENANCE[-1]: "skipped"},
                    )
                )

    def run_kingdom_rollout(self, deployments, failed_deployment=""):
        kingdom = WORKFLOW.with_name("configure-kingdom.yml").read_text()
        match = re.search(
            r"- name: Wait for rollout\n        if: .*\n        run: \|\n"
            r"((?:          .*\n)+)",
            kingdom,
        )
        self.assertIsNotNone(match)
        script = textwrap.dedent(match[1])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            kubectl = root / "kubectl"
            kubectl.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                'with open(os.environ["KUBECTL_LOG"], "a") as stream:\n'
                '    stream.write(json.dumps(sys.argv[1:]) + "\\n")\n'
                'if sys.argv[1:3] == ["get", "deployments"]:\n'
                '    print(os.environ["FAKE_DEPLOYMENTS"])\n'
                'elif sys.argv[1:3] == ["rollout", "status"]:\n'
                '    if sys.argv[3] == os.environ["FAKE_FAILED_DEPLOYMENT"]:\n'
                "        sys.exit(1)\n"
                "else:\n"
                "    sys.exit(2)\n"
            )
            kubectl.chmod(0o755)
            log = root / "kubectl.log"
            result = subprocess.run(
                [
                    "bash",
                    "--noprofile",
                    "--norc",
                    "-e",
                    "-o",
                    "pipefail",
                    "-c",
                    script,
                ],
                env={
                    **os.environ,
                    "PATH": str(root) + os.pathsep + os.environ["PATH"],
                    "KUBECTL_LOG": str(log),
                    "FAKE_DEPLOYMENTS": "\n".join(deployments),
                    "FAKE_FAILED_DEPLOYMENT": failed_deployment,
                },
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            calls = [json.loads(line) for line in log.read_text().splitlines()]
        return result, [
            call for call in calls if call[:2] == ["rollout", "status"]
        ]

    def test_kingdom_rollout_allows_longer_migrations_only_for_data_server(
        self,
    ):
        # Match the resource name regardless of kubectl's resource-type spelling.
        for prefix in ("deployment.apps/", "deployment/"):
            with self.subTest(prefix=prefix):
                deployments = [
                    prefix + "v2alpha-public-api-server-deployment",
                    prefix + "gcp-kingdom-data-server-deployment",
                    prefix + "system-api-server-deployment",
                ]
                result, calls = self.run_kingdom_rollout(deployments)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(
                    calls,
                    [
                        [
                            "rollout",
                            "status",
                            deployments[0],
                            "--namespace=default",
                            "--timeout=5m",
                        ],
                        [
                            "rollout",
                            "status",
                            deployments[1],
                            "--namespace=default",
                            "--timeout=30m",
                        ],
                        [
                            "rollout",
                            "status",
                            deployments[2],
                            "--namespace=default",
                            "--timeout=5m",
                        ],
                    ],
                )

    def test_kingdom_rollout_stops_when_migration_or_api_rollout_fails(self):
        deployments = [
            "deployment.apps/gcp-kingdom-data-server-deployment",
            "deployment.apps/v2alpha-public-api-server-deployment",
            "deployment.apps/system-api-server-deployment",
        ]
        for index in (0, 1):
            with self.subTest(failed_deployment=deployments[index]):
                result, calls = self.run_kingdom_rollout(
                    deployments, deployments[index]
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(
                    [call[2] for call in calls], deployments[: index + 1]
                )

    def test_kingdom_rollout_fails_when_no_deployments_exist(self):
        result, calls = self.run_kingdom_rollout([])
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, [])

    def test_normal_rollout_keeps_api_and_terraform_path(self):
        for job in (
            "update-secure-computation",
            "update-edp-aggregator-service",
            "terraform",
        ):
            self.assertFalse(set(dependencies(job)) & set(MAINTENANCE))
            self.assertTrue(enabled(job))
        self.assertIn(
            "update-kingdom", dependencies("update-secure-computation")
        )
        self.assertIn(
            "update-secure-computation",
            dependencies("update-edp-aggregator-service"),
        )
        self.assertIn(
            "update-edp-aggregator-service", dependencies("terraform")
        )
        self.assertIn("      tee-consumers-enabled: true", JOBS["terraform"])
        self.assertIn(
            "      requisition-fetcher-enabled: true", JOBS["terraform"]
        )

    def test_maintenance_runs_in_order(self):
        for job in MAINTENANCE:
            self.assertTrue(enabled(job, drain=True))
        self.assertIn("prepare-rollout", dependencies(MAINTENANCE[0]))
        self.assertIn(MAINTENANCE[0], dependencies(MAINTENANCE[1]))
        self.assertIn(MAINTENANCE[1], dependencies(MAINTENANCE[2]))
        self.assertIn(MAINTENANCE[2], dependencies("update-kingdom"))
        self.assertTrue(enabled("update-kingdom", drain=True))
        self.assertIn(
            "      tee-consumers-enabled: false", JOBS[MAINTENANCE[1]]
        )
        self.assertIn(
            "      requisition-fetcher-enabled: false", JOBS[MAINTENANCE[1]]
        )

    def test_failed_preflight_blocks_both_rollout_modes(self):
        for drain in (False, True):
            for prerequisite in (
                "publish-images",
                "validate-direct-dispatch-config",
                "prepare-rollout",
            ):
                for result in ("failure", "cancelled", "skipped"):
                    with self.subTest(
                        drain=drain, prerequisite=prerequisite, result=result
                    ):
                        self.assertFalse(
                            enabled(
                                "update-kingdom",
                                drain=drain,
                                results={prerequisite: result},
                            )
                        )

    def test_failed_maintenance_blocks_kingdom_and_activation(self):
        for result in ("failure", "cancelled", "skipped"):
            self.assertFalse(
                enabled(
                    "update-kingdom",
                    drain=True,
                    results={MAINTENANCE[-1]: result},
                )
            )
        for job, dependency in (
            (MAINTENANCE[1], MAINTENANCE[0]),
            (MAINTENANCE[2], MAINTENANCE[1]),
            ("terraform", "update-edp-aggregator-service"),
        ):
            self.assertFalse(
                enabled(job, drain=True, results={dependency: "failure"})
            )

    def test_cancellation_blocks_kingdom(self):
        for drain in (False, True):
            self.assertFalse(
                enabled("update-kingdom", drain=drain, cancelled=True)
            )

    def test_readiness_check_remains_required_and_pause_is_opt_in(self):
        prepare = JOBS["prepare-rollout"]
        self.assertNotIn("Check Kingdom Spanner index readiness", prepare)
        kingdom = (WORKFLOW.parent / "configure-kingdom.yml").read_text()
        self.assertRegex(
            kingdom,
            r"Check Kingdom Spanner index readiness\n        if: \$\{\{"
            r" inputs.apply \}\}",
        )
        # Wait for the startup migrator before checking indexes introduced by it.
        self.assertLess(
            kingdom.index("- name: kubectl apply"),
            kingdom.index("- name: Wait for rollout"),
        )
        self.assertLess(
            kingdom.index("- name: Wait for rollout"),
            kingdom.index("- name: Check Kingdom Spanner index readiness"),
        )
        pause = next(
            step
            for step in workflow_steps(WORKFLOW, "prepare-rollout")
            if step.get("id") == "pause"
        )
        condition = pause["if"].removeprefix(chr(36) + "{{").removesuffix("}}")
        for apply in (False, True):
            for drain in (False, True):
                with self.subTest(apply=apply, drain=drain):
                    selected = condition.replace("inputs.apply", repr(apply)).replace(
                        "inputs.drain-workers", repr(drain)
                    )
                    self.assertEqual(evaluate(selected), apply and drain)
        self.assertIn("prepare-rollout", dependencies("update-kingdom"))

    def test_failed_kingdom_migration_or_readiness_blocks_downstream(self):
        for job in (
            "update-population-fulfiller",
            "update-secure-computation",
            "update-edp-aggregator-service",
        ):
            for result in ("failure", "cancelled", "skipped"):
                with self.subTest(job=job, result=result):
                    self.assertFalse(
                        enabled(job, results={"update-kingdom": result})
                    )

    def test_paused_recovery_warning_requires_actual_maintenance_pause(self):
        results = {"terraform": "failure"}
        self.assertTrue(
            enabled(
                "report-incomplete-rollout",
                drain=True,
                results=results,
                paused_at="1234",
            )
        )
        for apply, drain, paused in (
            (True, False, "1234"),
            (False, True, "1234"),
            (True, True, ""),
        ):
            self.assertFalse(
                enabled(
                    "report-incomplete-rollout",
                    apply=apply,
                    drain=drain,
                    results=results,
                    paused_at=paused,
                )
            )
        self.assertFalse(
            enabled("report-incomplete-rollout", drain=True, paused_at="1234")
        )


if __name__ == "__main__":
    unittest.main()
