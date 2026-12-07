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

"""Plans the HTTP function using the actual CMMS and EDPA fetcher settings.

Initialize the HTTP Cloud Function module before running this file.
TERRAFORM_BIN can select the Terraform executable.
"""

import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[5]
TERRAFORM = os.environ.get("TERRAFORM_BIN", "terraform")
MODULE = ROOT / "src/main/terraform/gcloud/modules/http-cloud-function"


def formatted_source(path):
    # Terraform parses and normalizes HCL before the test extracts its bindings.
    return subprocess.check_output(
        [TERRAFORM, "fmt", "-"],
        input=path.read_text(),
        text=True,
    )


def attribute(source, name, required=True):
    lines = source.splitlines(keepends=True)
    pattern = re.compile(rf"^( *){re.escape(name)}\s*=")
    matches = [(index, pattern.match(line)) for index, line in enumerate(lines)]
    matches = [(index, match) for index, match in matches if match]
    if not matches and not required:
        return ""
    assert len(matches) == 1, f"Expected one {name} binding"
    first, match = matches[0]
    indentation = len(match.group(1))
    last = first + 1
    while last < len(lines):
        line = lines[last]
        if line.strip():
            depth = len(line) - len(line.lstrip(" "))
            if depth < indentation or (
                depth == indentation and re.match(r"\s*\w+\s*=", line)
            ):
                break
        last += 1
    return "".join(lines[first:last]).strip()


def block_body(source, header):
    lines = source.splitlines(keepends=True)
    pattern = re.compile(rf"^{re.escape(header)} \{{$")
    matches = [index for index, line in enumerate(lines) if pattern.match(line.strip())]
    assert len(matches) == 1, f"Expected one {header} block"
    first = matches[0] + 1
    last = next(index for index in range(first, len(lines)) if lines[index].startswith("}"))
    return "".join(lines[first:last])


def evaluate(configuration, expression):
    with tempfile.TemporaryDirectory() as directory:
        Path(directory, "main.tf").write_text(configuration)
        subprocess.run(
            [
                TERRAFORM,
                f"-chdir={directory}",
                "init",
                "-backend=false",
                "-input=false",
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        subprocess.run(
            [TERRAFORM, f"-chdir={directory}", "validate", "-no-color"],
            capture_output=True,
            text=True,
            check=True,
        )
        result = subprocess.run(
            [TERRAFORM, f"-chdir={directory}", "console", "-no-color"],
            input=f"jsonencode({expression})\n",
            capture_output=True,
            text=True,
            check=True,
        )
        return json.loads(json.loads(result.stdout))


class RequisitionFetcherMemoryTest(unittest.TestCase):

    def plan(self, operator_environment, expected_flags):
        cmms_source = formatted_source(
            ROOT / "src/main/terraform/gcloud/cmms/edp_aggregator.tf"
        )
        cmms_locals = block_body(cmms_source, "locals")
        configurations = attribute(cmms_locals, "cloud_function_configs")
        function = attribute(configurations, "requisition_fetcher")
        extra_environment = attribute(function, "extra_env_vars")
        environment_locals = "\n".join(
            attribute(cmms_locals, name)
            for name in (
                "requisition_fetcher_env_entries",
                "requisition_fetcher_java_tool_options",
            )
        )
        environment = evaluate(
            'variable "requisition_fetcher_env_var" { default = '
            + json.dumps(operator_environment)
            + " }\n"
            'variable "secure_computation_public_api_target" { default = "example.test:8443" }\n'
            "locals {\n"
            + environment_locals
            + "\n"
            + extra_environment
            + "\n}\n",
            "local.extra_env_vars",
        )

        edpa_source = formatted_source(
            ROOT / "src/main/terraform/gcloud/modules/edp-aggregator/main.tf"
        )
        call = block_body(edpa_source, 'module "requisition_fetcher_cloud_function"')
        # Evaluate the actual parent-module bindings, including an omitted memory
        # override, which must exercise the HTTP module's default in the plan.
        bindings = "\n".join(
            attribute(call, name, required=False)
            for name in (
                "memory", "extra_env_vars", "timeout_seconds",
                "max_instances", "concurrency",
            )
        )
        settings = evaluate(
            'variable "cloud_function_configs" { default = { requisition_fetcher = { extra_env_vars = '
            + json.dumps(environment)
            + " } } }\nlocals { settings = {\n"
            + bindings
            + "\n} }\n",
            "local.settings",
        )

        variables = {
            "http_cloud_function_service_account_name": "example-fetcher",
            "terraform_service_account": "terraform@example-project.iam.gserviceaccount.com",
            "function_name": "example-fetcher",
            "entry_point": "example.Function",
            "secret_mappings": "",
            "uber_jar_path": "/tmp/example/Function.jar",
            **settings,
        }
        with tempfile.TemporaryDirectory(
            dir=MODULE, prefix="fetcher-plan-"
        ) as directory:
            test = Path(directory, "fetcher.tftest.hcl")
            declarations = "\n".join(
                f"  {key} = {json.dumps(value)}"
                for key, value in variables.items()
            )
            flags = json.dumps(expected_flags)
            test.write_text(
                'mock_provider "google" {}\nvariables {\n'
                + declarations
                + "\n}\n"
                + """
run "actual_fetcher_memory_profile" {
  command = plan
  assert {
    condition = terraform_data.deploy_http_cloud_function.triggers_replace[8] == "4GiB"
    error_message = "The deployed fetcher must allocate a 4 GiB container."
  }
  assert {
    condition = terraform_data.deploy_http_cloud_function.triggers_replace[5] == 1740
    error_message = "Allow a large scan to finish within the scheduler attempt deadline."
  }
  assert {
    condition = terraform_data.deploy_http_cloud_function.triggers_replace[6] == 1 && terraform_data.deploy_http_cloud_function.triggers_replace[7] == 1
    error_message = "Keep one fetcher instance accepting one request."
  }
  assert {
    condition = length([for entry in split(",", terraform_data.deploy_http_cloud_function.triggers_replace[2]) : entry if startswith(entry, "JAVA_TOOL_OPTIONS=")]) == 1
    error_message = "Deploy exactly one JAVA_TOOL_OPTIONS value."
  }
  assert {
    condition = alltrue([for flag in """
                + flags
                + """ : strcontains(terraform_data.deploy_http_cloud_function.triggers_replace[2], flag)])
    error_message = "The deployment must retain operator flags and both JVM memory ceilings."
  }
  assert {
    condition = alltrue([for entry in split(",", terraform_data.deploy_http_cloud_function.triggers_replace[2]) : endswith(entry, "-Xmx2G -XX:MaxDirectMemorySize=256M") if startswith(entry, "JAVA_TOOL_OPTIONS=")])
    error_message = "Append the fetcher ceilings after operator-supplied JVM flags."
  }
}
"""
            )
            result = subprocess.run(
                [
                    TERRAFORM,
                    f"-chdir={MODULE}",
                    "test",
                    f"-test-directory={Path(directory).name}",
                    "-no-color",
                ],
                capture_output=True,
                text=True,
                timeout=120,
            )
            self.assertEqual(
                result.returncode, 0, (result.stdout + result.stderr)[-8000:]
            )

    def test_scheduler_waits_for_function(self):
        edpa_source = formatted_source(
            ROOT / "src/main/terraform/gcloud/modules/edp-aggregator/main.tf"
        )
        call = block_body(edpa_source, 'module "requisition_fetcher_cloud_scheduler"')
        binding = attribute(call, "scheduler_config")
        settings = evaluate(
            'variable "requisition_fetcher_scheduler_config" { default = { schedule = "*/5 * * * *" } }\n'
            "locals {\n" + binding + "\n}\n",
            "local.scheduler_config",
        )
        self.assertEqual(settings["attempt_deadline"], "1800s")
        workflow = (ROOT / ".github/workflows/update-cmms.yml").read_text()
        drain = re.search(r"remaining=\$\(\(\s*(\d+)\s*-\s*elapsed\s*\)\)", workflow)
        self.assertIsNotNone(drain, "Opt-in maintenance must allow the configured Scheduler attempt window.")
        self.assertGreaterEqual(
            int(drain.group(1)), int(settings["attempt_deadline"].removesuffix("s"))
        )

        self.assertEqual(settings["schedule"], "*/5 * * * *")
        cmms_source = formatted_source(
            ROOT / "src/main/terraform/gcloud/cmms/edp_aggregator.tf"
        )
        cmms_locals = block_body(cmms_source, "locals")
        configuration = attribute(cmms_locals, "requisition_fetcher_scheduler_config")
        schedule = attribute(configuration, "schedule")
        actual_schedule = evaluate(
            "locals {\n" + schedule + "\n}\n", "local.schedule"
        )
        self.assertEqual(actual_schedule, settings["schedule"])

    def test_actual_fetcher_profile(self):
        self.plan("", ["-Xmx2G", "-XX:MaxDirectMemorySize=256M"])

    def test_shared_environment_profiles(self):
        for environment_name in ("dev", "head", "qa"):
            with self.subTest(environment=environment_name):
                source = formatted_source(
                    ROOT / f"src/main/terraform/gcloud/cmms/envs/{environment_name}.tfvars"
                )
                operator_environment = evaluate(
                    "locals {\n"
                    + attribute(source, "requisition_fetcher_env_var")
                    + "\n}",
                    "local.requisition_fetcher_env_var",
                )
                self.plan(
                    operator_environment,
                    ["-Xmx2G", "-XX:MaxDirectMemorySize=256M"],
                )

    def test_preserves_operator_options(self):
        self.plan(
            "EXAMPLE=retained,JAVA_TOOL_OPTIONS=-XX:+HeapDumpOnOutOfMemoryError -Xmx256M -XX:MaxDirectMemorySize=64M",
            [
                "EXAMPLE=retained",
                "-XX:+HeapDumpOnOutOfMemoryError",
                "-Xmx256M",
                "-XX:MaxDirectMemorySize=64M",
                "-Xmx2G",
                "-XX:MaxDirectMemorySize=256M",
            ],
        )


if __name__ == "__main__":
    unittest.main()
