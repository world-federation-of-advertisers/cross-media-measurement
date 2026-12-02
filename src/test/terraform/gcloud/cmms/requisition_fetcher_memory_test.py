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

Install requirements.txt and initialize the HTTP Cloud Function module before
running this file. TERRAFORM_BIN can select the Terraform executable.
"""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import hcl2

ROOT = Path(__file__).resolve().parents[5]
TERRAFORM = os.environ.get("TERRAFORM_BIN", "terraform")
MODULE = ROOT / "src/main/terraform/gcloud/modules/http-cloud-function"


def expression(source, tree):
    return source[tree.meta.start_pos : tree.meta.end_pos]


def named(tree, kind, name):
    return next(
        node
        for node in tree.find_data(kind)
        if str(
            next(
                node.children[0].scan_values(lambda item: hasattr(item, "type"))
            )
        )
        == name
    )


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
        cmms_source = (
            ROOT / "src/main/terraform/gcloud/cmms/edp_aggregator.tf"
        ).read_text()
        cmms = hcl2.parses(cmms_source)
        configurations = named(cmms, "attribute", "cloud_function_configs")
        function = named(configurations, "object_elem", "requisition_fetcher")
        extra_environment = named(
            function, "object_elem", "extra_env_vars"
        ).children[-1]
        environment_locals = "\n".join(
            expression(cmms_source, node)
            for node in cmms.find_data("attribute")
            if str(
                next(
                    node.children[0].scan_values(
                        lambda item: hasattr(item, "type")
                    )
                )
            )
            in (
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
            + "\nfetcher_environment = "
            + expression(cmms_source, extra_environment)
            + "\n}\n",
            "local.fetcher_environment",
        )

        edpa_source = (
            ROOT / "src/main/terraform/gcloud/modules/edp-aggregator/main.tf"
        ).read_text()
        edpa = hcl2.parses(edpa_source)
        call = next(
            node
            for node in edpa.find_data("block")
            if node.children[0].children[0] == "module"
            and expression(edpa_source, node.children[1])
            == '"requisition_fetcher_cloud_function"'
        )
        # Evaluate the actual parent-module bindings, including an omitted memory
        # override, which must exercise the HTTP module's default in the plan.
        bindings = "\n".join(
            expression(edpa_source, node)
            for node in call.find_data("attribute")
            if node.children[0].children[0] in ("memory", "extra_env_vars")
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
    condition = terraform_data.deploy_http_cloud_function.triggers_replace[8] == "1GiB"
    error_message = "The deployed fetcher must allocate a 1 GiB container."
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
    condition = alltrue([for entry in split(",", terraform_data.deploy_http_cloud_function.triggers_replace[2]) : endswith(entry, "-Xmx512M -XX:MaxDirectMemorySize=128M") if startswith(entry, "JAVA_TOOL_OPTIONS=")])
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

    def test_actual_fetcher_profile(self):
        self.plan("", ["-Xmx512M", "-XX:MaxDirectMemorySize=128M"])

    def test_preserves_operator_options(self):
        self.plan(
            "EXAMPLE=retained,JAVA_TOOL_OPTIONS=-XX:+HeapDumpOnOutOfMemoryError -Xmx256M -XX:MaxDirectMemorySize=64M",
            [
                "EXAMPLE=retained",
                "-XX:+HeapDumpOnOutOfMemoryError",
                "-Xmx256M",
                "-XX:MaxDirectMemorySize=64M",
                "-Xmx512M",
                "-XX:MaxDirectMemorySize=128M",
            ],
        )


if __name__ == "__main__":
    unittest.main()
