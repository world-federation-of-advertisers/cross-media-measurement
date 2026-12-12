#!/usr/bin/env python3
# Copyright 2026 The Cross-Media Measurement Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Verify the CMMS preview deletion lane is drained before upgrading it."""

import argparse
import json
import subprocess
import sys
from contextlib import contextmanager
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

WORK_DB = "secure-computation"
METADATA_DB = "edp-aggregator"
FIXTURE_PROVIDER = "edpa-scrub-cloud-fixture"

# WorkItem.State stores SUCCEEDED as 3 and FAILED as 4. Count a legacy
# payload even when a direct caller chose a different WorkItem resource ID.
LEGACY_WORK = """
SELECT COUNT(*) AS remaining
FROM WorkItems
WHERE State NOT IN (3, 4)
  AND (
    STRPOS(WorkItemParams, B'wfa.measurement.edpaggregator.v1alpha.ImpressionScrubParams') > 0
    OR (
      STARTS_WITH(WorkItemResourceId, 'impression-scrub-')
      AND COALESCE(
        STRPOS(
          WorkItemParams,
          B'wfa.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams'
        ),
        0
      ) = 0
    )
  )
"""


class Spanner:
    """Only calls the operations needed to check strongly consistent counts."""

    def __init__(self, project, instance):
        self.instance = f"projects/{quote(project, safe='')}/instances/{quote(instance, safe='')}"
        self.token = subprocess.check_output(
            ["gcloud", "auth", "print-access-token", "--quiet"], text=True, timeout=60
        ).strip()
        if not self.token:
            raise ValueError("No access token from the deployment identity")

    def request(self, path, *, method="GET", body=None):
        headers = {"Authorization": f"Bearer {self.token}"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        request = Request(
            "https://spanner.googleapis.com/v1/" + path,
            data=None if body is None else json.dumps(body).encode(),
            headers=headers,
            method=method,
        )
        with urlopen(request, timeout=30) as response:
            return None if method == "DELETE" else json.load(response)

    def exists(self, path):
        try:
            result = self.request(path)
        except HTTPError as error:
            if error.code != 404 or json.load(error)["error"]["status"] != "NOT_FOUND":
                raise
            return False
        if result["name"] != path:
            raise ValueError("Unexpected Spanner resource name")
        return True

    @contextmanager
    def database(self, name):
        database = f"{self.instance}/databases/{name}"
        if not self.exists(database):
            yield None
            return
        session = self.request(database + "/sessions", method="POST", body={})["name"]
        if not session.startswith(database + "/sessions/"):
            raise ValueError("Unexpected Spanner session name")
        try:
            yield session
        finally:
            self.request(session, method="DELETE")

    def query(self, session, sql):
        response = self.request(
            session + ":executeSql",
            method="POST",
            body={
                "sql": sql,
                "transaction": {"singleUse": {"readOnly": {"strong": True}}},
            },
        )
        columns = [field["name"] for field in response["metadata"]["rowType"]["fields"]]
        return [dict(zip(columns, row, strict=True)) for row in response.get("rows", [])]


def check(spanner):
    if not spanner.exists(spanner.instance):
        return []

    def tables(session):
        if session is None:
            return set()
        return {
            row["table_name"]
            for row in spanner.query(
                session,
                "SELECT TABLE_NAME AS table_name FROM INFORMATION_SCHEMA.TABLES "
                "WHERE TABLE_CATALOG = '' AND TABLE_SCHEMA = ''",
            )
        }

    def count(session, sql):
        [row] = spanner.query(session, sql)
        value = row["remaining"]
        # INT64 values are encoded as JSON strings in Spanner responses.
        if isinstance(value, str) and value.isascii() and value.isdecimal():
            return int(value)
        raise ValueError("Spanner returned an invalid remaining-work count")

    with spanner.database(WORK_DB) as work, spanner.database(METADATA_DB) as metadata:
        metadata_tables = tables(metadata)
        work_tables = tables(work)
        problems = []
        if "WorkItems" in work_tables:
            unfinished = count(work, LEGACY_WORK)
            if unfinished:
                problems.append(f"{unfinished} unfinished legacy deletion WorkItem(s)")
        if "ImpressionScrubPublication" in metadata_tables:
            pending = count(
                metadata,
                "SELECT COUNT(*) AS remaining FROM ImpressionScrubPublication "
                f"WHERE DataProviderResourceId = '{FIXTURE_PROVIDER}' AND CommitTime IS NULL",
            )
            if pending:
                problems.append(f"{pending} unfinished preview file publication(s)")
        if "VidLabelingEvictionFence" in metadata_tables:
            fences = count(
                metadata,
                "SELECT COUNT(*) AS remaining FROM VidLabelingEvictionFence "
                f"WHERE DataProviderResourceId = '{FIXTURE_PROVIDER}'",
            )
            if fences:
                problems.append(f"{fences} active preview provider fence(s)")
        return problems


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--instance", required=True)
    options = parser.parse_args()
    try:
        problems = check(Spanner(options.project, options.instance))
    except (subprocess.SubprocessError, OSError, ValueError, TypeError, KeyError) as error:
        print(
            f"::error::Could not verify that preview deletion work is drained: {error}",
            file=sys.stderr,
        )
        return 1
    if problems:
        print(
            "::error::Finish draining preview deletion work while its worker is still deployed: "
            + "; ".join(problems),
            file=sys.stderr,
        )
        return 1
    print("No unfinished preview deletion work, pending publications, or held preview fences.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
