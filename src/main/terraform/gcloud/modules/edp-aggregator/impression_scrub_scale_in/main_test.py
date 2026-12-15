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

import unittest
import urllib.error
from unittest import mock

import main


class IdleScaleInTest(unittest.TestCase):
    @staticmethod
    def member(number, action="NONE"):
        name = f"worker-{number}"
        url = f"https://www.googleapis.com/compute/v1/projects/dev/zones/zone/instances/{name}"
        return {
            "id": str(number),
            "instance": url,
            "instanceStatus": "RUNNING",
            "currentAction": action,
        }

    @staticmethod
    def marker(number):
        item = {"namespace": "edpa-worker", "key": "drained", "value": str(number)}
        return {"queryValue": {"items": [item]}}

    def test_drains_to_one_while_worker_is_busy_then_to_zero(self):
        workers = [self.member(number) for number in range(1, 11)]
        idle = set(range(1, 10))
        deletions = []

        def compute(path, body=None, query=None):
            if path.endswith("/deleteInstances"):
                deleted = body["instances"]
                self.assertTrue(body["skipInstancesOnValidationError"])
                deletions.append(deleted)
                workers[:] = [
                    member for member in workers if member["instance"] not in deleted
                ]
                return {}
            if path.endswith("/listManagedInstances"):
                if len(workers) > 5:
                    if query:
                        self.assertEqual(query, {"pageToken": "more"})
                        return {"managedInstances": workers[5:]}
                    return {"managedInstances": workers[:5], "nextPageToken": "more"}
                return {"managedInstances": list(workers)}
            if path.endswith("/getGuestAttributes"):
                self.assertEqual(query, {"queryPath": "edpa-worker/drained"})
                number = int(path.split("/")[-2].removeprefix("worker-"))
                if number in idle:
                    return self.marker(number)
                raise urllib.error.HTTPError(path, 404, "Not Found", {}, None)
            return {"status": {"versionTarget": {"isReached": True}}}

        main.remove_drained_workers(compute, "dev", "region", "workers")
        self.assertEqual(len(deletions[0]), 9)
        self.assertEqual(workers, [self.member(10)])

        idle.add(10)
        removed = main.remove_drained_workers(compute, "dev", "region", "workers")
        self.assertEqual(removed, deletions[1])
        self.assertEqual(len(workers), 0)
        self.assertEqual(main.remove_drained_workers(compute, "dev", "region", "workers"), [])
        self.assertEqual(len(deletions), 2)

    def test_waits_for_rollout_and_ignores_stale_and_replacing_instances(self):
        compute = mock.Mock(return_value={"status": {"versionTarget": {"isReached": False}}})
        self.assertEqual(main.remove_drained_workers(compute, "dev", "region", "workers"), [])
        compute.assert_called_once()

        compute.reset_mock()
        compute.side_effect = [
            {"status": {"versionTarget": {"isReached": True}}},
            {"managedInstances": [self.member(10), self.member(11, action="RECREATING")]},
            self.marker(9),
        ]
        self.assertEqual(main.remove_drained_workers(compute, "dev", "region", "workers"), [])
        self.assertEqual(compute.call_count, 3)

    def test_skips_workers_whose_drain_cannot_be_confirmed(self):
        compute = mock.Mock(
            side_effect=[
                {"status": {"versionTarget": {"isReached": True}}},
                {"managedInstances": [self.member(number) for number in (1, 2, 3)]},
                urllib.error.HTTPError("worker-1", 503, "Unavailable", {}, None),
                TimeoutError("Timed out waiting for worker-2"),
                self.marker(3),
                {},
            ]
        )

        with self.assertLogs(level="WARNING") as logs:
            removed = main.remove_drained_workers(compute, "dev", "region", "workers")
        self.assertEqual(removed, [self.member(3)["instance"]])
        self.assertEqual(len(logs.records), 2)
        self.assertEqual(compute.call_args.kwargs["body"]["instances"], removed)


if __name__ == "__main__":
    unittest.main()
