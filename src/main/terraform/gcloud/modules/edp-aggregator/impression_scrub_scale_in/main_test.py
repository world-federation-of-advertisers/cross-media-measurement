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


class ComputeGroup:
    group_path = "projects/dev/regions/region/instanceGroupManagers/workers"
    autoscaler_path = "projects/dev/regions/region/autoscalers/workers"

    def __init__(self, size):
        self.workers = {
            number: {
                "id": str(number),
                "instance": (
                    "https://www.googleapis.com/compute/v1/projects/dev/"
                    f"zones/zone/instances/worker-{number}"
                ),
                "instanceStatus": "RUNNING",
                "currentAction": "NONE",
            }
            for number in range(1, size + 1)
        }
        self.metadata = {
            number: {
                "fingerprint": f"fingerprint-{number}",
                "items": [{"key": "keep", "value": "metadata"}],
            }
            for number in self.workers
        }
        self.states = {}
        self.recommended_size = size
        self.rollout_reached = True
        self.is_stable = True
        self.metadata_ids = {}
        self.errors = {}
        self.deletions = []

    def selection(self, number):
        return next(
            (
                item["value"]
                for item in self.metadata[number]["items"]
                if item["key"] == main._DRAIN_KEY
            ),
            None,
        )

    def set_idle(self, *numbers):
        for number in numbers:
            self.states[number] = f"idle:{number}"

    def acknowledge_selection(self, *numbers):
        for number in numbers:
            self.states[number] = "drained:" + self.selection(number).removeprefix("drain:")

    def compute(self, path, body=None, query=None):
        if path == self.group_path:
            return {
                "targetSize": len(self.workers),
                "status": {
                    "versionTarget": {"isReached": self.rollout_reached},
                    "isStable": self.is_stable,
                    "autoscaler": "https://www.googleapis.com/compute/v1/" + self.autoscaler_path,
                },
            }
        if path == self.autoscaler_path:
            return {
                "autoscalingPolicy": {"mode": "ONLY_SCALE_OUT"},
                "recommendedSize": self.recommended_size,
            }
        if path.endswith("/listManagedInstances"):
            members = list(self.workers.values())
            if len(members) > 5:
                if query == {"pageToken": "more"}:
                    return {"managedInstances": members[5:]}
                return {"managedInstances": members[:5], "nextPageToken": "more"}
            return {"managedInstances": members}
        if path.endswith("/deleteInstances"):
            if not body["skipInstancesOnValidationError"]:
                raise AssertionError("Expected scale-in to skip invalid members")
            self.deletions.append(body["instances"])
            for number, worker in list(self.workers.items()):
                if worker["instance"] in body["instances"]:
                    del self.workers[number]
            return {}
        if "/instances/worker-" not in path:
            raise AssertionError(f"Unexpected Compute call: {path}")
        number = int(path.split("worker-", 1)[1].split("/", 1)[0])
        if path.endswith("/setMetadata"):
            if body["fingerprint"] != self.metadata[number]["fingerprint"]:
                raise AssertionError("Metadata update must preserve the fingerprint")
            if {"key": "keep", "value": "metadata"} not in body["items"]:
                raise AssertionError("Metadata update must preserve other metadata")
            self.metadata[number] = body
            return {}
        if path.endswith("/getGuestAttributes"):
            if query != {"queryPath": "edpa-worker/scale-in-state"}:
                raise AssertionError("Unexpected worker attribute queried")
            if number in self.errors:
                raise self.errors[number]
            state = self.states.get(number)
            if state is None:
                raise urllib.error.HTTPError(path, 404, "Not Found", {}, None)
            item = {"namespace": "edpa-worker", "key": main._STATE_KEY, "value": state}
            return {"queryValue": {"items": [item]}}
        return {
            "id": self.metadata_ids.get(number, str(number)),
            "metadata": self.metadata[number],
        }

    def sweep(self):
        return main.remove_drained_workers(self.compute, "dev", "region", "workers")


class IdleScaleInTest(unittest.TestCase):
    def test_scales_in_only_when_autoscaler_recommends_fewer_workers(self):
        compute = ComputeGroup(10)
        compute.set_idle(*range(1, 10))
        self.assertEqual(compute.sweep(), [])
        self.assertTrue(all(compute.selection(i) is None for i in compute.workers))

        compute.recommended_size = 1
        self.assertEqual(compute.sweep(), [])
        self.assertTrue(
            all(compute.selection(i).startswith("drain:") for i in range(1, 10))
        )
        self.assertIsNone(compute.selection(10))

        compute.acknowledge_selection(*range(1, 10))
        self.assertEqual(len(compute.sweep()), 9)
        self.assertEqual(list(compute.workers), [10])
        self.assertEqual(compute.sweep(), [])

        compute.recommended_size = 0
        compute.set_idle(10)
        compute.sweep()
        compute.acknowledge_selection(10)
        self.assertEqual(len(compute.sweep()), 1)
        self.assertEqual(compute.workers, {})
        self.assertEqual(len(compute.deletions), 2)

    def test_releases_a_selection_if_demand_returns_before_commit(self):
        compute = ComputeGroup(2)
        compute.recommended_size = 1
        compute.set_idle(1, 2)
        compute.sweep()
        self.assertIsNotNone(compute.selection(1))
        self.assertIsNone(compute.selection(2))
        compute.acknowledge_selection(1)
        stale_ack = compute.states[1]

        compute.recommended_size = 2
        self.assertEqual(compute.sweep(), [])
        self.assertIsNone(compute.selection(1))
        self.assertEqual(compute.deletions, [])

        compute.recommended_size = 1
        compute.set_idle(1)
        compute.sweep()
        compute.states[1] = stale_ack
        compute.sweep()
        self.assertTrue(compute.selection(1).startswith("drain:"))

    def test_skips_workers_during_rollout_or_with_unavailable_recommendations(self):
        compute = ComputeGroup(1)
        compute.rollout_reached = False
        compute.recommended_size = 0
        compute.set_idle(1)
        with mock.patch.object(compute, "compute", wraps=compute.compute) as call:
            self.assertEqual(compute.sweep(), [])
            call.assert_called_once_with(compute.group_path)

        compute.rollout_reached = True
        compute.recommended_size = None
        self.assertEqual(compute.sweep(), [])
        self.assertIsNone(compute.selection(1))

    def test_skips_unreadable_markers_and_mismatched_vm_ids(self):
        compute = ComputeGroup(5)
        compute.recommended_size = 0
        compute.set_idle(1, 2, 3, 4, 5)
        compute.errors[1] = urllib.error.HTTPError("worker-1", 503, "Unavailable", {}, None)
        compute.errors[2] = TimeoutError("Timed out waiting for worker-2")
        compute.metadata_ids[3] = "different"
        compute.workers[4]["currentAction"] = "RECREATING"
        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual(compute.sweep(), [])
        self.assertEqual(
            len([record for record in logs.records if record.levelname == "WARNING"]), 2
        )
        self.assertTrue(all(compute.selection(i) is None for i in (1, 2, 3, 4)))
        self.assertIsNotNone(compute.selection(5))

    def test_skips_a_replacement_seen_after_committing_a_removal(self):
        compute = ComputeGroup(1)
        compute.recommended_size = 0
        compute.set_idle(1)
        compute.sweep()
        compute.acknowledge_selection(1)

        def replace_after_commit(path, body=None, query=None):
            result = compute.compute(path, body, query)
            if path.endswith("/setMetadata"):
                compute.metadata_ids[1] = "replaced"
            return result

        removed = main.remove_drained_workers(
            replace_after_commit, "dev", "region", "workers"
        )
        self.assertEqual(removed, [])
        self.assertEqual(compute.deletions, [])

    def test_retries_a_committed_removal_without_resuming_the_worker(self):
        compute = ComputeGroup(1)
        compute.recommended_size = 0
        compute.set_idle(1)
        compute.sweep()
        compute.acknowledge_selection(1)

        def fail_delete(path, body=None, query=None):
            if path.endswith("/deleteInstances"):
                raise TimeoutError("Timed out submitting removal")
            return compute.compute(path, body, query)

        with self.assertRaises(TimeoutError):
            main.remove_drained_workers(fail_delete, "dev", "region", "workers")
        self.assertTrue(compute.selection(1).startswith("remove:"))
        compute.recommended_size = 1
        self.assertEqual(len(compute.sweep()), 1)


if __name__ == "__main__":
    unittest.main()
