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

"""Remove only drained workers from the synthetic benchmark's instance group."""

import json
import logging
import os
import urllib.error
import urllib.parse
import urllib.request
import uuid


_COMPUTE_URL = "https://compute.googleapis.com/compute/v1/"
_DRAIN_KEY = "edpa-worker-drain-request"
_STATE_KEY = "scale-in-state"
_TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/"
    "service-accounts/default/token"
)


def scale_in_idle_workers(_request):
    project = os.environ["COMPUTE_PROJECT"]
    region = os.environ["COMPUTE_REGION"]
    group = os.environ["WORKER_GROUP"]
    token = _send(_TOKEN_URL, {"Metadata-Flavor": "Google"})["access_token"]

    def compute(path, body=None, query=None):
        url = _COMPUTE_URL + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        return _send(url, {"Authorization": f"Bearer {token}"}, body)

    drained = remove_drained_workers(compute, project, region, group)
    if drained:
        logging.info("Requested removal of drained deletion workers: %s", drained)
    return "", 204


def remove_drained_workers(compute, project, region, group):
    group_path = f"projects/{project}/regions/{region}/instanceGroupManagers/{group}"
    group_state = compute(group_path)
    status = group_state.get("status", {})
    if not status.get("versionTarget", {}).get("isReached", False):
        return []
    if not status.get("isStable", False):
        return []
    autoscaler = status.get("autoscaler")
    if not autoscaler:
        return []

    workers = []
    page_token = None
    while True:
        query = {"pageToken": page_token} if page_token else None
        page = compute(group_path + "/listManagedInstances", body={}, query=query)
        for member in page.get("managedInstances", []):
            if (
                member.get("currentAction") != "NONE"
                or member.get("instanceStatus") != "RUNNING"
                or not member.get("id")
            ):
                continue
            try:
                worker = _read_worker(compute, project, member["instance"], str(member["id"]))
            except (urllib.error.URLError, TimeoutError) as error:
                logging.warning("Cannot read scale-in state of %s: %s", member["instance"], error)
                continue
            if worker is not None:
                workers.append(worker)
        page_token = page.get("nextPageToken")
        if not page_token:
            break

    autoscaler_path = _compute_path(autoscaler)
    if not autoscaler_path.startswith(f"projects/{project}/regions/{region}/autoscalers/"):
        raise ValueError(f"Unexpected benchmark autoscaler URL: {autoscaler}")
    recommendation = compute(autoscaler_path)
    desired = recommendation.get("recommendedSize")
    if recommendation.get("autoscalingPolicy", {}).get("mode") != "ONLY_SCALE_OUT":
        return []
    if desired is None:
        logging.warning("No scale-in recommendation available for %s", group)
        return []
    budget = max(0, min(group_state["targetSize"], len(workers)) - desired)
    committed = [worker for worker in workers if worker["phase"] == "remove"]
    budget = max(0, budget - len(committed))
    selected = [worker for worker in workers if worker["phase"] == "drain"]
    # Keep requests that can already finish ahead of workers still finishing a delivery.
    selected.sort(key=lambda worker: not worker["drained"])
    for worker in selected[budget:]:
        _set_request(compute, worker, None)

    for worker in selected[:budget]:
        if worker["drained"]:
            if _set_request(compute, worker, "remove:" + worker["token"]):
                committed.append(worker)

    available_slots = max(0, budget - len(selected))
    idle = [worker for worker in workers if worker["phase"] is None and worker["idle"]]
    for worker in idle[:available_slots]:
        _set_request(compute, worker, f'drain:{worker["id"]}:{uuid.uuid4()}')

    # Re-read the committed request and its exact VM before submitting removal. A
    # committed request is never canceled because an earlier delete may be in flight.
    drained = []
    for worker in committed:
        try:
            current = _read_worker(compute, project, worker["url"], worker["id"])
        except (urllib.error.URLError, TimeoutError) as error:
            logging.warning("Cannot confirm removal of %s: %s", worker["url"], error)
            continue
        if current and current["phase"] == "remove" and current["drained"]:
            drained.append(current["url"])
    if drained:
        compute(
            group_path + "/deleteInstances",
            body={"instances": drained, "skipInstancesOnValidationError": True},
        )
    logging.info(
        "Deletion worker scale-in: target=%s recommended=%s selected=%s committed=%s",
        group_state["targetSize"],
        desired,
        len(selected),
        len(committed),
    )
    return drained


def _read_worker(compute, project, url, instance_id):
    path = _compute_path(url)
    if not path.startswith(f"projects/{project}/zones/"):
        raise ValueError(f"Unexpected benchmark worker URL: {url}")
    instance = compute(path)
    if str(instance["id"]) != instance_id:
        return None
    metadata = instance.get("metadata", {})
    request = next(
        (item["value"] for item in metadata.get("items", []) if item["key"] == _DRAIN_KEY),
        "",
    )
    phase, _, token = request.partition(":")
    if phase not in ("drain", "remove") or not token.startswith(instance_id + ":"):
        phase = None
    try:
        attributes = compute(
            path + "/getGuestAttributes", query={"queryPath": f"edpa-worker/{_STATE_KEY}"}
        )
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        attributes = {}
    state = next(
        (
            item.get("value")
            for item in attributes.get("queryValue", {}).get("items", [])
            if item.get("namespace") == "edpa-worker" and item.get("key") == _STATE_KEY
        ),
        None,
    )
    return {
        "id": instance_id,
        "url": url,
        "path": path,
        "metadata": metadata,
        "phase": phase,
        "token": token,
        "idle": state == f"idle:{instance_id}",
        "drained": phase is not None and state == f"drained:{token}",
    }


def _set_request(compute, worker, request):
    metadata = worker["metadata"]
    items = [item for item in metadata.get("items", []) if item["key"] != _DRAIN_KEY]
    if request is not None:
        items.append({"key": _DRAIN_KEY, "value": request})
    try:
        compute(
            worker["path"] + "/setMetadata",
            body={"fingerprint": metadata["fingerprint"], "items": items},
        )
        return True
    except (urllib.error.URLError, TimeoutError) as error:
        logging.warning("Cannot update drain request for %s: %s", worker["path"], error)
        return False


def _compute_path(url):
    return urllib.parse.urlsplit(url).path.removeprefix("/compute/v1/")


def _send(url, headers, body=None):
    payload = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        payload = json.dumps(body).encode()
    request = urllib.request.Request(url, data=payload, headers=headers)
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)
