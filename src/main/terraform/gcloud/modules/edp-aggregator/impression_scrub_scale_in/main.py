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


_COMPUTE_URL = "https://compute.googleapis.com/compute/v1/"
_TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/"
    "service-accounts/default/token"
)


def scale_in(_request):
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
    status = compute(group_path).get("status", {})
    if not status.get("versionTarget", {}).get("isReached", False):
        return []

    drained = []
    page_token = None
    while True:
        query = {"pageToken": page_token} if page_token else None
        page = compute(group_path + "/listManagedInstances", body={}, query=query)
        for member in page.get("managedInstances", []):
            if (
                member.get("currentAction") != "NONE"
                or member.get("instanceStatus") != "RUNNING"
            ):
                continue
            instance_id = member.get("id")
            if not instance_id:
                continue
            instance = member["instance"]
            instance_path = urllib.parse.urlsplit(instance).path.removeprefix("/compute/v1/")
            if not instance_path.startswith(f"projects/{project}/zones/"):
                raise ValueError(f"Unexpected benchmark worker URL: {instance}")
            try:
                is_drained = _is_drained(compute, instance_path, instance_id)
            except (urllib.error.URLError, TimeoutError) as error:
                logging.warning("Cannot confirm drain of %s: %s", instance_path, error)
                continue
            if is_drained:
                drained.append(instance)
        page_token = page.get("nextPageToken")
        if not page_token:
            break
    if drained:
        compute(
            group_path + "/deleteInstances",
            body={"instances": drained, "skipInstancesOnValidationError": True},
        )
    return drained


def _is_drained(compute, instance_path, instance_id):
    try:
        attributes = compute(
            instance_path + "/getGuestAttributes",
            query={"queryPath": "edpa-worker/drained"},
        )
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return False
        raise
    return any(
        item.get("namespace") == "edpa-worker"
        and item.get("key") == "drained"
        and item.get("value") == str(instance_id)
        for item in attributes.get("queryValue", {}).get("items", [])
    )


def _send(url, headers, body=None):
    payload = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        payload = json.dumps(body).encode()
    request = urllib.request.Request(url, data=payload, headers=headers)
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)
