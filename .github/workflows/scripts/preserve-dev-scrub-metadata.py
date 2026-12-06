# DO_NOT_SUBMIT: Preserve the separately deployed scrub API only in dev validation.
# The report stack changes no RPCs. These existing servers also host the scrub
# publication journal and relay, which are absent from the report-only images.
import base64
import copy
import json
import os
from pathlib import Path
import subprocess

EXPECTED = {
    "edp-aggregator-internal-api-server-deployment":
        "ghcr.io/world-federation-of-advertisers/edp-aggregator/internal-api:1062146686144dcf281fdd0b2df9827e480d38fe",
    "edp-aggregator-system-api-server-deployment":
        "ghcr.io/world-federation-of-advertisers/edp-aggregator/system-api:458992a675da0dc6db00d12e51ac873b588e710e",
}


def command(args, text=None):
    return subprocess.run(
        args, input=text, capture_output=True, text=True, check=True, timeout=60
    ).stdout


def documents(text):
    decoder = json.JSONDecoder()
    while text.strip():
        value, end = decoder.raw_decode(text.lstrip())
        text = text.lstrip()[end:]
        yield from value["items"] if value.get("kind") == "List" else [value]


def clean(value):
    value = copy.deepcopy(value)
    value.pop("status", None)
    metadata = value["metadata"]
    # Keep resourceVersion on existing resources: concurrent updates fail safely.
    for key in ["uid", "creationTimestamp", "generation", "managedFields"]:
        metadata.pop(key, None)
    metadata.setdefault("namespace", "default")
    metadata.get("annotations", {}).pop(
        "kubectl.kubernetes.io/last-applied-configuration", None
    )
    # kubectl adds this ownership label itself and rejects it in ApplySet input.
    metadata.get("labels", {}).pop("applyset.kubernetes.io/part-of", None)
    return value


def identity(value):
    return value["kind"], value["metadata"].get("namespace", "default"), value["metadata"]["name"]


def payload(value):
    if value["kind"] != "Secret":
        return value.get("data", {})
    # Kustomize/kubectl can encode the same bytes through data or stringData.
    # Compare the credential bytes without copying or printing the live values.
    data = {key: base64.b64decode(encoded) for key, encoded in value.get("data", {}).items()}
    data.update({key: encoded.encode() for key, encoded in value.get("stringData", {}).items()})
    return data


def main():
    rendered = command(["kubectl", "kustomize", os.environ["KUSTOMIZE_PATH"]])
    converted = command(
        ["kubectl", "create", "--dry-run=client", "--validate=false", "-f", "-", "-o", "json"],
        rendered,
    )
    objects = {identity(value): value for value in documents(converted)}
    preserved = json.loads(command(
        ["kubectl", "get", "deployment", *EXPECTED, "-n", "default", "-o", "json"]
    ))["items"]
    for deployment in preserved:
        name = deployment["metadata"]["name"]
        containers = deployment["spec"]["template"]["spec"]["containers"]
        if [container["image"] for container in containers] != [EXPECTED[name]]:
            raise RuntimeError("Metadata server changed concurrently: " + name)
        objects[identity(deployment)] = clean(deployment)
        for volume in deployment["spec"]["template"]["spec"].get("volumes", []):
            for field, kind, key in [
                ("configMap", "ConfigMap", "name"),
                ("secret", "Secret", "secretName"),
            ]:
                if field not in volume:
                    continue
                reference = volume[field][key]
                live = json.loads(command(
                    ["kubectl", "get", kind, reference, "-n", "default", "-o", "json"]
                ))
                ident = identity(live)
                if ident in objects:
                    if payload(live) != payload(objects[ident]):
                        raise RuntimeError(
                            "Shared metadata configuration changed: " + reference
                            + "; live keys=" + ",".join(sorted(payload(live)))
                            + "; archive keys=" + ",".join(sorted(payload(objects[ident])))
                        )
                elif kind == "Secret":
                    # Keep TLS data solely from the normal deployment archive.
                    # Never copy live credentials into the validation overlay.
                    raise RuntimeError("Referenced TLS Secret absent from deployment: " + reference)
                else:
                    objects[ident] = clean(live)
    output = Path(os.environ["RUNNER_TEMP"]) / "preserved-edpa"
    output.mkdir(exist_ok=True)
    manifest = output / "manifest.json"
    # Never print the manifest: it can contain the existing TLS Secrets.
    manifest.write_text(json.dumps({"apiVersion": "v1", "kind": "List", "items": list(objects.values())}))
    manifest.chmod(0o600)
    (output / "kustomization.yaml").write_text(
        "apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nresources:\n- manifest.json\n"
    )
    with open(os.environ["GITHUB_ENV"], "a") as environment:
        environment.write("KUSTOMIZE_PATH=" + str(output) + "\n")
    print("Preserved the two existing dev metadata servers and their referenced configuration.")


if __name__ == "__main__":
    main()
