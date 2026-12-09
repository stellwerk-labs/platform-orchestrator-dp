#!/usr/bin/env python3
"""Bind server publication evidence to the exact source, workflow and OCI subjects."""
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

from release_content import blob, publication_graph, strict_json

ROOT = Path(__file__).resolve().parents[1]
SHA = re.compile(r"[0-9a-f]{40}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
VERSION = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.[1-9][0-9]*)?")
OCI_MEDIA = "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


class RegistryRead:
    """Observe only the admitted repository via unauthenticated or anonymous HTTPS."""

    def __init__(self, base, repository, token=None):
        self.endpoint = f"{base}/v2/{repository}"
        self.token = token
        self.opener = build_opener(NoRedirect)

    @classmethod
    def ghcr(cls, repository):
        reader = cls("https://ghcr.io", repository)
        query = urlencode({"service": "ghcr.io", "scope": f"repository:{repository}:pull"})
        with reader.opener.open(f"https://ghcr.io/token?{query}", timeout=10) as response:
            reader.token = strict_json(response.read(65536))["token"]
        if not isinstance(reader.token, str) or not re.fullmatch(r"[!-~]{1,16384}", reader.token):
            raise ValueError("invalid anonymous registry token")
        return reader

    def request(self, kind, reference):
        headers = {"Accept": OCI_MEDIA}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        method = "GET" if kind == "manifests" else "HEAD"
        request = Request(f"{self.endpoint}/{kind}/{reference}", headers=headers, method=method)
        return self.opener.open(request, timeout=10)

    def require_unused_tag(self, tag):
        try:
            with self.request("manifests", tag):
                raise ValueError("registry destination tag already exists")
        except HTTPError as error:
            with error:
                missing = self.manifest_unknown(error)
            if not missing:
                raise ValueError("registry destination tag absence was not proven") from error

    @staticmethod
    def manifest_unknown(error):
        if error.code != 404:
            return False
        errors = strict_json(error.read(4096)).get("errors", [])
        return bool(errors) and all(item.get("code") == "MANIFEST_UNKNOWN" for item in errors)

    def wait(self, kind, reference, descriptor, original=None, *, seconds=30):
        deadline = time.monotonic() + seconds
        while True:
            try:
                with self.request(kind, reference) as response:
                    if (response.status != 200
                            or response.headers.get("Docker-Content-Digest") != descriptor["digest"]
                            or response.headers.get("Content-Length") != str(descriptor["size"])
                            or (original is not None and
                                (response.headers.get_content_type() != descriptor["mediaType"]
                                 or response.read(descriptor["size"] + 1) != original))):
                        raise ValueError(f"registry {kind}/{reference} differs from inspected content")
                return
            except HTTPError as error:
                with error:
                    missing = self.manifest_unknown(error) if kind == "manifests" else error.code == 404
                    if not missing or time.monotonic() >= deadline:
                        raise ValueError(f"registry {kind}/{reference} is not independently visible") from error
                time.sleep(min(1, max(0, deadline - time.monotonic())))


def push_graph(layout, report, image, reader, oras_options=()):
    leaves, manifests, root = publication_graph(layout, report)
    repository, tag = image.rsplit(":", 1)
    reader.require_unused_tag(tag)
    for kind, descriptor in ([("blob", item) for item in leaves]
                             + [("manifest", item) for item in [*manifests, root]]):
        digest, size, media = (descriptor[key] for key in ("digest", "size", "mediaType"))
        raw_path = layout / "blobs/sha256" / digest[7:]
        reference = tag if descriptor is root else digest
        destination = image if descriptor is root else repository + "@" + digest
        options = [*oras_options, "--descriptor", "--media-type", media]
        if kind == "blob":
            options += ["--size", str(size)]
        print(f"Publishing OCI {kind} {reference} with digest {digest}", flush=True)
        raw = subprocess.check_output(["oras", kind, "push", *options, destination, str(raw_path)], timeout=120)
        receipt = strict_json(raw)
        if any(receipt.get(key) != descriptor[key] for key in ("digest", "size", "mediaType")):
            raise ValueError(f"ORAS {kind} receipt does not bind {digest}")
        reader.wait(kind + "s", reference, descriptor, blob(layout, descriptor) if kind == "manifest" else None)
    reader.wait("manifests", root["digest"], root, blob(layout, root))


def identity(env, module):
    known = {"module github.com/stellwerk-labs/platform-orchestrator-" + name:
             "stellwerk-labs/platform-orchestrator-" + name for name in ("cp", "dp", "iam")}
    repository = known.get(module)
    ref = env.get("GITHUB_REF", "")
    if (not repository or env.get("GITHUB_REPOSITORY") != repository
            or not ref.startswith("refs/heads/")
            or env.get("GITHUB_WORKFLOW_REF") != repository + "/.github/workflows/ci.yaml@" + ref
            or env.get("GITHUB_EVENT_NAME") not in ("push", "workflow_dispatch")):
        raise ValueError("only the exact public branch workflow can authenticate artifacts")
    if subprocess.run(["git", "check-ref-format", ref], stdout=subprocess.DEVNULL,
                      stderr=subprocess.DEVNULL, timeout=5).returncode != 0:
        raise ValueError("a valid full branch ref is required")
    for key in ("RELEASE_SOURCE_SHA", "GITHUB_SHA", "GITHUB_WORKFLOW_SHA"):
        if not SHA.fullmatch(env.get(key, "")):
            raise ValueError("exact source, event and producing workflow commits are required")
    if any(not re.fullmatch(r"[1-9][0-9]*", env.get(key, ""))
           for key in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT")):
        raise ValueError("exact workflow run and attempt are required")
    tag, source = env.get("RELEASE_VERSION", ""), env["RELEASE_SOURCE_SHA"]
    seed = env.get("RELEASE_KIND", "release") == "seed"
    if env.get("RELEASE_KIND", "release") not in ("release", "seed"):
        raise ValueError("unknown publication kind")
    if seed:
        if repository != "stellwerk-labs/platform-orchestrator-dp" or tag != "ci-seed-" + source:
            raise ValueError("only the explicit DP dependency seed is supported")
        if env["GITHUB_EVENT_NAME"] != "workflow_dispatch":
            raise ValueError("seeds require explicit manual dispatch")
    elif not VERSION.fullmatch(tag):
        raise ValueError("canonical release version required")
    elif env["GITHUB_EVENT_NAME"] == "workflow_dispatch" and "-rc." not in tag:
        raise ValueError("manual release must be a candidate")
    elif env["GITHUB_EVENT_NAME"] == "push" and (ref != "refs/heads/main"
                                                or "-rc." in tag or source != env["GITHUB_SHA"]):
        raise ValueError("stable releases require the exact main push commit")
    if env.get("IMAGE_TAG") != "ghcr.io/" + repository + ":" + tag:
        raise ValueError("image destination differs from source repository and approved version")
    if not DIGEST.fullmatch(env.get("IMAGE_DIGEST", "")):
        raise ValueError("exact inspected OCI index required")
    return repository, seed


def provenance(env, repository, seed):
    return {"buildDefinition": {
        "buildType": "https://stellwerk.dev/build/server-image/v1",
        "externalParameters": {"version": env["RELEASE_VERSION"],
                               "purpose": "unqualified-ci-dependency-seed" if seed else "release"},
        "resolvedDependencies": [
            {"uri": "git+https://github.com/" + repository,
             "digest": {"gitCommit": env["RELEASE_SOURCE_SHA"]}},
            {"uri": "git+https://github.com/" + repository + "/.github/workflows/ci.yaml",
             "digest": {"gitCommit": env["GITHUB_WORKFLOW_SHA"]}}]},
        "runDetails": {"builder": {"id": "https://github.com/" + env["GITHUB_WORKFLOW_REF"]},
                       "metadata": {"invocationId": "https://github.com/" + repository + "/actions/runs/"
                                    + env["GITHUB_RUN_ID"] + "/attempts/" + env["GITHUB_RUN_ATTEMPT"]}}}


def evidence(layout, output, env, source=ROOT):
    repository, seed = identity(env, (source / "go.mod").read_text().splitlines()[0])
    report = json.loads((output / "platforms.json").read_bytes())
    if report.get("index") != env["IMAGE_DIGEST"]:
        raise ValueError("inspected index differs from build output")
    if set(report.get("payloads", {})) != ({"amd64"} if seed else {"amd64", "arm64"}):
        raise ValueError("unexpected publication platform set")
    for arch, payload in report["payloads"].items():
        if not DIGEST.fullmatch(payload.get("manifest", "")) or not DIGEST.fullmatch(payload.get("config", "")):
            raise ValueError("invalid inspected platform identity")
        raw = (layout / "blobs/sha256" / payload["config"][7:]).read_bytes()
        if "sha256:" + hashlib.sha256(raw).hexdigest() != payload["config"]:
            raise ValueError("image config changed since inspection")
        labels = json.loads(raw).get("config", {}).get("Labels", {})
        if (labels.get("org.opencontainers.image.source") != "https://github.com/" + repository
                or labels.get("org.opencontainers.image.revision") != env["RELEASE_SOURCE_SHA"]
                or (not seed and labels.get("org.opencontainers.image.version") != env["RELEASE_VERSION"])
                or (seed and labels.get("org.opencontainers.image.description")
                    != "CI dependency seed; not a qualified release")):
            raise ValueError("image labels differ from exact approved source/purpose")
        document = json.loads((output / (arch + ".spdx.json")).read_bytes())
        if (document.get("spdxVersion") != "SPDX-2.3" or document.get("SPDXID") != "SPDXRef-DOCUMENT"
                or document.get("documentNamespace") != "https://stellwerk.dev/sbom/"
                + payload["manifest"].replace(":", "/") + "/linux/" + arch):
            raise ValueError("SBOM differs from inspected platform subject")
    return provenance(env, repository, seed)


def stage(layout, output, env, source=ROOT):
    identity(env, (source / "go.mod").read_text().splitlines()[0])
    if subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip() != env["RELEASE_SOURCE_SHA"]:
        raise ValueError("checkout differs from approved source")
    workflow = subprocess.check_output(["git", "show", env["GITHUB_WORKFLOW_SHA"] + ":.github/workflows/ci.yaml"], cwd=source)
    if workflow != (source / ".github/workflows/ci.yaml").read_bytes():
        raise ValueError("checked-out workflow differs from producing workflow")
    predicate = evidence(layout, output, env, source)
    destination = output / "source-provenance.json"
    if destination.exists() or destination.is_symlink():
        raise ValueError("source provenance already staged")
    destination.write_text(json.dumps(predicate, sort_keys=True, indent=2) + "\n")
    files = sorted(output.iterdir())
    if any(not path.is_file() or path.is_symlink() for path in files):
        raise ValueError("evidence must contain only regular files")
    (output / "SHA256SUMS").write_text("".join(hashlib.sha256(path.read_bytes()).hexdigest()
                                            + "  " + path.name + "\n" for path in files))


def verify(layout, output, env, source=ROOT):
    if json.loads((output / "source-provenance.json").read_bytes()) != evidence(layout, output, env, source):
        raise ValueError("source provenance differs from exact producer")
    records = (output / "SHA256SUMS").read_text().splitlines()
    names = set()
    for record in records:
        match = re.fullmatch(r"([0-9a-f]{64})  ([a-zA-Z0-9_.-]+)", record)
        if not match or match[2] in names:
            raise ValueError("invalid or duplicate evidence checksum record")
        names.add(match[2])
        path = output / match[2]
        if not path.is_file() or path.is_symlink() or hashlib.sha256(path.read_bytes()).hexdigest() != match[1]:
            raise ValueError("staged evidence changed")
    actual = {path.name for path in output.iterdir()}
    if actual != names | {"SHA256SUMS"}:
        raise ValueError("unexpected or missing evidence file")


def publish(layout, output, archive, env, source=ROOT):
    verify(layout, output, env, source)
    if archive.name != "server-image.tar" or archive.is_symlink() or not archive.is_file():
        raise ValueError("the retained first-build OCI archive is required")
    with archive.open("rb") as stream:
        expected = hashlib.file_digest(stream, "sha256").hexdigest()
    if (output / "server-image.sha256").read_text() != f"{expected}  {archive.name}\n":
        raise ValueError("retained OCI archive differs from staged evidence")
    repository, _ = identity(env, (source / "go.mod").read_text().splitlines()[0])
    report = strict_json((output / "platforms.json").read_bytes())
    push_graph(layout, report, env["IMAGE_TAG"], RegistryRead.ghcr(repository))


def statement(path, digest, predicate_type, predicate_path):
    # Only feed this parser output from a successful Cosign verify-attestation.
    if not DIGEST.fullmatch(digest):
        raise ValueError("exact attestation subject digest required")
    raw, values = path.read_text().strip(), []
    decoder = json.JSONDecoder()
    while raw:
        value, end = decoder.raw_decode(raw)
        values.extend(value if isinstance(value, list) else [value])
        raw = raw[end:].lstrip()
    predicate = json.loads(predicate_path.read_bytes())
    for value in values:
        payload = value.get("payload") or value.get("Payload") or value.get("dsseEnvelope", {}).get("payload")
        if payload:
            decoded = json.loads(base64.b64decode(payload, validate=True))
            if (decoded.get("_type") in ("https://in-toto.io/Statement/v0.1", "https://in-toto.io/Statement/v1")
                    and decoded.get("predicateType") == predicate_type and decoded.get("predicate") == predicate
                    and len(decoded.get("subject", [])) == 1
                    and decoded["subject"][0].get("digest") == {"sha256": digest.removeprefix("sha256:")}):
                return
    raise ValueError("verified attestation does not bind the exact subject/type/predicate")


if __name__ == "__main__":
    try:
        command, *args = sys.argv[1:]
        if command == "stage":
            stage(Path(args[0]), Path(args[1]), os.environ)
        elif command == "verify":
            verify(Path(args[0]), Path(args[1]), os.environ)
        elif command == "publish":
            publish(Path(args[0]), Path(args[1]), Path(args[2]), os.environ)
        elif command == "statement":
            statement(Path(args[0]), args[1], args[2], Path(args[3]))
        else:
            raise ValueError("unknown command")
    except (ValueError, KeyError, OSError, subprocess.SubprocessError) as error:
        if command == "publish":
            raise SystemExit(f"server OCI publication stopped; inspect already attempted objects: {error}") from None
        raise SystemExit("server publication identity verification failed")
