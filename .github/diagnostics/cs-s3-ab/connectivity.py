#!/usr/bin/env python3
"""One-shot, read-only S3 connectivity check for a CS site runner.

Only a signed ListObjectsV2 request under ci-ut/ is sent. No objects are
created, modified, deleted, or printed to the Actions log.
"""

import csv
import datetime
import hashlib
import hmac
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, message, headers, new_url):
        return None


def fixture(raw):
    if not raw or "\r" in raw or "\n" in raw:
        raise ValueError("missing or multiline site S3 configuration")
    try:
        fields = next(csv.reader([raw], strict=True, skipinitialspace=True))
    except csv.Error as exc:
        raise ValueError("invalid site S3 configuration") from exc
    values = {}
    for field in fields:
        key, separator, value = field.partition("=")
        key = key.strip()
        if not separator or not key or key in values:
            raise ValueError("invalid site S3 configuration fields")
        values[key] = value.strip()
    if any(not values.get(key) for key in ("endpoint", "bucket", "key-id", "key-secret")):
        raise ValueError("incomplete site S3 configuration")
    if values.get("is-minio", "").lower() != "true":
        raise ValueError("site S3 configuration is not the expected CS fixture")
    return values


def sign(key, value):
    return hmac.new(key, value.encode(), hashlib.sha256).digest()


def request(values):
    endpoint = values["endpoint"]
    url = urllib.parse.urlsplit(endpoint if "://" in endpoint else "https://" + endpoint)
    if url.scheme not in ("http", "https") or not url.netloc or url.username or url.password or url.query or url.fragment:
        raise ValueError("invalid site S3 endpoint")
    bucket = values["bucket"]
    if "/" in bucket or not bucket:
        raise ValueError("invalid site S3 bucket")
    path = url.path.rstrip("/") + "/" + urllib.parse.quote(bucket, safe="")
    query = urllib.parse.urlencode(
        (("list-type", "2"), ("max-keys", "1"), ("prefix", "ci-ut/")),
        quote_via=urllib.parse.quote,
    )
    destination = urllib.parse.urlunsplit((url.scheme, url.netloc, path, query, ""))
    now = datetime.datetime.now(datetime.timezone.utc)
    timestamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(b"").hexdigest()
    headers = {"host": url.netloc, "x-amz-content-sha256": payload_hash, "x-amz-date": timestamp}
    signed_headers = ";".join(sorted(headers))
    canonical_headers = "".join(f"{key}:{headers[key]}\n" for key in sorted(headers))
    canonical = "\n".join(("GET", path, query, canonical_headers, signed_headers, payload_hash))
    region = values.get("region") or "us-east-1"
    scope = "/".join((day, region, "s3", "aws4_request"))
    string_to_sign = "\n".join(("AWS4-HMAC-SHA256", timestamp, scope,
                                hashlib.sha256(canonical.encode()).hexdigest()))
    signing_key = sign(sign(sign(sign(("AWS4" + values["key-secret"]).encode(), day), region), "s3"), "aws4_request")
    signature = hmac.new(signing_key, string_to_sign.encode(), hashlib.sha256).hexdigest()
    headers["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={values['key-id']}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    opener = urllib.request.build_opener(NoRedirect())
    started = time.monotonic()
    try:
        with opener.open(urllib.request.Request(destination, headers=headers, method="GET"), timeout=12) as response:
            body = response.read(1024 * 1024)
            root = ET.fromstring(body)
            if root.tag.split("}")[-1] != "ListBucketResult":
                raise ValueError("S3 returned an unexpected response")
            return {"result": "authenticated_read_ok", "http_status": response.status,
                    "elapsed_ms": round((time.monotonic() - started) * 1000)}
    except urllib.error.HTTPError as exc:
        return {"result": "endpoint_reached_but_s3_rejected_request", "http_status": exc.code,
                "elapsed_ms": round((time.monotonic() - started) * 1000)}
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return {"result": "transport_failed", "error_type": type(exc).__name__,
                "elapsed_ms": round((time.monotonic() - started) * 1000)}


def main():
    site = os.environ.get("PROBE_SITE", "")
    pool = os.environ.get("PROBE_POOL", "")
    runner = os.environ.get("RUNNER_NAME", "")
    if site not in ("jed", "mty", "mnl2", "ruh") or pool != f"cs-{site}-nc-n0-v1" or not runner.startswith(pool + "-"):
        raise ValueError("runner does not match the requested CS site")
    result = request(fixture(os.environ.get("PROBE_S3_CONFIG", "")))
    print("CS_S3_CONNECTIVITY " + json.dumps({"site": site, "runner": runner, **result}, separators=(",", ":")))
    return 0 if result["result"] == "authenticated_read_ok" else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except ValueError as exc:
        print("CS_S3_CONNECTIVITY " + json.dumps({"site": os.environ.get("PROBE_SITE", ""),
                                                    "result": "configuration_error", "reason": str(exc)}))
        raise SystemExit(1)
