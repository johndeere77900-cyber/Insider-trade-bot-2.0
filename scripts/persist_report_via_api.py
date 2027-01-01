#!/usr/bin/env python3
"""Persist a report file to the current branch using the GitHub Contents API."""

from __future__ import annotations

import base64
import json
import os
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def main() -> int:
    if len(sys.argv) < 2:
        print("Usage: persist_report_via_api.py <report_path>", file=sys.stderr)
        return 2
    report_path = Path(sys.argv[1])
    if not report_path.is_file():
        print(f"Report file not found: {report_path}", file=sys.stderr)
        return 0

    token = os.getenv("GITHUB_TOKEN", "").strip()
    repo = os.getenv("GITHUB_REPOSITORY", "").strip()
    branch = os.getenv("GITHUB_REF_NAME", "").strip()
    if not token or not repo or not branch:
        print("Missing GITHUB_TOKEN/GITHUB_REPOSITORY/GITHUB_REF_NAME", file=sys.stderr)
        return 1

    api_base = "https://api.github.com"
    rel_path = report_path.as_posix()
    # strip leading ./ if present
    if rel_path.startswith("./"):
        rel_path = rel_path[2:]

    # Get current file sha if it exists
    sha = None
    get_url = f"{api_base}/repos/{repo}/contents/{rel_path}?ref={branch}"
    req = Request(get_url, headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"})
    try:
        with urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            sha = data.get("sha")
    except HTTPError as exc:
        if exc.code != 404:
            print(f"GET failed: {exc.code} {exc.reason}", file=sys.stderr)
            return 1
    except URLError as exc:
        print(f"GET failed: {exc.reason}", file=sys.stderr)
        return 1

    content_b64 = base64.b64encode(report_path.read_bytes()).decode("ascii")
    body = {
        "message": f"chore: persist {report_path.name} [skip ci]",
        "content": content_b64,
        "branch": branch,
    }
    if sha:
        body["sha"] = sha

    put_url = f"{api_base}/repos/{repo}/contents/{rel_path}"
    req = Request(put_url, data=json.dumps(body).encode("utf-8"), method="PUT",
                  headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json", "Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=60) as resp:
            print(f"Persisted {rel_path} to {branch}: HTTP {resp.status}")
            return 0
    except HTTPError as exc:
        err = exc.read().decode("utf-8", errors="replace")
        print(f"PUT failed: {exc.code} {exc.reason}: {err}", file=sys.stderr)
        return 1
    except URLError as exc:
        print(f"PUT failed: {exc.reason}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
PY