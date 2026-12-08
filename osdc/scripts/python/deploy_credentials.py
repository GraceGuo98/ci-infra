"""Renewable GitHub OIDC credentials for long, trusted deployment jobs.

AWS credential_process re-invokes this program before Expiration. No static session
credentials or web identity token are written to disk or placed in process arguments.
Configuration is opt-in in the reusable deploy job; local authentication is unchanged.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import urllib.parse
import urllib.request
from pathlib import Path

SESSION_KEYS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN")


def credentials(env: dict) -> dict:
    url = env["ACTIONS_ID_TOKEN_REQUEST_URL"]
    separator = "&" if "?" in url else "?"
    request = urllib.request.Request(  # noqa: S310 (GitHub-provided runner endpoint)
        url + separator + urllib.parse.urlencode({"audience": "sts.amazonaws.com"}),
        headers={"Authorization": f"Bearer {env['ACTIONS_ID_TOKEN_REQUEST_TOKEN']}"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
        token = json.loads(response.read(65537))["value"]
    request = {
        "RoleArn": env["OSDC_DEPLOY_ROLE_ARN"],
        "RoleSessionName": "OSDC-" + env["GITHUB_RUN_ID"],
        "WebIdentityToken": token,
        "DurationSeconds": 7200,
    }
    # Explicitly avoid credential_process recursion. This unsigned STS operation
    # uses only the fresh web identity, never a possibly expired initial session.
    child = {k: v for k, v in env.items() if k not in (*SESSION_KEYS, "AWS_PROFILE", "AWS_DEFAULT_PROFILE")}
    child.update(AWS_CONFIG_FILE=os.devnull, AWS_SHARED_CREDENTIALS_FILE=os.devnull, AWS_EC2_METADATA_DISABLED="true")
    answer = subprocess.run(
        [
            "aws",
            "sts",
            "assume-role-with-web-identity",
            "--cli-input-json",
            "file:///dev/stdin",
            "--output",
            "json",
            "--no-sign-request",
        ],
        input=json.dumps(request),
        text=True,
        capture_output=True,
        check=True,
        timeout=90,
        env=child,
    )
    value = json.loads(answer.stdout)["Credentials"]
    return {"Version": 1, **{k: value[k] for k in ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")}}


def configure(env: dict) -> None:
    path = Path(env["RUNNER_TEMP"]) / "osdc-deploy-aws-config"
    command = f'"{sys.executable}" "{Path(__file__).resolve()}"'
    path.write_text(f"[profile osdc-deploy]\nregion = us-west-1\ncredential_process = {command}\n")
    path.chmod(0o600)
    with Path(env["GITHUB_ENV"]).open("a") as output:
        output.write(
            f"AWS_CONFIG_FILE={path}\nAWS_PROFILE=osdc-deploy\nAWS_DEFAULT_PROFILE=osdc-deploy\nAWS_SDK_LOAD_CONFIG=1\n"
        )
        for key in SESSION_KEYS:
            output.write(f"{key}=\n")


def main() -> int:
    try:
        if sys.argv[1:] == ["configure"]:
            configure(os.environ)
        else:
            print(json.dumps(credentials(os.environ)))
    except Exception as exc:
        # Neither external stderr nor exception text is safe: both may contain
        # tokens. AWS invokes this with stdout reserved for credential JSON.
        print(f"OSDC credential renewal failed ({type(exc).__name__})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
