"""Credential-process renewal uses fresh OIDC and never exposes credentials in argv."""

import io
import json
import os
import sys
from types import SimpleNamespace

import deploy_credentials as provider
import pytest


@pytest.fixture
def env(tmp_path):
    return {
        "ACTIONS_ID_TOKEN_REQUEST_URL": "https://token.example/path?q=1",
        "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "runtime-secret",
        "OSDC_DEPLOY_ROLE_ARN": "arn:aws:iam::123:role/deploy",
        "GITHUB_RUN_ID": "1234",
        "RUNNER_TEMP": str(tmp_path),
        "GITHUB_ENV": str(tmp_path / "github-env"),
        "AWS_ACCESS_KEY_ID": "stale",
        "AWS_PROFILE": "old",
    }


@pytest.mark.parametrize("query", [True, False])
def test_renewal_returns_expiration_and_sanitizes_nested_aws_env(monkeypatch, env, query):
    if not query:
        env["ACTIONS_ID_TOKEN_REQUEST_URL"] = "https://token.example/path"  # noqa: S105
    tokens, sts = [], []

    def open_url(request, timeout):
        tokens.append(request)
        assert timeout == 30
        return io.BytesIO(b'{"value":"new-web-identity"}')

    value = {
        "AccessKeyId": "access",
        "SecretAccessKey": "secret",
        "SessionToken": "session",
        "Expiration": "2026-12-08T03:00:00Z",
    }

    def run(argv, **kwargs):
        sts.append(kwargs)
        assert "new-web-identity" not in " ".join(argv)
        assert json.loads(kwargs["input"])["WebIdentityToken"] == "new-web-identity"
        assert "AWS_ACCESS_KEY_ID" not in kwargs["env"]
        assert "AWS_PROFILE" not in kwargs["env"]
        assert kwargs["env"]["AWS_CONFIG_FILE"] == os.devnull
        assert kwargs["timeout"] == 90
        return SimpleNamespace(stdout=json.dumps({"Credentials": value}))

    monkeypatch.setattr(provider.urllib.request, "urlopen", open_url)
    monkeypatch.setattr(provider.subprocess, "run", run)
    assert provider.credentials(env) == {"Version": 1, **value}
    assert provider.credentials(env) == {"Version": 1, **value}
    assert len(tokens) == len(sts) == 2
    assert tokens[0].full_url.endswith("audience=sts.amazonaws.com")
    assert tokens[0].get_header("Authorization") == "Bearer runtime-secret"


def test_configure_overrides_static_credentials_with_profile(tmp_path, env):
    provider.configure(env)
    config = tmp_path / "osdc-deploy-aws-config"
    text = config.read_text()
    assert "credential_process" in text
    assert sys.executable in text
    assert 'deploy_credentials.py"' in text
    assert config.stat().st_mode & 0o777 == 0o600
    updates = (tmp_path / "github-env").read_text()
    assert "AWS_PROFILE=osdc-deploy" in updates
    for key in provider.SESSION_KEYS:
        assert f"{key}=\n" in updates
    assert "runtime-secret" not in text + updates


@pytest.mark.parametrize("configure", [False, True])
def test_main_routes_modes(monkeypatch, capsys, configure):
    monkeypatch.setattr(sys, "argv", ["provider", *(["configure"] if configure else [])])
    calls = []
    monkeypatch.setattr(provider, "configure", lambda env: calls.append(env))
    monkeypatch.setattr(provider, "credentials", lambda env: {"Version": 1})
    assert provider.main() == 0
    assert bool(calls) == configure
    assert capsys.readouterr().out == ("" if configure else '{"Version": 1}\n')


def test_main_does_not_echo_sensitive_errors(monkeypatch, capsys):
    def fail(_):
        raise RuntimeError("sensitive-token")

    monkeypatch.setattr(sys, "argv", ["provider"])
    monkeypatch.setattr(provider, "credentials", fail)
    assert provider.main() == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert "RuntimeError" in output.err
    assert "sensitive-token" not in output.err
