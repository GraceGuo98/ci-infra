import subprocess
import sys
from pathlib import Path

import pytest
from sandbox_token import normalize_token


@pytest.mark.parametrize(("value", "expected"), [(b" token\n", b"token"), (b"", b""), (b"abc123+/=", b"abc123+/=")])
def test_normalization_matches_edge_strip(value, expected):
    assert normalize_token(value) == expected


@pytest.mark.parametrize("value", [b"ab cd", b"ab\ncd", b"abc\tdef"])
def test_internal_whitespace_is_rejected(value):
    with pytest.raises(ValueError, match="internal whitespace"):
        normalize_token(value)


def test_cli_uses_stdin_not_a_secret_argument():
    result = subprocess.run(
        [sys.executable, str(Path(__file__).with_name("sandbox_token.py"))],
        input=b" token\n",
        capture_output=True,
        check=True,
    )
    assert result.stdout == b"token"


def test_non_ascii_restored_credentials_are_rejected_before_hashing():
    with pytest.raises(ValueError, match="ASCII"):
        normalize_token("é".encode())
