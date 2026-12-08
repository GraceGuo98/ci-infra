"""One credential normalization rule for deployment preflight and token hashing."""

import sys


def normalize_token(value):
    if not value.isascii():
        raise ValueError("sandboxd-token must use canonical ASCII bytes")
    value = value.strip()
    if any(chr(c).isspace() for c in value):
        raise ValueError("sandboxd-token has internal whitespace; restore the original credential")
    return value


if __name__ == "__main__":
    sys.stdout.buffer.write(normalize_token(sys.stdin.buffer.read()))
