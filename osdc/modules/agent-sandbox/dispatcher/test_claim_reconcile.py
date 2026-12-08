"""Only this POST attempt's claim may be removed after an uncertain response."""

import kube
import pytest


@pytest.mark.parametrize("outcome", ["owned", "other-owner", "no-uid", "get-fails", "delete-fails"])
def test_uncertain_create_is_reconciled_with_nonce_and_uid(monkeypatch, outcome):
    calls = []
    manifest = None

    def api(method, path, body=None):
        nonlocal manifest
        calls.append((method, body))
        if method == "POST":
            manifest = body
            raise OSError("response lost after persistence")
        if method == "GET":
            if outcome == "get-fails":
                raise kube.ApiError("not visible yet")
            metadata = {**manifest["metadata"], "uid": "original-uid"}
            if outcome == "other-owner":
                metadata["annotations"] = {"osdc.io/create-attempt": "different"}
            if outcome == "no-uid":
                del metadata["uid"]
            return {"metadata": metadata}
        if outcome == "delete-fails":
            raise kube.ApiError("UID changed")
        return {}

    monkeypatch.setattr(kube, "api_request", api)
    with pytest.raises(OSError, match="response lost"):
        kube.create_claim("id", 123)
    assert len(manifest["metadata"]["annotations"]["osdc.io/create-attempt"]) == 32
    assert [c[0] for c in calls] == (
        ["POST", "GET", "DELETE"] if outcome in ("owned", "delete-fails") else ["POST", "GET"]
    )
    if calls[-1][0] == "DELETE":
        assert calls[-1][1] == {"propagationPolicy": "Background", "preconditions": {"uid": "original-uid"}}
