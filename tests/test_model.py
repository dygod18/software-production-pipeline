from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest

from spp.model import Model


def test_model_wrapper_sends_structured_input_and_filters_secret_resembling_lines():
    model = Model({"base_url": "https://model.example.invalid/v1", "name": "model"}, {"SPP_MODEL_API_KEY": "example"})
    provider = MagicMock()
    response = provider.open.return_value.__enter__.return_value
    response.read.return_value = json.dumps({"choices": [{"message": {
        "content": json.dumps({"verdict": "PASS", "summary": "Structured review."}),
    }}]}).encode()
    with patch("spp.model.build_opener", return_value=provider):
        assert model.review(title="Update", diff="+api_key = 'not-for-model'\n")["verdict"] == "PASS"
    request = provider.open.call_args.args[0]
    assert request.full_url.endswith("/v1/chat/completions")
    assert request.get_header("Authorization") == "Bearer example"
    assert b"not-for-model" not in request.data
    assert b"[redacted]" in request.data


def test_model_cannot_replace_files_outside_its_frozen_inputs():
    model = Model({}, {})
    with patch.object(model, "_complete", return_value={"replacements": [
        {"path": "../outside.py", "content": "replace"},
    ]}):
        assert model.patch(failure={"status": "FAILED"}, files={"src/app.py": "original"}) == []


def test_bad_model_json_cannot_be_approved():
    model = Model({}, {})
    with patch.object(model, "_complete", return_value={"verdict": "APPROVED"}):
        assert model.review(title="Update", diff="+h = 1\n")["verdict"] == "INCONCLUSIVE"
    with pytest.raises(ValueError, match="credential"):
        model.preflight()


def test_preflight_prompt_identifies_json_to_compatible_providers():
    model = Model({}, {})
    with patch.object(model, "_complete", return_value={"ready": True}) as complete:
        assert model.preflight()["ok"]
    assert "JSON" in complete.call_args.args[0]
