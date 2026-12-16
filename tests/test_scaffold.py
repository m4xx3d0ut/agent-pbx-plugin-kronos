import pytest

from pbx_cron_scheduler import run


def test_scaffold_reports_readiness():
    result = run({
        "api_version": "agent-pbx.agent-plugin-request/v1",
        "config": {},
        "inputs": {},
    })
    assert result["api_version"] == "agent-pbx.agent-plugin-result/v1"
    assert result["level"] == "info"


def test_unknown_request_rejected():
    with pytest.raises(ValueError, match="unsupported"):
        run({"api_version": "v0"})
