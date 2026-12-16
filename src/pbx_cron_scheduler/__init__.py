"""Agent PBX Kronos author entry point."""


HOST_API_VERSION = "agent-pbx.kronos/v1"


def run(request: dict) -> dict:
    """Report scaffold readiness through the author contract."""
    if request["api_version"] != "agent-pbx.agent-plugin-request/v1":
        raise ValueError("unsupported request contract")
    return {
        "api_version": "agent-pbx.agent-plugin-result/v1",
        "level": "info",
        "summary": "Kronos package ready. Open the schedule with /kronos show.",
    }
