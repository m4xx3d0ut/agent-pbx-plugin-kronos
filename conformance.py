"""Small standard-library shape check for author fixtures."""
import json
import sys
from pathlib import Path


def verify(manifest, result):
    if manifest["api_version"] != "agent-pbx.agent-plugin/v1":
        raise ValueError("unsupported manifest version")
    if result["api_version"] != "agent-pbx.agent-plugin-result/v1":
        raise ValueError("unsupported result version")
    if result["level"] not in {"ok", "info", "warning", "error"}:
        raise ValueError("invalid severity")
    summary = result["summary"]
    if not isinstance(summary, str) or not 0 < len(summary) <= 500 or not summary.isprintable():
        raise ValueError("invalid summary")
    json.dumps(result, allow_nan=False)


if __name__ == "__main__":
    verify(*(json.loads(Path(name).read_text()) for name in sys.argv[1:]))
