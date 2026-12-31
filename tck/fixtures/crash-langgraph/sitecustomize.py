"""Install blocking probes only in the TCK's local LangGraph server."""
import os
import sys
from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import urlsplit


def install(endpoint):
    from vela_langgraph_adapter import LangGraphAdapter, tools

    url = urlsplit(endpoint)

    def signal(point):
        connection = HTTPConnection(url.hostname, url.port, timeout=60)
        try:
            connection.request("POST", f"{url.path}/{point}", body=b"")
            if connection.getresponse().status != 204:
                raise RuntimeError(f"failed to record {point}")
        finally:
            connection.close()

    write = tools._LOCAL_EXECUTORS["write"]

    def observed_write(*args, **kwargs):
        signal("tool")
        result = write(*args, **kwargs)
        if not result.is_error:
            # The real write has closed its file. The graph has no result yet.
            signal("mutation")
        return result

    retain = LangGraphAdapter._retain_tool_result_locked

    def observed_retain(self, run, result, **kwargs):
        # _record_tool_result persists the execution before retaining history.
        if result["name"] == "write" and result["status"] == "done":
            signal("committed")
        return retain(self, run, result, **kwargs)

    tools._LOCAL_EXECUTORS["write"] = observed_write
    LangGraphAdapter._retain_tool_result_locked = observed_retain


if Path(sys.argv[0]).name == "langgraph_server.py":
    install(os.environ.pop("TCK_LANGGRAPH_PROBE"))
