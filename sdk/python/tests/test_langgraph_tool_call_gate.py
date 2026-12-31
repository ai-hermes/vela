"""Exercise the standalone tool gate in a checkpointed LangGraph tool node."""

from __future__ import annotations

import json
import tempfile
import unittest

from vela_runtime_sdk import FileStateStore, HttpError, InputRequest
from vela_runtime_sdk.tool_call_policy import ToolCallPolicy

try:
    import langchain_openai  # noqa: F401
    import langgraph  # noqa: F401
except ImportError:
    HAVE_LANGGRAPH = False
else:
    HAVE_LANGGRAPH = True
    from langchain_core.messages import AIMessage, ToolMessage
    from langgraph.graph import END, START, StateGraph
    from langgraph.types import Command

    from vela_langgraph_adapter.checkpoint import StateStoreCheckpointSaver
    from vela_langgraph_adapter.graph import AgentState
    from vela_langgraph_adapter.tool_call_gate import LangGraphToolCallGate
    from vela_langgraph_adapter.tool_policy import resolve_tool_policy


@unittest.skipUnless(HAVE_LANGGRAPH, "LangGraph dependencies are optional")
class LangGraphToolCallGateTests(unittest.TestCase):
    registry = {"mcp_memory_save": "mcp:memory/save", "write": "write"}
    config = {"configurable": {"thread_id": "1"}}

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = directory.name
        self.executed = []

    def build(self, selectors, *, tool_policy=None, approval_tools=(), durable_pending=True):
        store = FileStateStore(self.root)
        pin = ToolCallPolicy.from_dict({
            "hookId": "4af120f8-884e-47a2-a8c3-a76293f5a7bc",
            "generation": 1,
            "selectors": selectors,
        })
        gate = LangGraphToolCallGate(
            store, 1, self.registry, call_policy=pin,
            tool_policy=tool_policy, approval_tools=approval_tools, durable_pending=durable_pending,
        )

        def tools_node(state):
            message = state["messages"][-1]
            return {"messages": [
                gate.run_tool(
                    call["id"], f"{message.id}:{index}", call["name"], call["args"], self.execute,
                )
                for index, call in enumerate(message.tool_calls)
            ]}

        builder = StateGraph(AgentState)
        builder.add_node("tools", tools_node)
        builder.add_edge(START, "tools")
        builder.add_edge("tools", END)
        return gate, builder.compile(checkpointer=StateStoreCheckpointSaver(store))

    def execute(self, arguments):
        self.executed.append(arguments)
        return arguments["text"]

    def start(self, graph, *names):
        calls = [{
            "id": f"provider-{index}", "name": name, "args": {"text": f"original-{index}"},
        } for index, name in enumerate(names)]
        return graph.invoke(
            {"messages": [AIMessage(id="turn-1", content="", tool_calls=calls)]},
            self.config, durability="sync",
        )

    def resume(self, graph):
        return graph.invoke(Command(resume=True), self.config, durability="sync")

    def test_hook_then_manual_approval_survives_rebuild_and_preserves_arguments(self):
        def reopen():
            return self.build(["mcp:memory/*"], approval_tools=["mcp_memory_save"])

        gate, graph = reopen()
        paused = self.start(graph, "mcp_memory_save")
        hook, = gate.pending_inputs()
        self.assertEqual(paused["__interrupt__"][0].value, hook)
        self.assertEqual(hook["kind"], "approval")
        self.assertEqual(self.executed, [])
        self.assertEqual(self.resume(graph)["__interrupt__"][0].value, hook)
        approve_hook = InputRequest("hook", "approve", {}, hook["id"])
        receipt = gate.apply_input(approve_hook)

        gate, graph = reopen()
        self.assertEqual(gate.apply_input(approve_hook), receipt)
        paused = self.resume(graph)
        manual, = gate.pending_inputs()
        self.assertEqual(paused["__interrupt__"][0].value, manual)
        self.assertEqual(manual["kind"], "tool_approval")
        self.assertNotEqual(manual["id"], hook["id"])
        self.assertEqual(manual["callId"], hook["callId"])
        self.assertEqual(manual["callIdentity"], hook["callIdentity"])
        self.assertEqual(manual["arguments"], {"text": "original-0"})
        self.assertEqual(self.executed, [])
        for payload in ({"arguments": {}}, {"arguments": {"text": "changed"}}, {"extra": True}):
            with self.subTest(payload=payload):
                with self.assertRaises(HttpError) as error:
                    gate.apply_input(InputRequest("manual", "approve", payload, manual["id"]))
                self.assertEqual(error.exception.status, 400)
        self.assertEqual(gate.pending_inputs(), [manual])

        gate, graph = reopen()
        approve_manual = InputRequest("manual", "approve", {}, manual["id"])
        gate.apply_input(approve_manual)
        message = self.resume(graph)["messages"][-1]
        self.assertIsInstance(message, ToolMessage)
        self.assertEqual((message.tool_call_id, message.content), ("provider-0", "original-0"))
        self.assertEqual(self.executed, [{"text": "original-0"}])
        self.assertEqual(gate.pending_inputs(), [])

    def test_exact_alias_hook_allow_executes_and_later_interrupt_replays_result(self):
        selectors = ["mcp_memory_save", "write"]
        gate, graph = self.build(selectors)
        self.start(graph, "mcp_memory_save", "write")
        first, = gate.pending_inputs()
        self.assertEqual((first["name"], first["kind"]), ("mcp_memory_save", "approval"))
        approve_first = InputRequest("allow-1", "approve", {}, first["id"])
        first_receipt = gate.apply_input(approve_first)
        self.resume(graph)
        second, = gate.pending_inputs()
        self.assertEqual((second["name"], second["kind"]), ("write", "approval"))
        self.assertEqual(self.executed, [{"text": "original-0"}])

        gate, graph = self.build(selectors)
        self.assertEqual(gate.apply_input(approve_first), first_receipt)
        for key, target in (("allow-1", second["id"]), ("another-key", first["id"])):
            with self.assertRaises(HttpError) as error:
                gate.apply_input(InputRequest(key, "approve", {}, target))
            self.assertEqual(error.exception.status, 409)
        with self.assertRaises(HttpError) as error:
            gate.apply_input(InputRequest("wrong-kind", "result", {"output": "invalid"}, first["id"]))
        self.assertEqual(error.exception.status, 400)
        gate.apply_input(InputRequest("allow-2", "approve", {}, second["id"]))
        messages = self.resume(graph)["messages"][1:]
        self.assertEqual([(m.tool_call_id, m.content) for m in messages], [
            ("provider-0", "original-0"), ("provider-1", "original-1"),
        ])
        self.assertEqual(self.executed, [{"text": "original-0"}, {"text": "original-1"}])

    def test_static_deny_short_circuits_hook_and_manual_approval(self):
        tool_policy = resolve_tool_policy(
            b'{"toolConfig":{"allow":["mcp:memory/*"],"deny":["mcp:memory/save"]},'
            b'"approvalConfig":{"tools":["mcp_memory_save"]}}', self.registry, frozenset(),
        )
        gate, graph = self.build(["mcp:memory/*"], tool_policy=tool_policy)
        result = self.start(graph, "mcp_memory_save")
        self.assertNotIn("__interrupt__", result)
        self.assert_tool_denied(result["messages"][-1], "provider-0")
        self.assertEqual(gate.pending_inputs(), [])
        self.assertEqual(self.executed, [])

    def test_hook_reject_and_expiry_skip_manual_approval_and_execution(self):
        gate, graph = self.build(["mcp:memory/save", "write"], approval_tools=self.registry)
        self.start(graph, "mcp_memory_save", "write")
        hook, = gate.pending_inputs()
        self.assertEqual(hook["name"], "mcp_memory_save")
        gate.apply_input(InputRequest("deny", "reject", {"reason": "internal reason"}, hook["id"]))
        self.resume(graph)
        other, = gate.pending_inputs()
        self.assertEqual((other["kind"], other["name"]), ("approval", "write"))
        gate.apply_input(InputRequest("expire", "error", {"code": "expired", "message": "expired"}, other["id"]))
        messages = self.resume(graph)["messages"][1:]
        self.assertEqual(len(messages), 2)
        for index, message in enumerate(messages):
            self.assert_tool_denied(message, f"provider-{index}")
        self.assertEqual(gate.pending_inputs(), [])
        self.assertEqual(self.executed, [])

    def assert_tool_denied(self, message, call_id):
        self.assertIsInstance(message, ToolMessage)
        self.assertEqual((message.tool_call_id, message.status), (call_id, "error"))
        self.assertEqual(json.loads(message.content), {
            "error": {"code": "tool_denied", "message": "Tool call denied by policy."},
        })

    def test_manual_only_approval_can_change_arguments(self):
        gate, graph = self.build(["mcp:memory/*"], approval_tools=["write"])
        self.start(graph, "write")
        manual, = gate.pending_inputs()
        self.assertEqual(manual["kind"], "tool_approval")
        gate.apply_input(InputRequest("edit", "approve", {"arguments": {"text": "changed"}}, manual["id"]))
        self.assertEqual(self.resume(graph)["messages"][-1].content, "changed")
        self.assertEqual(self.executed, [{"text": "changed"}])

    def test_hook_matching_fails_closed_without_durable_pending(self):
        gate, graph = self.build(["mcp:memory/*"], durable_pending=False)
        result = self.start(graph, "mcp_memory_save", "write")
        self.assertNotIn("__interrupt__", result)
        blocked, allowed = result["messages"][1:]
        self.assertEqual(json.loads(blocked.content)["error"]["code"], "approval_required")
        self.assertEqual(allowed.content, "original-1")
        self.assertEqual(gate.pending_inputs(), [])
        self.assertEqual(self.executed, [{"text": "original-1"}])

    def test_started_tool_with_no_committed_result_is_not_reexecuted_on_rebuild(self):
        gate, graph = self.build(["write"])
        self.start(graph, "write")
        pending, = gate.pending_inputs()
        gate.apply_input(InputRequest("allow", "approve", {}, pending["id"]))

        execute = self.execute

        def interrupted(arguments):
            execute(arguments)
            raise RuntimeError("result lost")

        self.execute = interrupted
        with self.assertRaisesRegex(RuntimeError, "result lost"):
            self.resume(graph)

        self.execute = execute
        gate, graph = self.build(["write"])
        message = graph.invoke(None, self.config, durability="sync")["messages"][-1]
        self.assertEqual(message.status, "error")
        self.assertEqual(json.loads(message.content)["error"]["code"], "interrupted")
        self.assertEqual(gate.pending_inputs(), [])
        self.assertEqual(self.executed, [{"text": "original-0"}])
