#!/usr/bin/env -S python3 -IS
"""Protocol peer only. This fixture is never evidence of real model execution."""
import sys

# The adapter performs a separate, deadline-bound version probe.
if sys.argv[1:] == ["--version"]:
    print("codex-cli 0.142.5")
    sys.exit(0)

import json
import os
import pathlib
import time

assert sys.argv[1:4] == ["app-server", "--listen", "stdio://"]
mode = next((arg.split("=", 1)[1] for arg in sys.argv if arg.startswith("fixture=")), "normal")
log = pathlib.Path("calls.jsonl")


def emit(value):
    sys.stdout.write(json.dumps(value, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def record(value):
    with log.open("a") as output:
        output.write(json.dumps(value) + "\n")


def receive():
    line = sys.stdin.readline()
    if not line:
        return None
    message = json.loads(line)
    assert "jsonrpc" not in message
    record(message)
    return message


def reply(request, value):
    emit({"id": request["id"], "result": value})


def turn(status="inProgress"):
    return {"id": "turn-1", "items": [], "status": status, "error": None}


def thread(identity="thread-1"):
    return {
        "id": identity, "sessionId": "session-1", "cliVersion": "0.142.5",
        "cwd": os.getcwd(), "createdAt": 1, "updatedAt": 1, "ephemeral": False,
        "modelProvider": "fixture", "preview": "", "source": "appServer",
        "status": {"type": "idle"}, "turns": [],
    }


def thread_response(identity="thread-1"):
    return {
        "thread": thread(identity), "model": "fixture", "modelProvider": "fixture",
        "cwd": os.getcwd(), "approvalPolicy": "on-request", "approvalsReviewer": "user",
        "sandbox": {"type": "readOnly"},
    }


def prompt(request_id, method, **fields):
    emit({"id": request_id, "method": method, "params": {
        "threadId": "thread-1", "turnId": "turn-1", "itemId": "item-1", **fields,
    }})


def checkpoint(name, value):
    temporary = pathlib.Path(name + ".tmp")
    temporary.write_text(json.dumps(value))
    temporary.replace(name)


def wait_for_gate(name):
    deadline = time.monotonic() + 10
    while not pathlib.Path(name).exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(name)
        time.sleep(0.005)


def event_burst(count, large=False):
    for index in range(count):
        delta = str(index) if not large else str(index) + ":" + "b" * (2 * 1024 * 1024)
        emit({"method": "item/agentMessage/delta", "params": {
            "threadId": "thread-1", "turnId": "turn-1", "itemId": "item-1", "delta": delta,
        }})


def backpressured_reply(invalidation):
    prompt(42, "item/tool/requestUserInput", questions=[{
        "id": "color", "header": "Color", "question": "Choose a color",
    }])
    # Read just one byte of the large reply. The rest must block on the real
    # subprocess pipe while the test confirms that its write remains pending.
    prefix = os.read(sys.stdin.fileno(), 1)
    assert prefix == b"{"
    checkpoint("reply-prefix.json", {"bytes": len(prefix), "complete_line": False})
    wait_for_gate("invalidate-reply")
    if invalidation == "resolved":
        emit({"method": "serverRequest/resolved", "params": {
            "threadId": "thread-1", "requestId": 42,
        }})
    elif invalidation == "turn":
        emit({"method": "turn/completed", "params": {
            "threadId": "thread-1", "turn": turn("completed"),
        }})
    elif invalidation == "item":
        emit({"method": "item/completed", "params": {
            "threadId": "thread-1", "turnId": "turn-1", "completedAtMs": 2,
            "item": {"id": "item-1", "type": "agentMessage", "text": "done"},
        }})
    else:
        raise AssertionError(invalidation)
    # The wire response has no adapter ordinal. A resumed old write would now
    # answer this replacement request, even though its local token is different.
    prompt(42, "item/tool/requestUserInput", turnId="turn-2", itemId="item-2", questions=[{
        "id": "color", "header": "Color", "question": "Replacement question",
    }])
    checkpoint("request-reused.json", {"request_id": 42, "invalidation": invalidation})
    wait_for_gate("resume-reading")
    received = len(prefix)
    complete_line = False
    while chunk := os.read(sys.stdin.fileno(), 65536):
        received += len(chunk)
        complete_line |= b"\n" in chunk
        assert received <= 4 * 1024 * 1024
    checkpoint("reply-drained.json", {"bytes": received, "complete_line": complete_line})
    sys.exit(0)


first = receive()
assert first["method"] == "initialize"
assert first["params"]["capabilities"]["experimentalApi"] is True
if mode == "init-error":
    sys.stderr.write("fixture rejected configuration\n")
    sys.stderr.flush()
    sys.exit(2)
if mode == "init-flood":
    # No consumer exists before spawn returns. Startup must still fail boundedly.
    event_burst(300)
reply(first, {
    "userAgent": "fixture", "codexHome": os.getcwd(),
    "platformFamily": "unix", "platformOs": "macos",
})
assert receive() == {"method": "initialized"}

held = []
while (message := receive()) is not None:
    method = message.get("method")
    if method == "thread/start":
        reply(message, thread_response())
    elif method == "thread/resume":
        reply(message, thread_response(message["params"]["threadId"]))
    elif method == "thread/read":
        if mode == "reorder":
            held.append(message)
            if len(held) == 2:
                for pending in reversed(held):
                    reply(pending, {"thread": thread(pending["params"]["threadId"])})
                held.clear()
        elif mode == "hang":
            pass
        else:
            reply(message, {"thread": thread(message["params"]["threadId"])})
            if mode == "flood":
                checkpoint("burst-read-replied.json", {"replied": True})
    elif method == "turn/start":
        if mode == "crash":
            sys.exit(19)
        elif mode == "malformed":
            sys.stdout.write("{broken\n")
            sys.stdout.flush()
        elif mode == "oversize":
            sys.stdout.write("x" * (4 * 1024 * 1024 + 1))
            sys.stdout.flush()
        elif mode == "bad-result":
            reply(message, {"turn": {"id": "missing-status"}})
        elif mode == "wrong-id":
            emit({"id": "someone-else", "result": {}})
        elif mode == "rpc-error":
            emit({"id": message["id"], "error": {"code": -32001, "message": "missing configuration"}})
        elif mode == "hang":
            pass
        elif mode == "close-hang":
            time.sleep(30)
        elif mode == "flood":
            event_burst(300)
            # Both results are behind more than one full event queue. The peer
            # keeps servicing stdin while the adapter is backpressured on stdout.
            reply(message, {"turn": turn()})
            emit({"method": "turn/completed", "params": {
                "threadId": "thread-1", "turn": turn("completed"),
            }})
            checkpoint("burst-written.json", {"events": 301})
        elif mode == "event-bytes":
            # Each line fits 4 MiB. Eight retained deltas exceed 16 MiB while
            # remaining far below the event-count limit.
            event_burst(8, large=True)
        elif mode == "diagnostics":
            sys.stderr.write("d" * 100000)
            sys.stderr.flush()
            reply(message, {"turn": turn()})
        elif mode.startswith("reply-backpressure-"):
            reply(message, {"turn": turn()})
            backpressured_reply(mode.removeprefix("reply-backpressure-"))
        else:
            reply(message, {"turn": turn()})
            if mode in ("approval", "expired", "reuse"):
                prompt("approval-1", "item/commandExecution/requestApproval", startedAtMs=1,
                       command="pwd", availableDecisions=["accept", "decline", "cancel"])
                if mode == "expired":
                    emit({"method": "turn/completed", "params": {"threadId": "thread-1", "turn": turn("completed")}})
            elif mode == "questions":
                prompt(42, "item/tool/requestUserInput", questions=[{
                    "id": "color", "header": "Color", "question": "Choose a color",
                    "options": [{"label": "Blue", "description": "Use blue"}],
                }])
            elif mode == "permissions":
                prompt(43, "item/permissions/requestApproval", startedAtMs=1, cwd=os.getcwd(),
                       permissions={"network": {"enabled": True}})
            elif mode == "file":
                prompt(44, "item/fileChange/requestApproval", startedAtMs=1)
            elif mode == "unsupported":
                prompt(45, "item/tool/call", tool="unknown", arguments={})
            elif mode == "stream":
                context = {"threadId": "thread-1", "turnId": "turn-1", "itemId": "item-1"}
                emit({"method": "item/reasoning/summaryTextDelta", "params": {
                    **context, "delta": "partial", "summaryIndex": 2,
                }})
                emit({"method": "item/agentMessage/delta", "params": {**context, "delta": "partial"}})
                emit({"method": "item/completed", "params": {
                    "threadId": "thread-1", "turnId": "turn-1", "completedAtMs": 2,
                    "item": {"id": "item-1", "type": "agentMessage", "text": "authoritative", "phase": "final_answer"},
                }})
                emit({"method": "turn/completed", "params": {"threadId": "thread-1", "turn": turn("completed")}})
    elif method == "turn/steer":
        assert message["params"]["expectedTurnId"] == "turn-1"
        reply(message, {"turnId": "turn-1"})
    elif method == "turn/interrupt":
        assert message["params"]["turnId"] == "turn-1"
        reply(message, {})
        emit({"method": "turn/completed", "params": {"threadId": "thread-1", "turn": turn("interrupted")}})
    elif method is None:
        emit({"method": "serverRequest/resolved", "params": {"threadId": "thread-1", "requestId": message["id"]}})
        if mode == "reuse":
            mode = "approval"
            prompt("approval-1", "item/commandExecution/requestApproval", startedAtMs=2,
                   command="pwd", availableDecisions=["accept", "decline"])
    else:
        raise AssertionError(method)
