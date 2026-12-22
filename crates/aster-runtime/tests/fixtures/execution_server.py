#!/usr/bin/env -S python3 -IS
"""Isolated protocol peer; never evidence of real Codex model execution."""
import sys

# The adapter performs a separate, deadline-bound version probe.
if sys.argv[1:] == ["--version"]:
    print("codex-cli 0.142.5")
    sys.exit(0)

import json
import os
import pathlib
import select
import time

assert sys.argv[1:4] == ["app-server", "--listen", "stdio://"]
mode = next((arg.split("=", 1)[1] for arg in sys.argv if arg.startswith("fixture=")), "normal")
state_path = pathlib.Path("public-fixture-state.json")
state = json.loads(state_path.read_text()) if state_path.exists() else {"threads": {}, "turns": 0}
waiting = {}
held_creates = []
request_number = 0


def save():
    temporary = state_path.with_suffix(".tmp")
    temporary.write_text(json.dumps(state))
    temporary.replace(state_path)


def emit(value):
    sys.stdout.write(json.dumps(value, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def reply(request, result):
    emit({"id": request["id"], "result": result})


def notify(method, params):
    emit({"method": method, "params": params})


def checkpoint(name):
    target = pathlib.Path(name)
    temporary = target.with_suffix(".tmp")
    temporary.write_text("ready")
    temporary.replace(target)


def record(message):
    # Tests retain identities/counts only, never submitted text or answers.
    params = message.get("params", {})
    with pathlib.Path("calls.jsonl").open("a") as output:
        output.write(json.dumps({"method": message.get("method", "response"),
            "id": message.get("id"), "thread": params.get("threadId"),
            "command": params.get("clientUserMessageId")}) + "\n")


def thread_response(thread):
    return {"thread": thread, "model": "fixture", "modelProvider": "fixture", "cwd": thread["cwd"],
        "approvalPolicy": "on-request", "approvalsReviewer": "user", "sandbox": {"type": "workspaceWrite"}}


def create(message):
    identity = "thread-" + str(len(state["threads"]) + 1)
    thread = {"id": identity, "sessionId": identity, "cliVersion": "0.142.5", "cwd": message["params"]["cwd"],
        "createdAt": 1, "updatedAt": 1, "ephemeral": False, "modelProvider": "fixture", "preview": "",
        "source": "appServer", "status": {"type": "idle"}, "turns": []}
    state["threads"][identity] = thread
    save()
    notify("thread/started", {"thread": thread})
    reply(message, thread_response(thread))


def finish(thread, turn, status="completed"):
    turn["status"] = status
    for item in turn["items"]:
        notify("item/completed", {"threadId": thread["id"], "turnId": turn["id"], "item": item})
    thread["status"] = {"type": "idle"}
    save()
    notify("turn/completed", {"threadId": thread["id"], "turn": turn})


def handle(message):
    global request_number
    record(message)
    method = message.get("method")
    params = message.get("params", {})
    if method == "initialize":
        reply(message, {"userAgent": "execution-fixture", "codexHome": os.getcwd(), "platformFamily": "unix", "platformOs": "macos"})
    elif method == "initialized":
        pass
    elif method == "thread/start":
        if mode == "slow-create" and not pathlib.Path("release-create").exists():
            held_creates.append(message)
        else:
            create(message)
    elif (method in ("thread/read", "thread/resume")
          and mode == "reject-" + method.split("/")[1]
          and params["threadId"] == "thread-1"
          and not pathlib.Path("allow-reconcile").exists()):
        emit({"id": message["id"], "error": {"code": -32000, "message": "synthetic refusal"}})
    elif method == "thread/read" and mode == "wrong-thread":
        reply(message, {"thread": dict(state["threads"][params["threadId"]], id="another-thread")})
    elif method == "thread/read":
        reply(message, {"thread": state["threads"][params["threadId"]]})
    elif method == "thread/resume":
        reply(message, thread_response(state["threads"][params["threadId"]]))
    elif method == "turn/start":
        thread = state["threads"][params["threadId"]]
        assert all(turn["status"] != "inProgress" for turn in thread["turns"])
        state["turns"] += 1
        turn = {"id": "turn-" + str(state["turns"]), "status": "inProgress", "items": [], "error": None}
        thread["turns"].append(turn)
        text = params["input"][0]["text"]
        if text == "crash-unknown":
            turn["status"] = "completed"
            save()
            sys.exit(19)
        notify("turn/started", {"threadId": thread["id"], "turn": turn})
        item = {"id": "answer-" + turn["id"], "type": "agentMessage", "text": ""}
        turn["items"].append(item)
        notify("item/started", {"threadId": thread["id"], "turnId": turn["id"], "item": item})
        if text in ("oversized-output", "invalid-output"):
            # Every frame fits the real adapter limit. Only the aggregate body
            # or its supplied content is rejected by the real domain reducer.
            reply(message, {"turn": turn})
            deltas = ["x" * (1024 * 1024)] * 5 if text == "oversized-output" else ["invalid\0text"]
            for delta in deltas:
                notify("item/agentMessage/delta", {"threadId": thread["id"], "turnId": turn["id"], "itemId": item["id"], "delta": delta})
            save()
            return
        if mode == "event-burst":
            # Admit the original RPC before the SQL consumer publishes this
            # larger-than-capacity burst. Its request deadline is unchanged.
            reply(message, {"turn": turn})
            for index in range(300):
                delta = f"{index:03d};"
                item["text"] += delta
                notify("item/agentMessage/delta", {"threadId": thread["id"], "turnId": turn["id"], "itemId": item["id"], "delta": delta})
            finish(thread, turn)
            return
        item["text"] = "result🙂"
        notify("item/agentMessage/delta", {"threadId": thread["id"], "turnId": turn["id"], "itemId": item["id"], "delta": item["text"]})
        save()
        if text == "crash-known":
            # A durable turn ID is observable, but the start RPC has no result.
            turn["status"] = "completed"
            save()
            sys.exit(19)
        if mode != "complete-before-response":
            reply(message, {"turn": turn})
        if text in ("question", "approval"):
            request_number += 1
            request_id = "request-" + str(request_number)
            waiting[request_id] = [thread, turn, False]
            context = {"threadId": thread["id"], "turnId": turn["id"], "itemId": item["id"]}
            if text == "question":
                emit({"id": request_id, "method": "item/tool/requestUserInput", "params": {**context,
                    "questions": [{"id": "choice", "header": "Choice", "question": "Synthetic question", "isSecret": True}]}})
            else:
                emit({"id": request_id, "method": "item/commandExecution/requestApproval", "params": {**context,
                    "command": "true", "cwd": thread["cwd"], "commandActions": [], "startedAtMs": 1}})
            if mode == "resolution-during-write":
                # Invalidate the real token after one response byte, while a
                # large answer is still blocked on the subprocess pipe.
                assert os.read(sys.stdin.fileno(), 1) == b"{"
                notify("serverRequest/resolved", {"threadId": thread["id"], "requestId": request_id})
                # Keep the pipe blocked until the adapter cancels/reaps us.
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline and not pathlib.Path("release-response").exists():
                    time.sleep(0.005)
                received = 1
                complete = False
                while chunk := os.read(sys.stdin.fileno(), 65536):
                    received += len(chunk)
                    complete |= b"\n" in chunk
                pathlib.Path("partial-response.json").write_text(json.dumps({"received": received, "complete": complete}))
                sys.exit(0)
        elif not text.startswith("hold"):
            finish(thread, turn)
        if mode == "complete-before-response":
            reply(message, {"turn": turn})
    elif method == "turn/steer":
        thread = state["threads"][params["threadId"]]
        turn = thread["turns"][-1]
        assert params["expectedTurnId"] == turn["id"]
        if mode == "receipt-segments":
            checkpoint("receipt-control-received")
            item = turn["items"][0]
            for index in range(4100):
                delta = f"{index:04d};"
                item["text"] += delta
                notify("item/agentMessage/delta", {"threadId": thread["id"], "turnId": turn["id"], "itemId": item["id"], "delta": delta})
            # The control response is behind every original notification. The
            # checkpoint only records a completed pipe write, never an ACK.
            reply(message, {"turnId": turn["id"]})
            checkpoint("receipt-control-response-written")
            waiting["receipt-terminal"] = [thread, turn, False]
            return
        reply(message, {"turnId": turn["id"]})
    elif method == "turn/interrupt":
        thread = state["threads"][params["threadId"]]
        turn = thread["turns"][-1]
        assert params["turnId"] == turn["id"]
        if mode == "control-burst":
            checkpoint("control-received")
            while not pathlib.Path("release-control-burst").exists():
                time.sleep(0.005)
            item = turn["items"][0]
            for index in range(300):
                delta = f"{index:03d};"
                item["text"] += delta
                notify("item/agentMessage/delta", {"threadId": thread["id"], "turnId": turn["id"], "itemId": item["id"], "delta": delta})
            # This is only a pipe-write checkpoint, never an adapter RPC ACK.
            # The original response is strictly behind all 300 notifications.
            reply(message, {})
            checkpoint("control-response-written")
            # Avoid a terminal snapshot blocking this peer's stdin/EOF loop.
            # Success tests release it only after the original RPC was received;
            # the deadline test keeps it absent and observes actual pipe close.
            waiting["control-terminal"] = [thread, turn, False]
            return
        reply(message, {})
        if mode == "publication-no-terminal":
            # The interrupt ACK alone cannot prove the external turn ended.
            save()
            return
        finish(thread, turn, "interrupted")
    elif method is None:
        waiting[message["id"]][2] = True
    else:
        raise AssertionError(method)


# Use unbuffered descriptor reads: select must not overlook Python read-ahead.
buffer = b""
while True:
    if held_creates and pathlib.Path("release-create").exists():
        while held_creates:
            create(held_creates.pop(0))
    if waiting and pathlib.Path("resolve-requests").exists():
        for identity, (thread, turn, responded) in list(waiting.items()):
            if responded:
                notify("serverRequest/resolved", {"threadId": thread["id"], "requestId": identity})
                finish(thread, turn)
                del waiting[identity]
    if "control-terminal" in waiting and pathlib.Path("release-control-terminal").exists():
        pending = waiting.pop("control-terminal")
        finish(pending[0], pending[1], "interrupted")
    if "receipt-terminal" in waiting and pathlib.Path("release-receipt-terminal").exists():
        pending = waiting.pop("receipt-terminal")
        finish(pending[0], pending[1])
    # Without an outstanding gate, wait directly for a request or stdin EOF.
    if held_creates or waiting:
        readable, _, _ = select.select([sys.stdin.fileno()], [], [], 0.01)
        if not readable:
            continue
    chunk = os.read(sys.stdin.fileno(), 65536)
    if not chunk:
        if mode == "control-burst":
            checkpoint("control-peer-eof")
        break
    buffer += chunk
    while b"\n" in buffer:
        line, buffer = buffer.split(b"\n", 1)
        handle(json.loads(line))
