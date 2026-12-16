# A private app-server and a terminal client. The observer speaks the real
# WebSocket protocol. The mock TUI uses lines over the same Unix socket.
import asyncio
import base64
import hashlib
import json
import os
import signal
import socket
import stat
import struct
import sys

history = []
user = {"type": "userMessage", "id": "u", "content": [{"type": "text", "text": "begin"}]}
tool = {"type": "commandExecution", "id": "tool", "command": "echo ok", "aggregatedOutput": "ok"}
turn = {"id": "turn", "status": "inProgress", "items": [user]}
observer = screen = None
refused = joined = 0
request = {"id": 991, "method": "item/commandExecution/requestApproval",
           "params": {"threadId": "parent", "turnId": "turn", "itemId": "tool",
                      "startedAtMs": 1, "command": "APPROVAL PAYLOAD"}}
report = {"screen_replies": [], "observer_replies": []}
saved_thread = os.environ.get("STANDIN_THREAD_ID")


def save_report():
    if path := os.environ.get("STANDIN_REPORT"):
        with open(path, "w") as f:
            json.dump(report, f)



async def message(reader):
    header, length = await reader.readexactly(2)
    length &= 127
    if length == 126:
        length = int.from_bytes(await reader.readexactly(2), 'big')
    if length == 127:
        length = int.from_bytes(await reader.readexactly(8), 'big')
    mask = await reader.readexactly(4)
    body = await reader.readexactly(length)
    if header != 0x81:
        raise EOFError()
    return json.loads(bytes(b ^ mask[i % 4] for i, b in enumerate(body)))


def send(writer, value):
    data = json.dumps(value).encode()
    header = bytes([129, len(data)]) if len(data) < 126 else b'\x81\x7e' + struct.pack('!H', len(data))
    writer.write(header + data)


def notify(method, **fields):
    send(observer, {"method": method, "params": {"threadId": "parent", "turnId": "turn", **fields}})


async def stream_benchmark(writer):
    tick = 0
    while not writer.is_closing():
        tick += 1
        notify("item/agentMessage/delta", itemId="bench", delta=f"tick {tick} ")
        await writer.drain()
        await asyncio.sleep(0.05)


async def serve(reader, writer):
    global screen, observer, refused, joined
    try:
        line = await reader.readline()
        if line == b'TUI\n':
            screen = writer
            if refused:
                screen.write(b'ready to type\n')
            while line := await reader.readline():
                key = line.decode().strip()
                if key == 'begin':
                    history.extend([{"id": "earlier", "status": "completed", "items": [
                        {"type": "reasoning", "id": "r", "summary": ["earlier thought"]},
                        {"type": "hookPrompt", "id": "h", "fragments": ["SYSTEM INSTRUCTIONS"]},
                    ]}, turn])
                elif key.startswith('route ') and os.environ.get('STANDIN_GATEWAY'):
                    from provider_standin import turn as provide
                    model, effort, prompt = json.loads(key[6:])
                    answer = provide("codex", model, effort, prompt)
                    user["content"][0]["text"] = prompt
                    turn["items"].append({"type": "agentMessage", "id": "receipt", "text": answer["result"]})
                    turn["status"] = "completed"
                    history.append(turn)
                elif key.startswith('{'):
                    reply = json.loads(key)
                    report["screen_replies"].append(reply)
                    save_report()
                    assert reply == {"id": request["id"], "result": {"decision": "accept"}}
                    assert len(report["screen_replies"]) == 1
                    screen.write(b'approval answered on screen\n')
                    notify("item/completed", item=tool)
                    turn["items"].append(tool)
                    notify("item/agentMessage/delta", itemId="msg", delta="second")
                    screen.write(b'second\n')
                    turn['status'] = 'completed'
                    notify("turn/completed", turn=turn)
                elif key == 'disconnect':
                    observer.close()
                    screen.write(b'still here\n')
                else:
                    screen.write(f'heard {key}\n'.encode())
            return
        assert line.startswith(b'GET ')
        headers = (await reader.readuntil(b'\r\n\r\n')).decode().split('\r\n')
        nonce = next(h.split(':', 1)[1].strip() for h in headers if h.lower().startswith('sec-websocket-key:'))
        accept = base64.b64encode(hashlib.sha1((nonce + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').encode()).digest())
        writer.write(b'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + b'\r\n\r\n')
        while True:
            msg = await message(reader)
            method = msg.get("method")
            if method == "initialized":
                continue
            if method == "initialize":
                assert not msg['params']['capabilities'].get('requiredHumanApproval')
                result = {}
            elif method == "thread/loaded/list":
                result = {"data": [saved_thread] if saved_thread else ["parent", "child"]}
            elif method == "thread/resume" and saved_thread:
                assert msg["params"] == {"threadId": saved_thread}
                result = {"thread": {"id": saved_thread, "turns": []}}
            elif method == "thread/read":
                result = {"thread": {"id": msg["params"]["threadId"], "parentThreadId": None if msg["params"]["threadId"] == "parent" else "parent"}}
            elif method == "thread/resume":
                assert msg["params"] == {"threadId": "parent"}
                if not history:
                    refused += 1
                    if screen:
                        screen.write(b'ready to type\n')
                    send(writer, {"id": msg["id"], "error": {"code": -32600, "message": "no rollout found for thread id parent"}})
                    continue
                observer = writer
                # An item notification races the resume response with its snapshot.
                notify("item/completed", item=user)
                notify("item/reasoning/summaryTextDelta", turnId="earlier", itemId="r", delta="duplicate")
                result = {"thread": {"id": "parent", "historyMode": "paginated", "turns": []}}
            elif method == "thread/turns/list":
                assert msg["params"]["sortDirection"] == "asc" and msg["params"]["itemsView"] == "full"
                cursor = msg["params"]["cursor"]
                assert cursor in (None, "page-two")
                result = ({"data": history[:1], "nextCursor": "page-two"} if cursor is None
                          else {"data": history[1:], "nextCursor": None})
            else:
                report["observer_replies"].append(msg)
                save_report()
                if screen:
                    screen.write(b'OBSERVER SENT UNEXPECTED REPLY\n')
                raise AssertionError(msg)
            send(writer, {"id": msg["id"], "result": result})
            if method == "thread/turns/list" and result["nextCursor"] is None:
                joined += 1
                if os.environ.get("STANDIN_GATEWAY"):
                    continue
                if os.environ.get("BENCH_TIMES"):
                    await stream_benchmark(writer)
                    return
                if joined == 1:
                    send(writer, {"method": "item/agentMessage/delta", "params": {"threadId": "child", "delta": "CHILD SECRET"}})
                    notify("item/agentMessage/delta", itemId="msg", delta="first")
                    notify("item/future", future={"shape": True})
                    notify("item/started", item={**tool, "aggregatedOutput": None})
                    send(writer, request)
                    screen.write(b'first\n' + json.dumps(request).encode() + b'\n')
                else:
                    screen.write(b'observer rejoined\n')
    except (ConnectionError, EOFError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()


async def main(path):
    assert stat.S_IMODE(os.stat(os.path.dirname(path)).st_mode) == 0o700
    # Mirror a server which publishes an alias inside the private directory
    # but owns a physical socket elsewhere. Never unlink an unrelated path.
    physical = os.environ.get("STANDIN_PHYSICAL_SOCKET", path)
    shutdown = asyncio.Event()
    if os.environ.get("STANDIN_STALL"):
        signal.signal(signal.SIGINT, signal.SIG_IGN)
    else:
        asyncio.get_running_loop().add_signal_handler(signal.SIGINT, shutdown.set)
    report.update({"pid": os.getpid(), "socket": path})
    save_report()
    async with await asyncio.start_unix_server(serve, physical):
        if physical != path:
            os.symlink(physical, path)
        if saved_thread:
            # The restart test deliberately exits Dispatch without cleanup.
            owner = os.getppid()
            while os.getppid() == owner and not shutdown.is_set():
                await asyncio.sleep(0.025)
        else:
            await shutdown.wait()
    if os.path.exists(physical):
        os.unlink(physical)
    if physical != path:
        os.unlink(path)


if sys.argv[1:3] == ['app-server', '--listen']:
    assert len(sys.argv) == 4 and sys.argv[3].startswith('unix:///')
    asyncio.run(main(sys.argv[3][7:]))
elif '--remote' in sys.argv and os.environ.get('STANDIN_GATEWAY'):
    from provider_standin import codex_client
    codex_client(sys.argv[1:])
elif sys.argv[1:2] == ['--remote']:
    import select
    assert len(sys.argv) == 3 and sys.argv[2].startswith('unix:///')
    sock = socket.socket(socket.AF_UNIX)
    sock.connect(sys.argv[2][7:])
    sock.sendall(b'TUI\n')
    approval_id = None
    pending = b""
    while True:
        ready, _, _ = select.select([sock, sys.stdin], [], [])
        if sock in ready:
            data = sock.recv(8192)
            if not data:
                break
            pending += data
            while b'\n' in pending:
                line, pending = pending.split(b'\n', 1)
                if line.startswith(b'{'):
                    question = json.loads(line)
                    assert question["method"] == "item/commandExecution/requestApproval"
                    approval_id = question["id"]
                    print("approval requested", flush=True)
                else:
                    os.write(1, line + b'\n')
        if sys.stdin in ready:
            line = sys.stdin.buffer.readline()
            if line.strip() == b'approve' and approval_id is not None:
                reply = {"id": approval_id, "result": {"decision": "accept"}}
                sock.sendall(json.dumps(reply).encode() + b'\n')
                approval_id = None
            else:
                sock.sendall(line)
else:
    print('ordinary invocation')
