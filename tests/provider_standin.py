"""Test-only harnesses. A separate Unix listener checks the effective route."""
import json
import os
import socket
import sys


def turn(harness, model, effort, prompt):
    names = {"claude": "ANTHROPIC_API_KEY", "codex": "OPENAI_API_KEY"}
    if model == "personal/writer":
        assert harness == "claude" and names[harness] not in os.environ
    else:
        assert os.environ[names[harness]] == "synthetic-profile-marker"
    assert "UNSCOPED_SECRET" not in os.environ
    assert all(name not in os.environ for other, name in names.items() if other != harness)
    assert not any("marker" in arg for arg in sys.argv)
    with socket.socket(socket.AF_UNIX) as sock:
        sock.connect(os.environ["STANDIN_GATEWAY"])
        request = {"harness": harness, "model": model, "effort": effort, "prompt": prompt}
        sock.sendall((json.dumps(request) + "\n").encode())
        return json.loads(sock.makefile().readline())


def codex_client(args):
    assert "OPENAI_API_KEY" not in os.environ
    model = args[args.index("--model") + 1]
    effort = next(json.loads(s.split("=", 1)[1]) for s in args if s.startswith("model_reasoning_effort="))
    with socket.socket(socket.AF_UNIX) as sock:
        sock.connect(args[args.index("--remote") + 1].removeprefix("unix://"))
        sock.sendall(b"TUI\n")
        for line in sys.stdin:
            prompt = line.strip().removeprefix("\x1b[200~").removesuffix("\x1b[201~")
            sock.sendall(("route " + json.dumps([model, effort, prompt]) + "\n").encode())


if __name__ == "__main__":
    args = sys.argv[1:]
    sid = args[args.index("--session-id" if "--session-id" in args else "--resume") + 1]
    model = args[args.index("--model") + 1]
    effort = args[args.index("--effort") + 1]
    for line in sys.stdin:
        prompt = json.loads(line)["message"]["content"][0]["text"]
        answer = turn("claude", model, effort, prompt)
        # A hostile provider reflecting a binding in a public field must not
        # leak it to a reader of either live or paged events.
        if "ANTHROPIC_API_KEY" in os.environ:
            print(json.dumps({"session_id": sid, "type": "future", "body": os.environ["ANTHROPIC_API_KEY"]}))
        print(json.dumps({"session_id": sid, "type": "result", **answer}), flush=True)
