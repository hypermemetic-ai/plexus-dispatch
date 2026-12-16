"""Record launches and actual input on disposable Dispatch sessions only."""
import json
import os
from pathlib import Path
import sys

args = sys.argv[1:]
if args[:1] == ["app-server"]:
    if (Path(os.environ["HOME"]) / "offline").exists():
        sys.exit(1)
    server = Path(__file__).with_name("codex_standin.py")
    os.execv(sys.executable, [sys.executable, "-B", server, *args])
if args[:2] == ["plugin", "validate"]:
    assert (Path(args[2]) / "hooks" / "register.mjs").is_file()
    sys.exit(0)

if args[:1] == ["--remote"]:
    kind = "code"
    flags = args[2:]
    assert not flags or flags == ["resume", os.environ["STANDIN_THREAD_ID"]]
    native = flags[1] if flags else os.environ["STANDIN_THREAD_ID"]
    resumed = bool(flags)
else:
    kind = "interactive" if "--plugin-dir" in args else "chat"
    resumed = "--resume" in args
    flag = "--resume" if resumed else "--session-id"
    native = args[args.index(flag) + 1]
    if kind == "interactive":
        assert Path(os.environ["PLEXUS_DISPATCH_CLAUDE_SOCKET"]).is_socket()
    else:
        assert "--print" in args
    if "--model" in args:
        assert args[:6] == ["--model", "local-alias", "--effort", "high", "--permission-mode", "plan"]
        assert os.environ["ANTHROPIC_API_KEY"] == "fixture-only"
    else:
        assert "ANTHROPIC_API_KEY" not in os.environ


def record(value):
    with (Path(os.environ["HOME"]) / kind).open("a") as log:
        print(json.dumps(value), file=log)


record(["resume" if resumed else "start", native, "--model" in args])
for line in sys.stdin:
    if kind != "chat":
        text = line.strip().removeprefix("\x1b[200~").removesuffix("\x1b[201~")
    else:
        text = json.loads(line)["message"]["content"][0]["text"]
    record(["prompt", text])
    if text == "exit":
        break
