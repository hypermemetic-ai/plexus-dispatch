#!/usr/bin/python3
"""Small PTY stand-in copied into each test's temporary folder."""
import os
import signal
import sys
import tty

tty.setcbreak(0)

def say(text):
    print(text, flush=True)

with open("starts", "a") as starts:
    starts.write("started\n")

say("ready")
for line in sys.stdin:
    command = line.rstrip("\n")
    if command == "where":
        say("hi-42")
        say(os.getcwd())
    elif command == "size":
        cols, rows = os.get_terminal_size()
        say(f"{rows} {cols}")
    elif command == "jobs":
        for _ in range(2):
            if not os.fork():
                os.setpgid(0, 0)
                signal.pause()
                os._exit(0)
        say("jobs ready")
    elif command == "exit":
        say("last-words")
        sys.exit(3)
    elif command == "cursor":
        sys.stdout.write("\x1b[2J\x1b[3;1Hab\x1b[6n")
        sys.stdout.flush()
        reply = ""
        while not reply.endswith("R"):
            reply += sys.stdin.read(1)
        say("got" + reply[1:-1])
    elif command == "environment":
        with open("/proc/self/environ", "rb") as env:
            say("ENV=" + "|".join(sorted(value.decode() for value in env.read().split(b"\0") if value)))
        say("ARGS=" + repr(sys.argv[1:]))
    else:
        say("received=" + command)
