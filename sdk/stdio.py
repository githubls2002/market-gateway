"""Private SDK pipe. Native libraries may print to stdout, so reserve a separate handle."""
import json
import os
import sys
import threading

_channel = os.fdopen(os.dup(1), "w", encoding="utf-8")
os.dup2(2, 1)
_output_lock = threading.Lock()


def send(**message):
    data = json.dumps(message, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    with _output_lock:
        _channel.write(data + "\n")
        _channel.flush()


def reply(command, result=None, error=None):
    send(rpc=command["rpc"], result=result, error=error)


config = json.loads(sys.stdin.readline())
