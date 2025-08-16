#!/usr/bin/env python3
"""
Simple terminal chat client
- One thread reads server messages and prints
- Main thread reads stdin and sends
- Relies on server echo so you always see your own messages
"""

import argparse
import json
import socket
import sys
import threading
import time

def send_json(sock: socket.socket, obj: dict) -> None:
    data = (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")
    sock.sendall(data)

def _recv_loop(sock: socket.socket, stop: threading.Event) -> None:
    file_r = sock.makefile("r", encoding="utf-8", newline="\n")
    try:
        for line in file_r:
            if stop.is_set():
                break
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                print("[!] Received invalid JSON:", line)
                continue

            t = obj.get("type")
            if t == "chat":
                print(f"[{obj.get('from')}] {obj.get('msg')}")
            elif t == "system":
                print(f"* {obj.get('msg')}")
            elif t == "users":
                users = ", ".join(obj.get("list", []))
                print(f"* Online: {users}")
            elif t == "error":
                print(f"! Error: {obj.get('msg')}")
            else:
                print(obj)
    except Exception as e:
        print(f"* Connection closed ({e})")
    finally:
        stop.set()

def main() -> None:
    ap = argparse.ArgumentParser(description="Chat client")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5000)
    ap.add_argument("--name", default=None)
    args = ap.parse_args()

    try:
        sock = socket.create_connection((args.host, args.port), timeout=10)
        sock.settimeout(None)
    except Exception as e:
        print("Failed to connect:", e)
        return

    name = args.name or f"User{int(time.time()) % 10000}"
    send_json(sock, {"type": "hello", "name": name})

    stop = threading.Event()
    threading.Thread(target=_recv_loop, args=(sock, stop), daemon=True).start()

    print(f"Connected to {args.host}:{args.port} as '{name}'. Type and press Enter.")
    print("Commands: /users to list online users, /quit to exit")

    try:
        for line in sys.stdin:
            if stop.is_set():
                break
            msg = line.rstrip("\n")
            if not msg:
                continue
            if msg == "/quit":
                send_json(sock, {"type": "quit"})
                break
            elif msg == "/users":
                send_json(sock, {"type": "list"})
            else:
                send_json(sock, {"type": "chat", "msg": msg})
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            sock.close()
        except OSError:
            pass
        print("Disconnected.")

if __name__ == "__main__":
    main()
