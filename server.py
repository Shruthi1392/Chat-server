#!/usr/bin/env python3
"""
Multi-Client Chat Server
- Thread-per-connection reader, per-client writer thread
- Central broadcast queue so slow clients don't block others
- NDJSON line-delimited protocol: one JSON object per line
"""

from __future__ import annotations
import argparse
import json
import logging
import queue
import signal
import socket
import sys
import threading
import time
from logging.handlers import RotatingFileHandler
from typing import Dict, Tuple

def now_ts() -> float:
    return time.time()

class Client:
    """Holds connection state and a dedicated writer thread."""
    def __init__(self, sock: socket.socket, addr: Tuple[str, int], name: str):
        self.sock = sock
        self.addr = addr
        self.name = name
        self.out_q: "queue.Queue[str | None]" = queue.Queue()
        self.alive = threading.Event()
        self.alive.set()
        self.writer_thread = threading.Thread(target=self._writer_loop, daemon=True)

    def start_writer(self) -> None:
        self.writer_thread.start()

    def send_json(self, obj: dict) -> None:
        line = json.dumps(obj, ensure_ascii=False) + "\n"
        self.out_q.put(line)

    def _writer_loop(self) -> None:
        try:
            while self.alive.is_set():
                line = self.out_q.get()
                if line is None:
                    break
                try:
                    self.sock.sendall(line.encode("utf-8"))
                except OSError:
                    break
        finally:
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass

    def close(self) -> None:
        self.alive.clear()
        self.out_q.put(None)


class ChatServer:
    def __init__(self, host: str, port: int, max_clients: int, log_file: str):
        self.host = host
        self.port = port
        self.max_clients = max_clients
        self.log_file = log_file

        self.clients: Dict[socket.socket, Client] = {}
        self.clients_lock = threading.Lock()
        self.broadcast_q: "queue.Queue[dict]" = queue.Queue()
        self.stop_event = threading.Event()
        self.log = logging.getLogger("chat")

    def _setup_logging(self) -> None:
        self.log.setLevel(logging.INFO)
        rot = RotatingFileHandler(self.log_file, maxBytes=5_000_000, backupCount=3)
        fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
        rot.setFormatter(fmt)
        self.log.addHandler(rot)
        con = logging.StreamHandler()
        con.setFormatter(fmt)
        self.log.addHandler(con)

    def start(self) -> None:
        self._setup_logging()
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(self.max_clients)
        self.sock = srv

        self.log.info(f"Server listening on {self.host}:{self.port} (max {self.max_clients})")

        # Broadcast loop: one thread fans messages out to all clients (non-blocking via per-client queues).
        threading.Thread(target=self._broadcast_loop, daemon=True).start()

        # Graceful shutdown on Ctrl-C
        def on_sigint(signum, frame):
            self.log.info("Shutting down...")
            self.stop_event.set()
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass
        signal.signal(signal.SIGINT, on_sigint)

        while not self.stop_event.is_set():
            try:
                csock, addr = self.sock.accept()
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(csock, addr), daemon=True).start()

        # Cleanup
        with self.clients_lock:
            for cl in list(self.clients.values()):
                cl.close()
        self.log.info("Server stopped.")

    def _handle_client(self, csock: socket.socket, addr: Tuple[str, int]) -> None:
        csock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        file_r = csock.makefile("r", encoding="utf-8", newline="\n")

        # Handshake: expect {"type":"hello","name":"..."}
        try:
            line = file_r.readline()
            if not line:
                csock.close()
                return
            obj = json.loads(line)
            if obj.get("type") != "hello":
                raise ValueError("First message must be type='hello'")
            proposed_name = str(obj.get("name") or f"User{addr[1]}")
        except Exception:
            try:
                csock.sendall((json.dumps({"type": "error", "msg": "Send a hello message first"}) + "\n").encode("utf-8"))
            except OSError:
                pass
            csock.close()
            return

        # Enforce capacity & ensure unique name
        with self.clients_lock:
            if len(self.clients) >= self.max_clients:
                try:
                    csock.sendall((json.dumps({"type": "error", "msg": "Server full"}) + "\n").encode("utf-8"))
                except OSError:
                    pass
                csock.close()
                return

            existing = {c.name for c in self.clients.values()}
            name = proposed_name
            base, i = proposed_name, 1
            while name in existing:
                name = f"{base}_{i}"
                i += 1

            client = Client(csock, addr, name)
            self.clients[csock] = client
            client.start_writer()

        self.log.info(f"{addr} connected as {name}")
        client.send_json({"type": "system", "msg": f"Welcome {name}!", "ts": now_ts()})
        client.send_json({"type": "users", "list": [c.name for c in self.clients.values()], "ts": now_ts()})
        self.broadcast_q.put({"type": "system", "msg": f"{name} joined", "ts": now_ts()})

        # Main receive loop
        try:
            for line in file_r:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    client.send_json({"type": "error", "msg": "Invalid JSON", "ts": now_ts()})
                    continue

                kind = obj.get("type")
                if kind == "chat":
                    msg = str(obj.get("msg", ""))
                    # Allow slash-commands sent as chat text
                    if msg.startswith("/"):
                        if msg.strip() == "/users":
                            client.send_json({"type": "users", "list": [c.name for c in self.clients.values()], "ts": now_ts()})
                        elif msg.strip() == "/quit":
                            break
                        else:
                            client.send_json({"type": "system", "msg": "Unknown command", "ts": now_ts()})
                        continue
                    event = {"type": "chat", "from": client.name, "msg": msg, "ts": now_ts()}
                    self.broadcast_q.put(event)
                    self.log.info(f"{client.name}@{addr}: {msg}")

                elif kind == "list":
                    client.send_json({"type": "users", "list": [c.name for c in self.clients.values()], "ts": now_ts()})
                elif kind == "quit":
                    break
                else:
                    client.send_json({"type": "error", "msg": "Unknown message type", "ts": now_ts()})

        except Exception as e:
            self.log.warning(f"{name} error: {e}")
        finally:
            with self.clients_lock:
                if csock in self.clients:
                    del self.clients[csock]
            client.close()
            try:
                file_r.close()
            except Exception:
                pass
            self.broadcast_q.put({"type": "system", "msg": f"{name} left", "ts": now_ts()})
            self.log.info(f"{name} disconnected")

    def _broadcast_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                event = self.broadcast_q.get(timeout=0.5)
            except queue.Empty:
                continue
            with self.clients_lock:
                targets = list(self.clients.values())
            for cl in targets:
                try:
                    cl.send_json(event)  # includes sender so clients rely on server echo
                except Exception:
                    pass


def main() -> None:
    p = argparse.ArgumentParser(description="Multi-Client Chat Server")
    p.add_argument("--host", default="0.0.0.0", help="Bind host/IP")
    p.add_argument("--port", type=int, default=5000)
    p.add_argument("--max-clients", type=int, default=200)
    p.add_argument("--log-file", default="server.log")
    args = p.parse_args()

    server = ChatServer(args.host, args.port, args.max_clients, args.log_file)
    server.start()

if __name__ == "__main__":
    main()
