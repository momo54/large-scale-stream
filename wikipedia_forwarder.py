#!/usr/bin/env python3
"""
Simple Wikimedia RecentChange SSE -> TCP socket forwarder.

Connects to https://stream.wikimedia.org/v2/stream/recentchange and forwards the `user` field
of each event as a single line to a TCP server (e.g. the Spark socket source).

This avoids the need for Kafka for quick experiments.
"""
import requests
import socket
import time
import json
import argparse
import threading


def sse_events(resp):
    """Yield event data strings from an SSE response (simple parser)."""
    data_buf = []
    for raw in resp.iter_lines(decode_unicode=True):
        if raw is None:
            continue
        line = raw.strip()
        if not line:
            # dispatch event
            if data_buf:
                yield "\n".join(data_buf)
                data_buf = []
            continue
        if line.startswith("data:"):
            data_buf.append(line[len("data:"):].lstrip())
        # ignore other fields (id:, event:, etc.)


DEFAULT_USER_AGENT = "wikipedia_forwarder/0.1 (+https://example.com; contact: you@example.com)"


def forward_client_mode(host, port, stream_url="https://stream.wikimedia.org/v2/stream/recentchange", user_agent=DEFAULT_USER_AGENT):
    sock = None
    while True:
        try:
            print(f"Connecting to TCP {host}:{port}...")
            sock = socket.create_connection((host, port))
            print("Connected to TCP sink.")

            headers = {"User-Agent": user_agent}
            with requests.get(stream_url, stream=True, timeout=60, headers=headers) as resp:
                try:
                    resp.raise_for_status()
                except requests.exceptions.HTTPError as e:
                    if resp.status_code == 403:
                        print("HTTP 403 Forbidden from stream endpoint. Wikimedia requires a descriptive User-Agent header.")
                        print("Use --user-agent to set a proper User-Agent (email/contact info). Example:")
                        print("  --user-agent \"my-app/0.1 (youremail@example.com)\"")
                    raise
                print(f"Connected to SSE {stream_url}")
                try:
                    for event_data in sse_events(resp):
                        try:
                            j = json.loads(event_data)
                        except Exception:
                            # skip parse errors
                            continue
                        # Try common fields for user
                        user = None
                        if isinstance(j, dict):
                            user = j.get("user") or j.get("user_text")
                            # some payloads may embed actor
                            actor = j.get("actor")
                            if not user and isinstance(actor, dict):
                                user = actor.get("user")
                        if not user:
                            continue
                        line = str(user).replace("\n", " ") + "\n"
                        try:
                            sock.sendall(line.encode("utf-8"))
                        except Exception:
                            print("TCP send failed, will reconnect")
                            break
                except requests.exceptions.ChunkedEncodingError as e:
                    print("ChunkedEncodingError while reading SSE (connection broken). Will reconnect:", e)
                except requests.exceptions.ConnectionError as e:
                    print("ConnectionError while reading SSE. Will reconnect:", e)
                except Exception as e:
                    print("Unexpected error while reading SSE, will reconnect:", e)
        except KeyboardInterrupt:
            print("Interrupted, exiting")
            return
        except Exception as e:
            print("Forwarder error:", e)
        finally:
            try:
                if sock:
                    sock.close()
            except Exception:
                pass
        print("Reconnecting in 5s...")
        time.sleep(5)


def forward_server_mode(listen_host, listen_port, stream_url="https://stream.wikimedia.org/v2/stream/recentchange", user_agent=DEFAULT_USER_AGENT):
    """Act as a TCP server: accept one client and forward SSE events to all connected clients."""
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((listen_host, listen_port))
    server.listen(5)
    print(f"Forwarder server listening on {listen_host}:{listen_port}")

    clients = []
    clients_lock = threading.Lock()

    def accept_loop():
        while True:
            conn, addr = server.accept()
            print(f"Client connected: {addr}")
            with clients_lock:
                clients.append(conn)

    accept_thread = threading.Thread(target=accept_loop, daemon=True)
    accept_thread.start()

    try:
        headers = {"User-Agent": user_agent}
        while True:
            try:
                with requests.get(stream_url, stream=True, timeout=60, headers=headers) as resp:
                    try:
                        resp.raise_for_status()
                    except requests.exceptions.HTTPError:
                        if resp.status_code == 403:
                            print("HTTP 403 Forbidden from stream endpoint. Wikimedia requires a descriptive User-Agent header.")
                            print("Use --user-agent to set a proper User-Agent (email/contact info). Example:")
                            print("  --user-agent \"my-app/0.1 (youremail@example.com)\"")
                        raise
                    print(f"Connected to SSE {stream_url}")
                    try:
                        for event_data in sse_events(resp):
                            try:
                                j = json.loads(event_data)
                            except Exception:
                                continue
                            user = None
                            if isinstance(j, dict):
                                user = j.get("user") or j.get("user_text")
                                actor = j.get("actor")
                                if not user and isinstance(actor, dict):
                                    user = actor.get("user")
                            if not user:
                                continue
                            line = str(user).replace("\n", " ") + "\n"
                            data = line.encode("utf-8")
                            # send to all clients, remove dead ones
                            with clients_lock:
                                alive = []
                                for c in clients:
                                    try:
                                        c.sendall(data)
                                        alive.append(c)
                                    except Exception:
                                        try:
                                            c.close()
                                        except Exception:
                                            pass
                                clients[:] = alive
                    except requests.exceptions.ChunkedEncodingError as e:
                        print("ChunkedEncodingError while reading SSE (connection broken). Will reconnect:", e)
                    except requests.exceptions.ConnectionError as e:
                        print("ConnectionError while reading SSE. Will reconnect:", e)
                    except Exception as e:
                        print("Unexpected error while reading SSE, will reconnect:", e)
            except KeyboardInterrupt:
                print("Interrupted, shutting down server")
                break
            except Exception as e:
                print("Error connecting to SSE, will retry in 5s:", e)
            time.sleep(5)
    finally:
        with clients_lock:
            for c in clients:
                try:
                    c.close()
                except Exception:
                    pass
        server.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Wikimedia RecentChange SSE -> TCP forwarder")
    parser.add_argument("--host", default="localhost", help="TCP sink host")
    parser.add_argument("--port", type=int, default=9999, help="TCP sink port")
    parser.add_argument("--stream", default="https://stream.wikimedia.org/v2/stream/recentchange", help="SSE stream URL")
    parser.add_argument("--mode", choices=["client", "server"], default="client", help="Mode: client connects to a TCP sink; server listens for TCP clients")
    parser.add_argument("--user-agent", dest="user_agent", default=DEFAULT_USER_AGENT, help="User-Agent header to use when connecting to Wikimedia SSE (include contact/email)")
    args = parser.parse_args()
    if args.mode == "client":
        forward_client_mode(args.host, args.port, args.stream, user_agent=args.user_agent)
    else:
        # server mode: listen on host:port and forward events to connected clients
        forward_server_mode(args.host, args.port, args.stream, user_agent=args.user_agent)
