#!/usr/bin/env python3
"""Snowballs PvP relay server.

Dependency-free WebSocket (RFC 6455) relay for 2-player rooms.
Protocol (JSON text frames):
  C->S {"t":"create"}              -> S->C {"t":"created","code":"4821"}
  C->S {"t":"create","code":"1234"}-> same, but forces the code (testing)
  C->S {"t":"join","code":"4821"}  -> S->C {"t":"joined"} or {"t":"error","msg":...}
  when room is full: host gets {"t":"start","role":"host"},
                     guest gets {"t":"start","role":"guest"}
  C->S {"t":"m","d":{...}}         -> relayed to the peer as-is
  on disconnect: peer gets {"t":"peer_left"}, room is closed.

Run:  python ws_server.py [port]      (default port 8977, listens on 0.0.0.0)
"""

import asyncio
import base64
import hashlib
import json
import os
import random
import struct
import sys

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_MESSAGE = 64 * 1024

rooms = {}          # code(str) -> {"host": Client, "guest": Client|None}
rooms_lock = asyncio.Lock()


class Client:
    __slots__ = ("reader", "writer", "room", "role", "name")

    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self.room = None      # room code or None
        self.role = None      # "host" / "guest"
        peer = writer.get_extra_info("peername")
        self.name = str(peer) if peer else "?"

    def peer(self):
        room = rooms.get(self.room)
        if not room:
            return None
        return room["guest"] if self.role == "host" else room["host"]


async def send_frame(writer, opcode, payload: bytes):
    n = len(payload)
    b1 = 0x80 | opcode
    if n < 126:
        header = struct.pack("!BB", b1, n)
    elif n < 65536:
        header = struct.pack("!BBH", b1, 126, n)
    else:
        header = struct.pack("!BBQ", b1, 127, n)
    writer.write(header + payload)
    await writer.drain()


async def send_json(client, obj):
    await send_frame(client.writer, 0x1, json.dumps(obj).encode("utf-8"))


async def handshake(reader, writer):
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = await reader.read(1024)
        if not chunk:
            return False
        data += chunk
        if len(data) > 16384:
            return False
    head = data.split(b"\r\n\r\n", 1)[0].decode("latin1")
    lines = head.split("\r\n")
    if not lines:
        return False
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    key = headers.get("sec-websocket-key")
    if not key:
        # plain HTTP request (hosting health check / browser test)
        body = b"Snowballs relay server is running.\n"
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\n"
            + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode("ascii")
            + body
        )
        await writer.drain()
        return False
    accept = base64.b64encode(
        hashlib.sha1((key + WS_GUID).encode("ascii")).digest()
    ).decode("ascii")
    response = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
    )
    writer.write(response.encode("ascii"))
    await writer.drain()
    return True


async def read_message(reader):
    """Read one (possibly fragmented) message. Returns (opcode, payload)."""
    chunks = []
    first_opcode = None
    while True:
        header = await reader.readexactly(2)
        b1, b2 = header[0], header[1]
        fin = b1 & 0x80
        opcode = b1 & 0x0F
        masked = b2 & 0x80
        length = b2 & 0x7F
        if length == 126:
            length = struct.unpack("!H", await reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", await reader.readexactly(8))[0]
        if length > MAX_MESSAGE:
            raise ValueError("frame too large")
        mask = await reader.readexactly(4) if masked else None
        payload = await reader.readexactly(length) if length else b""
        if mask:
            payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        if opcode == 0x0:  # continuation
            chunks.append(payload)
            if fin:
                return first_opcode, b"".join(chunks)
        elif opcode in (0x1, 0x2):
            chunks.append(payload)
            first_opcode = opcode
            if fin:
                return opcode, b"".join(chunks)
        else:  # control frame: return immediately
            return opcode, payload


async def handle_create(client, msg):
    async with rooms_lock:
        code = str(msg.get("code") or "").strip()
        if not code:
            for _ in range(100):
                code = "%04d" % random.randint(0, 9999)
                if code not in rooms:
                    break
        if code in rooms:
            await send_json(client, {"t": "error", "msg": "room exists"})
            return
        rooms[code] = {"host": client, "guest": None}
        client.room = code
        client.role = "host"
    await send_json(client, {"t": "created", "code": code})
    print(f"[+] room {code} created by {client.name}", flush=True)


async def handle_join(client, msg):
    code = str(msg.get("code") or "").strip()
    async with rooms_lock:
        room = rooms.get(code)
        if not room:
            await send_json(client, {"t": "error", "msg": "no such room"})
            return
        if room["guest"] is not None:
            await send_json(client, {"t": "error", "msg": "room is full"})
            return
        room["guest"] = client
        client.room = code
        client.role = "guest"
        host = room["host"]
    await send_json(client, {"t": "joined"})
    await send_json(client, {"t": "start", "role": "guest"})
    await send_json(host, {"t": "start", "role": "host"})
    print(f"[+] room {code}: guest {client.name} joined, game starts", flush=True)


async def leave_room(client, reason="left"):
    code = client.room
    if not code:
        return
    client.room = None
    async with rooms_lock:
        room = rooms.get(code)
        if not room:
            return
        peer = room["guest"] if client.role == "host" else room["host"]
        rooms.pop(code, None)
    print(f"[-] room {code} closed ({client.name} {reason})", flush=True)
    if peer and peer.room == code:
        peer.room = None
        try:
            await send_json(peer, {"t": "peer_left"})
        except Exception:
            pass


async def client_loop(reader, writer):
    client = Client(reader, writer)
    try:
        if not await handshake(reader, writer):
            writer.close()
            return
        print(f"[>] connected {client.name}", flush=True)
        while True:
            opcode, payload = await read_message(reader)
            if opcode == 0x8:  # close
                break
            if opcode == 0x9:  # ping -> pong
                await send_frame(writer, 0xA, payload)
                continue
            if opcode == 0xA:  # pong
                continue
            if opcode != 0x1:  # only text carries protocol
                continue
            try:
                msg = json.loads(payload.decode("utf-8"))
            except Exception:
                continue
            if not isinstance(msg, dict):
                continue
            mtype = msg.get("t")
            if mtype == "create":
                await handle_create(client, msg)
            elif mtype == "join":
                await handle_join(client, msg)
            elif mtype == "m":
                peer = client.peer()
                if peer:
                    try:
                        await send_json(peer, {"t": "m", "d": msg.get("d")})
                    except Exception:
                        pass
    except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
        pass
    except Exception as exc:  # keep server alive on any client error
        print(f"[!] {client.name}: {exc}", flush=True)
    finally:
        await leave_room(client, "disconnected")
        try:
            writer.close()
        except Exception:
            pass
        print(f"[<] disconnected {client.name}", flush=True)


async def heartbeat():
    """Periodic ping so NAT/routers don't drop idle connections."""
    while True:
        await asyncio.sleep(20)
        for room in list(rooms.values()):
            for c in (room["host"], room["guest"]):
                if c:
                    try:
                        await send_frame(c.writer, 0x9, b"hb")
                    except Exception:
                        pass


async def main():
    # hosting platforms set the PORT env var; locally use argv or 8977
    port = int(os.environ.get("PORT", sys.argv[1] if len(sys.argv) > 1 else "8977"))
    server = await asyncio.start_server(client_loop, "0.0.0.0", port)
    print(f"Snowballs relay server listening on 0.0.0.0:{port}", flush=True)
    asyncio.create_task(heartbeat())
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
