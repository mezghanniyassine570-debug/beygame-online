"""
Lightweight 4-player WebSocket room relay for Beyblade: Metal Fusion / Masters 3D.
Supports itch.io HTML5 WebSocket clients and desktop Godot clients.

Usage:
    pip install websockets
    python server/relay.py
"""
import asyncio
import json
import os
import websockets
from websockets.datastructures import Headers
from websockets.http11 import Response

rooms = {}  # room_code -> { "host_id": int, "clients": {cid: {"ws": ws, "slot": int, "bey_idx": int}} }
next_id = 1


async def broadcast(room_code, payload):
    room = rooms.get(room_code)
    if not room:
        return
    msg = json.dumps(payload)
    dead = []
    for cid, info in list(room["clients"].items()):
        try:
            await info["ws"].send(msg)
        except Exception:
            dead.append(cid)
    for cid in dead:
        room["clients"].pop(cid, None)


def room_snapshot(room):
    return {
        str(cid): {"slot": info["slot"], "bey_idx": info["bey_idx"]}
        for cid, info in room["clients"].items()
    }


async def handler(ws):
    global next_id
    cid = next_id
    next_id += 1
    room_code = None
    try:
        async for raw in ws:
            try:
                data = json.loads(raw)
            except Exception:
                continue
            mtype = data.get("type")
            if mtype == "join":
                room_code = str(data.get("room", "BLADE1")).strip().upper()[:12]
                bey_idx = int(data.get("bey_idx", 0))
                if room_code not in rooms:
                    rooms[room_code] = {"host_id": cid, "clients": {}}
                room = rooms[room_code]
                if len(room["clients"]) >= 4:
                    await ws.send(json.dumps({"type": "full"}))
                    return
                used_slots = {info["slot"] for info in room["clients"].values()}
                slot = next(i for i in range(4) if i not in used_slots)
                room["clients"][cid] = {"ws": ws, "slot": slot, "bey_idx": bey_idx}
                await ws.send(json.dumps({
                    "type": "welcome",
                    "id": cid,
                    "slot": slot,
                    "host_id": room["host_id"],
                    "players": room_snapshot(room),
                }))
                await broadcast(room_code, {
                    "type": "room",
                    "host_id": room["host_id"],
                    "players": room_snapshot(room),
                })
            elif room_code and room_code in rooms:
                room = rooms[room_code]
                if mtype == "bey":
                    if cid in room["clients"]:
                        room["clients"][cid]["bey_idx"] = int(data.get("bey_idx", 0))
                    await broadcast(room_code, {
                        "type": "room",
                        "host_id": room["host_id"],
                        "players": room_snapshot(room),
                    })
                elif mtype in ("start", "inp", "special"):
                    await broadcast(room_code, data)
    finally:
        if room_code and room_code in rooms:
            room = rooms[room_code]
            room["clients"].pop(cid, None)
            if not room["clients"]:
                rooms.pop(room_code, None)
            else:
                if room["host_id"] == cid:
                    room["host_id"] = next(iter(room["clients"].keys()))
                await broadcast(room_code, {
                    "type": "room",
                    "host_id": room["host_id"],
                    "players": room_snapshot(room),
                })


def health_check(_connection, request):
    if request.headers.get("Upgrade", "").lower() != "websocket" and request.path in ("/", "/health", "/healthz"):
        body = b"Beyblade relay OK"
        headers = Headers([
            ("Content-Type", "text/plain; charset=utf-8"),
            ("Content-Length", str(len(body))),
        ])
        return Response(200, "OK", headers, body)
    return None


async def main():
    port = int(os.environ.get("PORT", "8765"))
    print(f"Beyblade relay listening on ws://0.0.0.0:{port}")
    async with websockets.serve(handler, "0.0.0.0", port, process_request=health_check, compression=None):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
