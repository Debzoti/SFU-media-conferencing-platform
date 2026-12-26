# SFU-media-conferencing-platform


Video-call rooms with an HLS side-channel, built on a **mediasoup SFU**. (The name is historical — media flows through the server, not peer-to-peer.)

**Three flows:**

| Flow | Carries | Path |
|---|---|---|
| Signalling | JSON control protocol | WebSocket |
| Live media | encrypted RTP | browser → mediasoup WebRtcTransport → each viewer's consumer (forwarded, never transcoded) |
| HLS | H.264 segments | PlainTransport → FFmpeg → `.m3u8`/`.ts` → Express HTTP |

Any peer may publish camera/mic; the room's first video producer is also transcoded to HLS so viewers without WebRTC can watch.

## MVP architecture

```mermaid
flowchart LR
  subgraph PUB["Publisher browser"]
    CAM["Camera / Mic"] --> ST["SendTransport"]
    RT["RecvTransport"] --> TILES["Peer tiles"]
  end

  subgraph SRV["Node server"]
    HS["Signalling handlers"]
    PM["ProducerManager"]
    CM["ConsumerManager"]
    CO["RoomHlsCoordinator — state + queue + epoch"]
    SM["StreamManager executor"]
    PT["PlainTransport"]
    FF["FFmpeg"]
    FILES[(".m3u8 + .ts")]
    EX["Express HLS routes"]
    NT["Notifier broadcast"]
  end

  WS["WebSocket"]
  VIEW["HLS viewer watch.html"]

  HS -.->|"JSON signalling"| WS
  WS -.->|"JSON signalling"| ST
  ST -->|"WebRTC RTP"| PM
  PM -->|"producer events"| CO
  CM -->|"WebRTC RTP"| RT
  CO -->|"start / switch / stop"| SM
  SM --> PT
  PT -->|"RTP over udp"| FF
  FF --> FILES
  FILES --> EX
  EX -->|"HTTP segments"| VIEW
  CO -.->|"available / unavailable"| NT
```

**Room-owned HLS with a replaceable source** — the core design:

- `src/rooms/` holds a pure decision layer: events (`VIDEO_ADDED` / `VIDEO_CLOSED`) + per-room state (`idle → starting → active → switching → stopping`, `generation` epoch, durable tombstones) → actions (`START` / `SWITCH` / `STOP`).
- `RoomHlsCoordinator` is the single door: producers report facts; only the coordinator commands `StreamManager` (start / switchSource / stop), serialized per room via a promise queue; stale completions are discarded by epoch.
- HLS binds to the room's first **video** producer; if it dies mid-room, the pipeline controlled-restarts onto the oldest surviving video producer (brief glitch, never a freeze).
- One ffmpeg per room; public URL stays stable: `/hls/:roomId/playlist.m3u8`.

## Run

```bash
pnpm install
pnpm dev                     # server + signalling on :3000 (needs ffmpeg on PATH)
pnpm dev:client              # live publisher client at http://127.0.0.1:5199/dist/
```

- Publisher: open `http://127.0.0.1:5199/dist/`, join a room, allow camera/mic.
- HLS viewer: `http://localhost:3000/watch.html` (hls.js), enter the room id.
- Container (recommended — FFmpeg included):
  ```bash
  podman-compose up -d --build   # or: docker compose up -d --build
  ```
  Host networking + `ANNOUNCED_IP` required. If ICE never connects, check `curl localhost:3000/debug/*`-style probes: the announced candidate IP must be reachable from the browser (`127.0.0.1` locally, LAN IP for other devices) — `0.0.0.0` candidates are silently unusable.

## Stack

Node + TypeScript · mediasoup (SFU) · ws + Express · FFmpeg · pino · mediasoup-client + hls.js in the browser.

## Layout

```
src/media/       Worker/Transport/Producer/Consumer/Stream managers, FFmpeg transcoder
src/rooms/       room HLS state machine: types (pure), coordinator, decision handlers
src/signalling/  WebSocket message protocol (handlers.ts)
client/          publisher client (per-peer tile grid; vite → public/dist)
public/watch.html HLS viewer
```

## Status

MVP (Dec 2026): room-owned HLS with automatic source switch (state machine in `src/rooms/`), per-peer tile grid client, `consumerClosed` producer-death notifications, live e2e verified. Single worker/router, in-memory rooms, video-only HLS. Screen share (master-sharer lock), multi-peer testing, and a deliberate React port come next — design rules, known gaps, and the phased plan live in `PROJECT_DIRECTION.md` (kept local, untracked).
