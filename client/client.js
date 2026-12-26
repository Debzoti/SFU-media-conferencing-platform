// Mediasoup client implementation for WebRTC streaming
import * as mediasoupClient from 'mediasoup-client';

const localVideo = document.getElementById("localVideo");
const button = document.getElementById("joinBtn");
const remoteVideo = document.getElementById("remoteVideo");
// Phase B grid: one tile per peer lives in #remoteGrid, so the old single
// remote element is unused. Hidden from JS so HTML stays untouched.
remoteVideo.hidden = true;

// Store variables
let localStream = null;
let device = null;
let sendTransport = null;
let recvTransport = null;
let ws = null;
let currentRoomId = null;
let videoProducer = null;
let audioProducer = null;
let consumers = new Map();
let requestedProducers = new Set(); // producerIds we've already asked to consume (avoids duplicates)

// ─── STATE ───────────────────────────────────────────────────────────
// peers: Map<peerId, { id, name, videoEl, stream: MediaStream, consumers: [] }>
// RULE: the Map is the source of truth. Events write peers; renderTiles()
// projects peers → DOM. Never touch a tile without the Map knowing.
const peers = new Map();
// A peer owns one transport-level producer per track (video + audio), so the
// server only tells us producer ids. This map routes a createConsumerResponse
// back to the peer record that owns that producer.
const producerToPeer = new Map();
const grid = document.getElementById('remoteGrid') || (() => { const d = document.createElement('div'); d.id = 'remoteGrid'; document.body.appendChild(d); return d; })();

// create-or-update a peer record — names may arrive BEFORE producers (allUsers /
// roomInfo), and producers may arrive with no name yet: last name wins.
function ensurePeer(id, name) {
  const existing = peers.get(id);
  if (existing) {
    if (name) existing.name = name;
    return existing;
  }
  const p = { id, name: name || '(peer)', videoEl: null, labelEl: null, stream: new MediaStream(), consumers: [] };
  peers.set(id, p);
  return p;
}

// ─── VIEW ─────────────────────────────────────────────────────────────
// Style for the grid, injected once (guarded) so we do not need to touch
// public/index.html for the layout.
function injectGridStyles() {
  if (document.getElementById('remoteGridStyle')) return;
  const style = document.createElement('style');
  style.id = 'remoteGridStyle';
  style.textContent = `
    #remoteGrid { display: flex; flex-wrap: wrap; gap: 8px; }
    .tile { border: 1px solid #444; padding: 4px; flex: 1 1 280px; max-width: 480px; }
    .tile .label { font-size: 13px; padding: 2px 4px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .tile video { width: 100%; aspect-ratio: 4 / 3; background: #000; display: block; }
    .tile.off video { opacity: 0.25; }
    .tile.off .label::after { content: ' \u{1F4F7} camera off'; color: #999; }
  `;
  document.head.appendChild(style);
}

// renderTiles: project peers → DOM. Creation is guarded by !peer.videoEl
// (idempotent); the sync phase below updates anything that can CHANGE
// without changing existence (name, camera-off, srcObject). Without the
// sync phase the view could only ever learn about arrivals, never edits —
// which is exactly the gap React's re-render erases.
function renderTiles() {
  injectGridStyles();

  for (const [, peer] of peers) {
    if (!peer.videoEl) {
      const tile = document.createElement('div');
      tile.className = 'tile';

      const label = document.createElement('div');
      label.className = 'label';

      const videoEl = document.createElement('video');
      videoEl.autoplay = true;
      videoEl.playsInline = true;
      // muted now = kills the autoplay-block trap we fought tonight
      videoEl.muted = true;

      tile.appendChild(label);
      tile.appendChild(videoEl);
      grid.appendChild(tile);

      peer.videoEl = videoEl;
      peer.labelEl = label;
    }

    // ── sync: state may have changed after the tile was created ──
    if (peer.videoEl.srcObject !== peer.stream) {
      peer.videoEl.srcObject = peer.stream;
    }
    if (peer.labelEl && peer.labelEl.textContent !== peer.name) {
      peer.labelEl.textContent = peer.name;               // 5a: late names update
    }
    const hasVideo = peer.stream.getVideoTracks().some(t => t.readyState === 'live');
    const tile = peer.videoEl.closest('.tile');
    if (tile) tile.classList.toggle('off', !hasVideo);    // 5b: camera-off style
  }
}
// ─── /VIEW ────────────────────────────────────────────────────────────

button.addEventListener("click", async () => {
    const roomId = document.getElementById("roomInput").value;
    const name = prompt("Enter your name:");
    if (!roomId || !name) {
        alert("Please enter a room ID and your name.");
        return;
    }

    currentRoomId = roomId;
    button.disabled = true;
    button.textContent = "Joining...";

    try {
        localStream = await navigator.mediaDevices.getUserMedia({  //one mediastream for all remote peers ?? need to chnage the logic 
            video: true, 
            audio: true 
        });
        
        localVideo.srcObject = localStream;
        await localVideo.play();

        // ── 5a self-view in the grid: your own tile, echo-safe (stays muted) ──
        const self = ensurePeer('self', 'you');
        self.stream = localStream;
        renderTiles();

        ws = new WebSocket("ws://localhost:3000");

        ws.onopen = async () => {
            console.log("✅ WebSocket connection established");
            button.textContent = "Connected";
            ws.send(JSON.stringify({ type: "joinRoom", roomId, name }));
        };

        ws.onmessage = async (event) => {
            const data = JSON.parse(event.data);
            console.log("📩 Message received:", data.type);

            try {
                await handleMessage(data);
            } catch (error) {
                console.error("❌ Error handling message:", error);
            }
        };

        ws.onerror = (error) => {
            console.error("❌ WebSocket error:", error);
        };

        ws.onclose = () => {
            console.log("🔌 WebSocket connection closed");
            cleanup();
        };

    } catch (error) {
        console.error("❌ Error accessing media devices:", error);
        button.disabled = false;
        button.textContent = "Join Room";
    }
});

async function handleMessage(data) {
    switch (data.type) {
        case "allUsers": {
            console.log("👥 Existing users:", data.users);
            for (const u of data.users) ensurePeer(u.id, u.name);
            renderTiles();
            break;
        }

        case "roomInfo":
            console.log("🏠 Room info received:", data.roomInfo);
            for (const u of (data.roomInfo.users || [])) ensurePeer(u.id, u.name);
            renderTiles();
            await initializeMediasoup();
            break;

        case "routerRtpCapabilities":
            console.log("📡 Router RTP capabilities received");
            await loadDevice(data.payload);
            break;

        case "connectWebrtcTransportResponse":
            console.log("🔗 Transport created:", data.payload.id);
            await handleTransportCreated(data.payload);
            break;

        case "connectTransportResponse":
            console.log("✅ Transport connected:", data.payload.transportId);
            break;

        case "newProducer":
            console.log("🎥 New producer available:", data);
            await handleNewProducer(data);
            break;

        case "createConsumerResponse":
            console.log("📺 Consumer created:", data.payload);
            await handleConsumerCreated(data.payload);
            break;

        case "createConsumerError":
            console.error("❌ Error creating consumer:", data.error);
            break;

        case "hlsStreamAvailable":
            console.log("✅ HLS stream is now available!");
            console.log("📺 Watch at:", data.playlistUrl);
            showHLSNotification(data.playlistUrl);
            break;

        case "hlsStreamUnavailable":
            console.log("❌ HLS stream stopped");
            hideHLSNotification();
            break;

        case "userDisconnected": {
            console.log("👋 User disconnected:", data.socketId);

            // Remove the peer everywhere: consumers, both maps, the DOM tile.
            const peer = peers.get(data.socketId);
            if (peer) {
                peer.consumers.forEach(c => {
                    try { c.close(); consumers.delete(c.id); } catch {}
                });
                for (const [pid, owner] of producerToPeer) {
                    if (owner === data.socketId) {
                        producerToPeer.delete(pid);
                        requestedProducers.delete(pid);
                    }
                }
                if (peer.videoEl) {
                    (peer.videoEl.closest('.tile') || peer.videoEl).remove();
                }
                peers.delete(data.socketId);
            }
            // TODO(step4): handle server "consumerClosed" when implemented
            break;
        }

        // producer died but the peer is still in the room: drop ONE track,keep the tile.
        case "consumerClosed": {
            console.log("🚪 consumerClosed:", data.consumerId);
            let hit = null;
            for (const [pid, p] of peers) {
                const c = p.consumers.find(cc => cc.id === data.consumerId);
                if (c) { hit = { pid, p, c }; break; }
            }
            if (hit) {
                const { p: peer, c: consumer } = hit;
                try { consumer.close(); } catch {}
                consumers.delete(consumer.id);
                peer.consumers = peer.consumers.filter(cc => cc.id !== consumer.id);
                if (consumer.track) {
                    try { peer.stream.removeTrack(consumer.track); } catch {}
                }
                console.log("track removed, tile kept:", hit.pid);
            }
            break;
        }

        case "error":
            console.error("❌ Server error:", data.message);
            break;

        default:
            console.log("⚠️ Unknown message type:", data.type);
            break;
    }
}

async function initializeMediasoup() {
    console.log("🚀 Initializing mediasoup...");
    ws.send(JSON.stringify({ type: "getRouterRtpCapabilities" }));
}

async function loadDevice(routerRtpCapabilities) {
    try {
        device = new mediasoupClient.Device();
        await device.load({ routerRtpCapabilities });
        
        console.log("✅ Device loaded with RTP capabilities");
        console.log("📱 Can produce video:", device.canProduce("video"));
        console.log("📱 Can produce audio:", device.canProduce("audio"));

        await createSendTransport();
        await createRecvTransport();

    } catch (error) {
        console.error("❌ Error loading device:", error);
    }
}

async function createSendTransport() {
    console.log("📤 Creating send transport...");
    ws.send(JSON.stringify({ type: "createWebrtcTransport" }));
}

async function createRecvTransport() {
    console.log("📥 Creating receive transport...");
    ws.send(JSON.stringify({ type: "createWebrtcTransport" }));
}

async function handleTransportCreated(transportInfo) {
    const { id, iceParameters, iceCandidates, dtlsParameters } = transportInfo;

    if (!sendTransport) {
        sendTransport = device.createSendTransport({
            id,
            iceParameters,
            iceCandidates,
            dtlsParameters
        });

        sendTransport.on('connect', async ({ dtlsParameters }, callback, errback) => {
            try {
                console.log("🔗 Send transport connecting...");
                ws.send(JSON.stringify({
                    type: "connectTransport",
                    transportId: sendTransport.id,
                    dtlsParameters
                }));
              await waitForConfirmation(d => d.type === "connectTransportResponse" && d.payload.transportId === sendTransport.id);
              callback();
            } catch (error) {
                errback(error);
            }
        });

      sendTransport.on('produce', async ({ kind, rtpParameters }, callback, errback) => {
        try {
          console.log(`🎬 Producing ${kind}`);
          ws.send(JSON.stringify({
            type: "produce",
            transportId: sendTransport.id,
            kind,
            rtpParameters
          }));

          const data = await waitForConfirmation(d => d.type === "produceResponse" && d.kind === kind);
          callback({ id: data.producerId });
            } catch (error) {
                errback(error);
            }
        });

        sendTransport.on('connectionstatechange', (state) => {
            console.log(`📤 Send transport state: ${state}`);
        });

        await produceMedia();

    } else if (!recvTransport) {
        recvTransport = device.createRecvTransport({
            id,
            iceParameters,
            iceCandidates,
            dtlsParameters
        });

        recvTransport.on('connect', async ({ dtlsParameters }, callback, errback) => {
            try {
                console.log("🔗 Receive transport connecting...");
                ws.send(JSON.stringify({
                    type: "connectTransport",
                    transportId: recvTransport.id,
                    dtlsParameters
                }));
              await waitForConfirmation(d => d.type === "connectTransportResponse" && d.payload.transportId === recvTransport.id);
              callback(); 
            } catch (error) {
                errback(error);
            }
        });

        recvTransport.on('connectionstatechange', (state) => {
            console.log(`📥 Receive transport state: ${state}`);
        });

        console.log("✅ Receive transport created");

        // Late joiner: ask the server for producers that already exist in the room.
        // The server replies with one `newProducer` per producer, handled below.
        ws.send(JSON.stringify({ type: "getProducers" }));
    }
}

async function produceMedia() {
    if (!localStream || !sendTransport) {
        console.error("❌ Cannot produce: missing stream or transport");
        return;
    }

    try {
        const videoTrack = localStream.getVideoTracks()[0];
        if (videoTrack && device.canProduce('video')) {
            videoProducer = await sendTransport.produce({ track: videoTrack });
            console.log("✅ Video producer created:", videoProducer.id);
        }

        const audioTrack = localStream.getAudioTracks()[0];
        if (audioTrack && device.canProduce('audio')) {
            audioProducer = await sendTransport.produce({ track: audioTrack });
            console.log("✅ Audio producer created:", audioProducer.id);
        }

    } catch (error) {
        console.error("❌ Error producing media:", error);
    }
}

async function handleNewProducer(data) {
    const { producerId, producerSocketId, kind } = data;
    
    console.log(`🆕 New ${kind} producer from ${producerSocketId}:`, producerId);

    if (!recvTransport) {
        console.error("❌ Cannot consume: receive transport not ready");
        return;
    }

    // A producer can be announced twice (live broadcast + getProducers reply); consume once.
    if (requestedProducers.has(producerId)) return;
    requestedProducers.add(producerId);

    // Route the future createConsumerResponse to this peer, and make sure the
    // peer record exists. Reuse the existing record when there is one (the
    // second track of the same peer must not wipe the first tile/stream).
    producerToPeer.set(producerId, producerSocketId);
    // own stream is shown muted (no echo); remote peers unmuted in handleConsumerCreated
    ensurePeer(producerSocketId, producerSocketId === ws.id ? 'you' : undefined);

    renderTiles();

    ws.send(JSON.stringify({
        type: "createConsumer",
        recvTransport: recvTransport.id,
        producerId: producerId,
        rtpCapabilities: device.rtpCapabilities
    }));
}

async function handleConsumerCreated(consumerInfo) {
    const { id, producerId, kind, rtpParameters } = consumerInfo;

    // Every track of a peer lands on that peer's own MediaStream / tile.
    const peerId = producerToPeer.get(producerId);
    const peer = peers.get(peerId);
    if (!peer) {
        console.error("❌ No peer record for producer:", producerId);
        return;
    }

    try {
        const consumer = await recvTransport.consume({
            id,
            producerId,
            kind,
            rtpParameters
        });

        peer.consumers.push(consumer);
        consumers.set(consumer.id, consumer);

        peer.stream.addTrack(consumer.track);
        renderTiles();

        peer.videoEl.muted = false; // remote peers: audio on
        const p = peer.videoEl.play();
        if (p?.catch) p.catch(e => console.warn('autoplay blocked for', peerId, e.name));

        console.log(`✅ ${kind} consumer created for ${peerId}, track added:`, consumer.id);

    } catch (error) {
        console.error("❌ Error consuming:", error);
    }
}

function cleanup() {
    console.log("🧹 Cleaning up...");

    if (videoProducer) {
        videoProducer.close();
        videoProducer = null;
    }
    if (audioProducer) {
        audioProducer.close();
        audioProducer = null;
    }

    consumers.forEach(consumer => consumer.close());
    consumers.clear();
    requestedProducers.clear();

    // local leave: the mirror must not outlive the room — clear every tile and map
    for (const p of peers.values()) {
        if (p.videoEl) (p.videoEl.closest('.tile') || p.videoEl).remove();
    }
    peers.clear();
    producerToPeer.clear();

    if (sendTransport) {
        sendTransport.close();
        sendTransport = null;
    }
    if (recvTransport) {
        recvTransport.close();
        recvTransport = null;
    }

    if (localStream) {
        localStream.getTracks().forEach(track => track.stop());
        localStream = null;
    }

    if (localVideo.srcObject) {
        localVideo.srcObject = null;
    }
    if (remoteVideo.srcObject) {
        remoteVideo.srcObject = null;
    }

    button.disabled = false;
    button.textContent = "Join Room";
    document.getElementById("roomInput").value = "";
}

function showHLSNotification(playlistUrl) {
    hideHLSNotification();

    const notification = document.createElement('div');
    notification.id = 'hls-notification';
    notification.style.cssText = `
        position: fixed;
        top: 20px;
        right: 20px;
        background: #28a745;
        color: white;
        padding: 15px 20px;
        border-radius: 8px;
        box-shadow: 0 4px 12px rgba(0,0,0,0.3);
        z-index: 1000;
        max-width: 300px;
        font-family: Arial, sans-serif;
    `;

    notification.innerHTML = `
        <strong>🎥 HLS Stream Ready!</strong><br/>
        <small>Room: ${currentRoomId}</small><br/>
        <a href="/watch.html?room=${currentRoomId}" target="_blank" 
           style="color: white; text-decoration: underline; margin-top: 8px; display: inline-block;">
            Open HLS Player →
        </a>
    `;

    document.body.appendChild(notification);
}

function hideHLSNotification() {
    const existing = document.getElementById('hls-notification');
    if (existing) {
        existing.remove();
    }
}

 function waitForConfirmation(match) {
  return new Promise((res) => {
    const handler = (event) => {
      const data = JSON.parse(event.data);
      if (match(data)) {
        ws.removeEventListener("message", handler);
        res(data);
      }
    }
      ws.addEventListener("message", handler);
  });
}
