import { WebSocket, WebSocketServer } from "ws";
import { v4 as uuidv4 } from "uuid";
import { WebSocketWithId } from "../typings/ws";
import { StreamManager } from "src/media/streamManager";
import config from "src/config/config.json";
import { env } from "src/config/binding";
import { childLogger } from "src/tools/logger";
import { TransportManager } from "src/media/transportManager";
import { ProducerManager } from "src/media/producerManager";
import { WorkerManager } from "src/media/workerManager";
import { ConsumerManager } from "src/media/consumerManager";

const log = childLogger('signalling');

//let streamManager : StreamManager;

//handle signalling messages

    const handleSignallingMessege = async (
        ws: WebSocketWithId & {id : string},
        wss: WebSocketServer,
        parsedData: string,
        rooms: { [roomId: string]: { id: string; name: string }[] }, //room name
        socketToRoom:  { [socketId: string]: number } ,
        transportManager: TransportManager,
        producerManager: ProducerManager,
       workerManager: WorkerManager,
      consumerManager: ConsumerManager,
        streamManager: StreamManager
        ) =>  {
        const { type } = JSON.parse(parsedData);
        // Use the per-connection logger (bound with peerId in index.ts) so every
        // line below is traceable to this peer. Fall back to a fresh child if missing.
        let log = ws.log ?? childLogger('signalling', { peerId: ws.id });
        log.debug({ type }, 'signalling message received');

        try {
            switch (type) {

                
                case "joinRoom":{
                    const data = JSON.parse(parsedData);
                    const { roomId, name } = data;
                    
                    log.info({ roomId: data.roomId, name: data.name }, 'User joining room');
                    if (!data.roomId || !data.name) {
                        ws.send(JSON.stringify({ error: 'Room ID and name are required' }));
                        return;
                    }
                const roomIdNumber = parseInt(roomId, 10);

                // Check if the roomId is a valid number
                if (isNaN(roomIdNumber)) {
                    ws.send(JSON.stringify({ error: 'Invalid room ID' }));
                    return;
                }

                // Now that we know the room, re-bind the per-connection logger so every
                // subsequent line for this peer also carries roomId.
                log = (ws.log = log.child({ roomId: roomIdNumber }));
                
                
                 // check if the room exists, if not create and push the user
                if (!rooms[roomIdNumber] ) {
                    rooms[roomIdNumber] = [{ id: ws.id, name }];
                } else {
                    rooms[roomIdNumber].push({ id: ws.id, name });
                }
                
                socketToRoom[ws.id] = roomIdNumber; //map socket to room
                
                //send back the current users in the room
                const usersInThisRoom = rooms[roomIdNumber].filter(
                    (user) => user.id !== ws.id
                );
                ws.send(
                    JSON.stringify({
                        type: "allUsers",
                        users: usersInThisRoom,
                    })
                );

                //notify users about the avial hlsStreams in this room
               // streamManager = new StreamManager(config.hls);
                const hlsstream = streamManager.getSTreamStatus(roomId) ? {
                    playlistUrl : `${env.serverUrl}/hls/${roomId}/playlist.m3u8`
                } : null;

                //send the room imfoo
                const roomInfo = {
                    roomId: roomIdNumber,
                    users : rooms[roomIdNumber].map(user => ({ id: user.id, name: user.name })),
                    hlsstream
                };
                ws.send(JSON.stringify({
                    type: 'roomInfo',
                    roomInfo 
                }));

                    return;
                }

                case "getRouterRtpCapabilities": {
                    const rtpCaps = workerManager.getRouter().rtpCapabilities;
                    ws.send(
                        JSON.stringify({
                            type: "routerRtpCapabilities",
                            payload: rtpCaps,
                        })
                    );
                    return;
                }
                
                
                case "createWebrtcTransport": {
                    const wsId = ws.id;
                    const transport = await transportManager.createWebrtcTransport(wsId);
                    ws.send(
                        JSON.stringify({
                            type: "connectWebrtcTransportResponse",
                            payload: transport,
                        })
                    );
                    return;
                }
                
                case "connectTransport": {
                    const {transportId, dtlsParameters} = JSON.parse(parsedData);
                    await transportManager.connectTransport(transportId, dtlsParameters);
                    ws.send(
                        JSON.stringify({
                            type: 'connectTransportResponse',
                            payload: { transportId }
                        })
                    );
                    return;
                }


                case "produce": {
                    const {transportId, kind, rtpParameters} = JSON.parse(parsedData);
                    
                    log.info({ kind, transportId }, 'Produce request');
                    
                    //notify users about new producer
                    const roomId = socketToRoom[ws.id];
                    const result = await producerManager.produce(ws.id, transportId, rtpParameters, kind, roomId.toString());
                    
                    log.info({ producerId: result.id, kind }, 'Producer created');
                    
                    // Send response back to producer
                    ws.send(JSON.stringify({
                        type: 'produceResponse',
                        producerId: result.id,
                        kind: result.kind
                    }));
                    
                    if(roomId && rooms[roomId]){
                        log.debug({ count: rooms[roomId].length - 1, roomId }, 'Notifying users about new producer');
                        rooms[roomId].forEach(user => {
                            if(user.id !== ws.id){
                                const userSocket   = Array.from(wss.clients).find(
                                    (client) => (client as WebSocket  & {id: string}).id === user.id
                                );
                                if(userSocket && userSocket.readyState === WebSocket.OPEN){
                                    log.debug({ userId: user.id }, 'Sending newProducer');
                                    userSocket.send(
                                        JSON.stringify({
                                            type: 'newProducer',
                                            producerId: result.id,
                                            producerSocketId: ws.id,
                                            kind
                                        })
                                    );
                                }
                            }
                        });
                    }
                    return;
                }

                // A late joiner asks for the producers that already exist in its room.
                // We reply with the same `newProducer` message the client already handles.
                case "getProducers": {
                    const joinedRoomId = socketToRoom[ws.id];
                    if (joinedRoomId === undefined) {
                        ws.send(JSON.stringify({ error: 'Join a room first' }));
                        return;
                    }
                    const existing = producerManager.getRoomProducers(joinedRoomId.toString(), ws.id);
                    log.debug({ count: existing.length, roomId: joinedRoomId }, 'Sending existing producers to late joiner');
                    for (const p of existing) {
                        ws.send(JSON.stringify({ type: 'newProducer', ...p }));
                    }
                    return;
                }

                case "createConsumer" : {
                    const {recvTransport,producerId, rtpCapabilities} = JSON.parse(parsedData);
                    log.info({ producerId, recvTransport }, 'Consumer request');
                    try{
                      const { consumer, info } = await consumerManager.createConsumer(recvTransport, producerId, rtpCapabilities);
                      consumer.on('producerclose', () => {
                            if (ws.readyState === WebSocket.OPEN)
                                ws.send(JSON.stringify({ type: 'consumerClosed', consumerId: info.id }));
                      });
                        log.info({ consumerId: info.id, producerId }, 'Consumer created');
                        ws.send(
                            JSON.stringify({
                                type: 'createConsumerResponse',
                                payload: info
                            })
                        );
                    }catch(err:any){
                        log.error({ err, producerId }, 'Error creating consumer');
                        ws.send(
                            JSON.stringify({
                                type: 'createConsumerError',
                                error: err.message
                            })
                        );
                    }
                    return;
                    
                }

                // P2P WebRTC handlers (for simple client)
                case "offer": {
                    const { offer, roomId } = JSON.parse(parsedData);
                    log.debug({ roomId }, 'Relaying offer in room');
                    
                    // Forward offer to other users in the room
                    const roomIdNum = parseInt(roomId, 10);
                    if (rooms[roomIdNum]) {
                        rooms[roomIdNum].forEach(user => {
                            if (user.id !== ws.id) {
                                const userSocket = Array.from(wss.clients).find(
                                    (client) => (client as WebSocket & {id: string}).id === user.id
                                );
                                if (userSocket && userSocket.readyState === WebSocket.OPEN) {
                                    userSocket.send(JSON.stringify({ type: 'offer', offer }));
                                }
                            }
                        });
                    }
                    return;
                }

                case "answer": {
                    const { answer, roomId } = JSON.parse(parsedData);
                    log.debug({ roomId }, 'Relaying answer in room');
                    
                    // Forward answer to other users in the room
                    const roomIdNum = parseInt(roomId, 10);
                    if (rooms[roomIdNum]) {
                        rooms[roomIdNum].forEach(user => {
                            if (user.id !== ws.id) {
                                const userSocket = Array.from(wss.clients).find(
                                    (client) => (client as WebSocket & {id: string}).id === user.id
                                );
                                if (userSocket && userSocket.readyState === WebSocket.OPEN) {
                                    userSocket.send(JSON.stringify({ type: 'answer', answer }));
                                }
                            }
                        });
                    }
                    return;
                }

                case "iceCandidate": {
                    const { candidate, roomId } = JSON.parse(parsedData);
                    log.debug({ roomId }, 'Relaying ICE candidate in room');
                    
                    // Forward ICE candidate to other users in the room
                    const roomIdNum = parseInt(roomId, 10);
                    if (rooms[roomIdNum]) {
                        rooms[roomIdNum].forEach(user => {
                            if (user.id !== ws.id) {
                                const userSocket = Array.from(wss.clients).find(
                                    (client) => (client as WebSocket & {id: string}).id === user.id
                                );
                                if (userSocket && userSocket.readyState === WebSocket.OPEN) {
                                    userSocket.send(JSON.stringify({ type: 'iceCandidate', candidate }));
                                }
                            }
                        });
                    }
                    return;
                }


            }
            
        } catch (error:any) {
            log.error({ err: error, wsId: ws.id }, 'Error handling message');
            ws.send(
                JSON.stringify({
                    type:'error',
                    message: error?.message || 'An error occurred'
                })
            )
        }
    }

const handleDisconnect = async (
    ws: WebSocket & {id: string},
    wss: WebSocketServer,
    rooms: { [roomId: string]: { id: string; name: string }[] },
  socketToRoom: { [socketId: string]: number },
  transportManager: TransportManager,
  producerManager:ProducerManager
    
) => {
  const roomId = socketToRoom[ws.id];
  if(roomId != undefined){
    transportManager.cleanupPeer(ws.id);
    await producerManager.cleanupPeer(ws.id, roomId.toString());
  }

        if(roomId && rooms[roomId]){
            rooms[roomId] = rooms[roomId].filter(user => user.id !== ws.id);
            //notify other users
            rooms[roomId].forEach(user => {
                const userSocket  = Array.from(wss.clients).find(
                    (client) => (client as WebSocket  & {id: string}).id === user.id
                );
                if(userSocket && userSocket.readyState === WebSocket.OPEN){
                    userSocket.send(
                        JSON.stringify({
                            type: 'userDisconnected',
                            socketId: ws.id
                        })
                    );
                }
            });
        }
        delete socketToRoom[ws.id]; 
    }

    const broadcastToRoom = async (
        wss :WebSocketServer,
        rooms : { [roomId: string]: { id: string; name: string }[] },
        roomId : string,
        message : object
    ) => {
        //get the clients
        const clients = rooms[roomId];
        if(!clients) return;
        
        const parsedMsg = JSON.stringify(message);

        clients.forEach(client => {
            const clientSocket = Array.from(wss.clients).find(
                (ws: any) => (ws as WebSocket & {id : string}).id === client.id
            );
            if(clientSocket && clientSocket.readyState === WebSocket.OPEN){
                clientSocket.send(parsedMsg);
            }
        })
    }


    export {broadcastToRoom, handleSignallingMessege, handleDisconnect };