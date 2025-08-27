import express from "express";
import http from "http";
import { Server } from "socket.io";
import * as mediasoup from "mediasoup";
import cors from "cors";
import {
    AUDIO_PT, AUDIO_SSRC,
    VIDEO_PT, VIDEO_SSRC
} from "./Constants.js";

const app = express();
const port = process.env.PORT || 4000;
const server = http.createServer(app);

app.use(cors({ origin: "*" }));
app.use(express.json());

const io = new Server(server, {
    cors: {
        origin: "*",
        methods: ["GET", "POST"],
    },
    iceServers: []
});

const peers = io.of("/mediasoup");

let worker;
let router;

const peersMap = new Map();
const rooms = new Map();

const mediaCodecs = [
    {
        kind: "audio",
        mimeType: "audio/opus",
        clockRate: 48000,
        channels: 2,
    },
    {
        kind: "video",
        mimeType: "video/vp8",
        clockRate: 90000,
        parameters: { "x-google-start-bitrate": 1000 },
    },
];

const createWorker = async () => {
    worker = await mediasoup.createWorker({
        logLevel: "warn",
        logTags: ["info", "ice", "dtls", "rtp", "srtp", "rtcp"],
        rtcMinPort: 10000,
        rtcMaxPort: 10100,
    });

    worker.on("died", () => {
        console.error("mediasoup worker died, exiting in 2 seconds...");
        setTimeout(() => process.exit(1), 2000);
    });

    return worker;
};

const initializeMediasoup = async () => {
    worker = await createWorker();
    router = await worker.createRouter({ mediaCodecs });
};

initializeMediasoup().catch((err) => {
    console.error("Failed to initialize mediasoup:", err);
    process.exit(1);
});

const createPlain = async () => {
    const t = await router.createPlainTransport({
        listenIp: { ip: "0.0.0.0", announcedIp: "127.0.0.1" }, // TODO: set announcedIp to your public/LAN IP if FFmpeg is remote
        rtcpMux: false,
        comedia: true,
    });

    console.log(`🎯 PlainTransport RTP=${t.tuple.localIp}:${t.tuple.localPort} RTCP=${t.rtcpTuple?.localPort}`);
    t.observer.on("rtp", () => console.log("📦 RTP from FFmpeg"));
    t.observer.on("close", () => console.log("❌ FFmpeg transport closed"));
    return t;
};

const createPlainTransport = async (router) => {
    const transport = await router.createPlainTransport({
        listenIp: { ip: "0.0.0.0", announcedIp: "127.0.0.1" },
        rtcpMux: false,
        comedia: true,
    });

    console.log(
        `🎯 Plain transport created: 
         RTP=${transport.tuple.localIp}:${transport.tuple.localPort}, 
         RTCP=${transport.rtcpTuple ? transport.rtcpTuple.localPort : "N/A"}`
    );

    transport.observer.on("close", () => console.log("❌ FFmpeg transport closed"));
    transport.observer.on("newproducer", (producer) => console.log("🎬 FFmpeg producer created:", producer.id));
    transport.observer.on("rtp", (packet) => console.log("📦 RTP packet received from FFmpeg"));

    return transport;
};

peers.on("connection", async (socket) => {
    console.log(`New peer connected: ${socket.id}`);

    // Initialize peer data
    peersMap.set(socket.id, {
        socket,
        transports: new Map(),
        producers: new Map(),
        consumers: new Map(),
        roomId: null,
    });

    socket.emit("connection-success", { socketId: socket.id });

    socket.on("disconnect", () => {
        console.log(`Peer disconnected: ${socket.id}`);
        const peerData = peersMap.get(socket.id);

        if (peerData) {
            peerData.transports.forEach((transport) => transport.close());
            peerData.producers.forEach((producer) => producer.close());
            peerData.consumers.forEach((consumer) => consumer.close());

            // Remove from room if in one
            if (peerData.roomId && rooms.has(peerData.roomId)) {
                const room = rooms.get(peerData.roomId);
                room.peers.delete(socket.id);

                // Notify other peers in the room
                room.peers.forEach((peerId) => {
                    const peer = peersMap.get(peerId);
                    if (peer) {
                        peer.socket.emit("producer-closed", { producerId: socket.id });
                    }
                });

                if (room.peers.size === 0) {
                    rooms.delete(peerData.roomId);
                }
            }
        }

        peersMap.delete(socket.id);
    });

    socket.on("join-room", async ({ roomId }, callback) => {
        try {
            if (!rooms.has(roomId)) {
                rooms.set(roomId, { peers: new Set(), router });
            }

            const room = rooms.get(roomId);
            room.peers.add(socket.id);

            const peerData = peersMap.get(socket.id);
            peerData.roomId = roomId;

            callback({ success: true });

            // 👇 Add this
            if (room.audioProducer && room.videoProducer) {
                socket.emit("producers-ready", {
                    audioProducerId: room.audioProducer.id,
                    videoProducerId: room.videoProducer.id,
                });
            }

        } catch (error) {
            console.error("join-room error:", error);
            callback({ success: false, error: error.message });
        }
    });

    socket.on("getRouterRtpCapabilities", (callback) => {
        const peerData = peersMap.get(socket.id);
        if (!peerData || !peerData.roomId) {
            return callback({ error: "Not in a room" });
        }

        const room = rooms.get(peerData.roomId);
        callback({ routerRtpCapabilities: room.router.rtpCapabilities });
    });

    socket.on("createWebRtcTransport", async ({ consumer }, callback) => {
        try {
            const peerData = peersMap.get(socket.id);
            const transport = await router.createWebRtcTransport({
                listenIps: [{ ip: "0.0.0.0", announcedIp: "127.0.0.1" }],
                enableUdp: true,
                enableTcp: true,
                preferUdp: true,
            });

            peerData.transports.set(consumer ? "consumer" : "producer", transport);

            console.log(
                `🔗 WebRtcTransport created for ${consumer ? "consumer" : "producer"}: ${transport.id}`
            );

            transport.observer.on("close", () =>
                console.log(`❌ WebRtcTransport closed: ${transport.id}`)
            );

            callback({
                id: transport.id,
                iceParameters: transport.iceParameters,
                iceCandidates: transport.iceCandidates,
                dtlsParameters: transport.dtlsParameters,
            });
        } catch (err) {
            console.error("createWebRtcTransport error:", err);
            callback({ error: err.message });
        }
    });

    /** Create FFmpeg plain transport */
    socket.on("createFfmpegTransports", async ({ roomId }, cb) => {
        try {
            const room = rooms.get(roomId);
            if (!room) throw new Error("Room does not exist");

            // close old ones if any
            room.audioTransport?.close();
            room.videoTransport?.close();

            room.audioTransport = await createPlain();
            room.videoTransport = await createPlain();

            cb({
                success: true,
                audio: {
                    ip: room.audioTransport.tuple.localIp,
                    rtpPort: room.audioTransport.tuple.localPort,
                    rtcpPort: room.audioTransport.rtcpTuple.localPort,
                },
                video: {
                    ip: room.videoTransport.tuple.localIp,
                    rtpPort: room.videoTransport.tuple.localPort,
                    rtcpPort: room.videoTransport.rtcpTuple.localPort,
                },
            });
        } catch (err) {
            console.error("createFfmpegTransports error:", err);
            cb({ success: false, error: err.message });
        }
    });
    // helper to generate RTP parameters that match FFmpeg
    const makeRtpParameters = (kind) => {
        if (kind === "audio") {
            return {
                mid: "a0",
                codecs: [{
                    mimeType: "audio/opus",
                    payloadType: AUDIO_PT,
                    clockRate: 48000,
                    channels: 2,
                    parameters: { "sprop-stereo": 1 },
                    rtcpFeedback: []
                }],
                headerExtensions: [],
                encodings: [{ ssrc: AUDIO_SSRC }],
                rtcp: { cname: "ffmpeg-stream", reducedSize: true }
            };
        }
        return {
            mid: "v0",
            codecs: [{
                mimeType: "video/vp8", // lower-case per RFC/mediasoup
                payloadType: VIDEO_PT,
                clockRate: 90000,
                parameters: {},
                rtcpFeedback: [
                    { type: "nack" },
                    { type: "nack", parameter: "pli" },
                    { type: "ccm", parameter: "fir" },
                ],
            }],
            headerExtensions: [],
            encodings: [{ ssrc: VIDEO_SSRC }],
            rtcp: { cname: "ffmpeg-stream", reducedSize: true }
        };
    };

    // 2) create BOTH producers before FFmpeg starts sending (like the script)
    socket.on("connectFfmpegProducers", async ({ roomId }, cb) => {
        try {
            const room = rooms.get(roomId);
            if (!room) throw new Error("Room does not exist");
            if (!room.audioTransport || !room.videoTransport) {
                throw new Error("FFmpeg transports not created");
            }

            // close old producers if any
            room.audioProducer?.close();
            room.videoProducer?.close();

            room.audioProducer = await room.audioTransport.produce({
                kind: "audio",
                rtpParameters: makeRtpParameters("audio"),
            });

            room.videoProducer = await room.videoTransport.produce({
                kind: "video",
                rtpParameters: makeRtpParameters("video"),
            });

            console.log(`🎬 Producers ready: audio=${room.audioProducer.id}, video=${room.videoProducer.id}`);
            cb({
                success: true,
                audioProducerId: room.audioProducer.id,
                videoProducerId: room.videoProducer.id,
            });
            // after creating producers
            socket.emit("producers-ready", {
                audioProducerId: room.audioProducer.id,
                videoProducerId: room.videoProducer.id,
            });

            socket.to(roomId).emit("producers-ready", {
                audioProducerId: room.audioProducer.id,
                videoProducerId: room.videoProducer.id,
            });


        } catch (err) {
            console.error("connectFfmpegProducers error:", err);
            cb({ success: false, error: err.message });
        }
    });

    // const logProducerStats = async (producer) => {
    //     if (!producer) return;
    //
    //     try {
    //         const stats = await producer.getStats();
    //         console.log(`📊 Stats for producer ${producer.id} (${producer.kind}):`);
    //         if (stats.length === 0) {
    //             console.log("   No stats yet.");
    //         } else {
    //             stats.forEach((stat) => {
    //                 console.log(`   Kind: ${stat.kind}, SSRC: ${stat.ssrc}, Packets Sent: ${stat.packetsSent || stat.packetsReceived}`);
    //             });
    //         }
    //     } catch (err) {
    //         console.error("Failed to get producer stats:", err);
    //     }
    // };
    //
    // // Periodically log stats for all producers
    // setInterval(() => {
    //     rooms.forEach((room, roomId) => {
    //         console.log(`\n=== Room: ${roomId} Producer Stats ===`);
    //
    //         // Peer producers
    //         room.peers.forEach((peerId) => {
    //             const peer = peersMap.get(peerId);
    //             if (!peer) return;
    //             peer.producers.forEach((producer) => logProducerStats(producer));
    //         });
    //
    //         // FFmpeg producer
    //         if (room.ffmpegProducer) {
    //             logProducerStats(room.ffmpegProducer);
    //         }
    //     });
    // }, 5000); // every 5 seconds

    socket.on(
        "connectConsumerTransport",
        async ({ dtlsParameters }, callback) => {
            try {
                const peerData = peersMap.get(socket.id);
                const transport = peerData.transports.get("consumer");

                if (!transport) {
                    throw new Error("Consumer transport not found");
                }

                await transport.connect({ dtlsParameters });
                callback({ success: true });
            } catch (error) {
                console.error("connectConsumerTransport error:", error);
                callback({ success: false, error: error.message });
            }
        }
    );

    socket.on("consume", async ({ rtpCapabilities, kind }, callback) => {
        try {
            const peerData = peersMap.get(socket.id);
            const transport = peerData.transports.get("consumer");

            const room = rooms.get(peerData.roomId);
            const producer = kind === "audio" ? room.audioProducer : room.videoProducer;

            if (!producer) {
                console.warn(`❌ No ${kind} producer yet for room ${peerData.roomId}`);
                return callback({ error: `${kind} producer not found` });
            }

            if (!router.canConsume({ producerId: producer.id, rtpCapabilities })) {
                throw new Error("Cannot consume");
            }

            const consumer = await transport.consume({
                producerId: producer.id,
                rtpCapabilities,
                paused: false,
            });

            peerData.consumers.set(consumer.id, consumer);

            callback({
                id: consumer.id,
                producerId: producer.id,
                kind: consumer.kind,
                rtpParameters: consumer.rtpParameters,
            });
        } catch (err) {
            console.error("consume error:", err);
            callback({ error: err.message });
        }
    });

    socket.on("resumeConsumer", async ({ consumerId }, callback) => {
        try {
            const peerData = peersMap.get(socket.id);
            const consumer = peerData.consumers.get(consumerId);

            if (!consumer) throw new Error("Consumer not found");

            await consumer.resume();
            callback({ success: true }); // ✅ Add success response
        } catch (error) {
            console.error("resumeConsumer error:", error);
            callback({ success: false, error: error.message });
        }
    });

    socket.on("getProducers", (callback) => {
        try {
            const peerData = peersMap.get(socket.id);
            const room = rooms.get(peerData.roomId);
            const producers = [];

            if (room.audioProducer) {
                producers.push({
                    id: room.audioProducer.id,
                    socketId: "ffmpeg",
                    kind: "audio",
                });
            }

            if (room.videoProducer) {
                producers.push({
                    id: room.videoProducer.id,
                    socketId: "ffmpeg",
                    kind: "video",
                });
            }

            console.log("getProducers", producers);
            callback({ producers });
        } catch (error) {
            console.error("getProducers error:", error);
            callback({ error: error.message });
        }
    });
});

server.listen(port, "0.0.0.0", () => {
    console.log("Server running on http://0.0.0.0:3001");
});

