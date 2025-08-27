// --- in your node-side client/spawner file ---
import { io } from "socket.io-client";
import { spawn } from "child_process";
import {
    AUDIO_PT, AUDIO_SSRC,
    VIDEO_PT, VIDEO_SSRC
} from "./Constants.js";

const socket = io("http://localhost:4000/mediasoup");
const ROOM_ID = "demo-room";

socket.on("connect", () => {
    console.log("Connected:", socket.id);

    // 1) join
    socket.emit("join-room", { roomId: ROOM_ID }, (res) => {
        if (!res.success) return console.error("Failed to join room");

        // 2) create audio+video transports
        socket.emit("createFfmpegTransports", { roomId: ROOM_ID }, (res2) => {
            if (!res2.success) return console.error(res2.error);

            const { audio, video } = res2;

            // Build RTP URLs including RTCP and pkt_size
            const audioRtpUrl = `rtp://${audio.ip}:${audio.rtpPort}?rtcpport=${audio.rtcpPort}&pkt_size=1200`;
            const videoRtpUrl = `rtp://${video.ip}:${video.rtpPort}?rtcpport=${video.rtcpPort}&pkt_size=1200`;

            // 3) create audio+video producers on server (before ffmpeg starts)
            socket.emit("connectFfmpegProducers", { roomId: ROOM_ID }, (res3) => {
                if (!res3.success) return console.error(res3.error);
                console.log("Producers ready:", res3);

                // 4) spawn FFmpeg (audio=Opus PT=100 SSRC=1111, video=VP8 PT=101 SSRC=2222)
                //    This mirrors the bash script flags.
                const ffArgs = [
                    "-re",
                    "-stream_loop", "-1",
                    "-i", "/home/arooj/Downloads/video.mp4",

                    // audio → Opus @48kHz stereo, to audioRtpUrl
                    "-map", "0:a:0",
                    "-acodec", "libopus", "-ab", "128k", "-ac", "2", "-ar", "48000",

                    // video → VP8 realtime, to videoRtpUrl
                    "-map", "0:v:0",
                    "-pix_fmt", "yuv420p", "-c:v", "libvpx", "-b:v", "1000k",
                    "-deadline", "realtime", "-cpu-used", "4",

                    "-f", "tee",
                    `[select=a:f=rtp:ssrc=${AUDIO_SSRC}:payload_type=${AUDIO_PT}]${audioRtpUrl}|` +
                    `[select=v:f=rtp:ssrc=${VIDEO_SSRC}:payload_type=${VIDEO_PT}]${videoRtpUrl}`,
                ];

                console.log("Launching FFmpeg with:\nffmpeg " + ffArgs.join(" "));
                const ffmpeg = spawn("ffmpeg", ffArgs);

                ffmpeg.stderr.on("data", (d) => process.stderr.write(d));
                ffmpeg.on("close", (code) =>
                    console.log(`FFmpeg exited with code ${code}`)
                );
            });
        });
    });
});
