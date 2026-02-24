import * as mediasoupClient from "mediasoup-client";
import { io } from "socket.io-client";

const socket = io("http://localhost:3001");

document.getElementById("startBtn").onclick = async () => {
    const stream = await navigator.mediaDevices.getUserMedia({ audio: true });

    socket.emit("getRtpCapabilities", async (rtpCapabilities) => {
        const device = new mediasoupClient.Device();
        await device.load({ routerRtpCapabilities: rtpCapabilities });

        socket.emit("createTransport", async (params) => {
            const transport = device.createSendTransport(params);

            transport.on("connect", ({ dtlsParameters }, callback) => {
                socket.emit("connectTransport", { dtlsParameters });
                callback();
            });

            transport.on("produce", ({ kind, rtpParameters }, callback) => {
                socket.emit("produce", { kind, rtpParameters }, ({ id }) => {
                    callback({ id });
                });
            });

            await transport.produce({
                track: stream.getAudioTracks()[0],
            });
        });
    });
};
