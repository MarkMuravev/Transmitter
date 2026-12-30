import net from 'node:net';
import tls from 'node:tls';
import http from 'node:http';
import { createRequire } from 'node:module';
import { Aedes } from 'aedes';
import { attachEmitterCompat } from '../compat/emitterCompat.js';
import { attachMeshCluster } from '../cluster/meshCluster.js';

const require = createRequire(import.meta.url);
const websocketStream = require('websocket-stream');

function closeServer(server) {
    return new Promise((resolve) => {
        if (!server || !server.listening) return resolve();
        server.close(() => resolve());
    });
}

export async function createTransmitter(options) {
    const {
        keys,
        host = '0.0.0.0',
        mqttsPort = 8883,
        mqttPort = null,
        wsPort = null,
        healthPort = null,
        tlsKey,
        tlsCert,
        maxPayloadBytes,
        cluster = null,
    } = options;

    if (!tlsKey || !tlsCert) {
        throw new Error('Для TLS-порта нужны tlsKey и tlsCert');
    }

    const broker = new Aedes({
        maxClientsIdLength: 64,
        connectTimeout: 15000,
        drainTimeout: 30000,
        keepaliveLimit: 120,
        authenticate: (client, username, password, cb) => {
            client._sdsUsername = username || '';
            cb(null, true);
        },
    });

    await broker.listen();

    let mesh = null;
    const compat = attachEmitterCompat(broker, {
        keys,
        maxPayloadBytes,
        cluster: {
            publish: (msg) => { if (mesh) mesh.bridge.publish(msg); },
            presenceEvent: (ev) => { if (mesh) mesh.bridge.presenceEvent(ev); },
            getRemoteSubscribers: (channel) => (mesh ? mesh.bridge.getRemoteSubscribers(channel) : []),
        },
    });

    if (cluster) {
        mesh = attachMeshCluster(broker, compat, {
            ...cluster,
            host: cluster.host || host,
            port: cluster.port ?? 9444,
            key: tlsKey,
            cert: tlsCert,
            maxPayloadBytes,
        });
    }

    const httpUpgradeServer = http.createServer();
    httpUpgradeServer.timeout = 0;
    httpUpgradeServer.requestTimeout = 0;
    httpUpgradeServer.headersTimeout = 0;
    httpUpgradeServer.keepAliveTimeout = 0;
    httpUpgradeServer.on('error', () => {});
    websocketStream.createServer({ server: httpUpgradeServer }, (stream) => broker.handle(stream));

    const tlsServer = tls.createServer({ key: tlsKey, cert: tlsCert });
    tlsServer.on('secureConnection', (socket) => {
        socket.on('error', () => {});
        socket.setNoDelay(true);
        socket.once('readable', () => {
            const firstByte = socket.read(1);
            if (!firstByte) return;
            socket.unshift(firstByte);
            if (firstByte[0] === 0x47) {
                socket.pause();
                httpUpgradeServer.emit('connection', socket);
            } else {
                broker.handle(socket);
            }
            socket.emit('readable');
        });
    });

    let plainTcpServer = null;
    let plainHttpServer = null;
    let healthServer = null;
    const openSockets = new Set();
    const trackSockets = (server) => {
        server.on('connection', (s) => {
            openSockets.add(s);
            s.on('close', () => openSockets.delete(s));
        });
    };
    trackSockets(tlsServer);

    if (mqttPort !== null) {
        plainTcpServer = net.createServer((s) => broker.handle(s));
        trackSockets(plainTcpServer);
    }

    if (wsPort !== null) {
        plainHttpServer = http.createServer();
        plainHttpServer.timeout = 0;
        plainHttpServer.requestTimeout = 0;
        websocketStream.createServer({ server: plainHttpServer }, (stream) => broker.handle(stream));
        trackSockets(plainHttpServer);
    }

    if (healthPort !== null) {
        healthServer = http.createServer((req, res) => {
            if (req.url === '/healthz' || req.url === '/') {
                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ ok: true, ...compat.stats(), ...(mesh ? { cluster: mesh.stats() } : {}) }));
            } else {
                res.writeHead(404);
                res.end();
            }
        });
        trackSockets(healthServer);
    }

    const listen = (server, port) => new Promise((resolve, reject) => {
        const onError = (err) => reject(err);
        server.once('error', onError);
        server.listen(port, host, () => {
            server.off('error', onError);
            resolve(server.address().port);
        });
    });

    const start = async () => {
        const bound = { mqtts: await listen(tlsServer, mqttsPort) };
        if (plainTcpServer) bound.mqtt = await listen(plainTcpServer, mqttPort);
        if (plainHttpServer) bound.ws = await listen(plainHttpServer, wsPort);
        if (healthServer) bound.health = await listen(healthServer, healthPort);
        if (mesh) bound.cluster = await mesh.start();
        return bound;
    };

    const close = async () => {
        for (const s of openSockets) s.destroy();
            if (mesh) await mesh.close();
        compat.close();
        await Promise.all([
            new Promise((resolve) => broker.close(() => resolve())),
            closeServer(tlsServer),
            closeServer(plainTcpServer),
            closeServer(plainHttpServer),
            closeServer(healthServer),
        ]);
        httpUpgradeServer.close();
    };

    return { broker, compat, cluster: mesh, start, close };
}
