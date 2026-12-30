import tls from 'node:tls';
import net from 'node:net';
import { createHmac, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto';
import { normalizeChannel } from '../protocol/topic.js';

const unref = (timer) => {
    if (timer && typeof timer.unref === 'function') timer.unref();
    return timer;
};

function closeServer(server) {
    return new Promise((resolve) => {
        if (!server || !server.listening) return resolve();
        server.close(() => resolve());
    });
}

function parsePeer(peer) {
    if (peer && typeof peer === 'object' && peer.host && Number.isFinite(Number(peer.port))) {
        return { host: String(peer.host), port: Number(peer.port) };
    }
    const str = String(peer || '').trim();
    const idx = str.lastIndexOf(':');
    if (idx <= 0) return null;
    const host = str.slice(0, idx);
    const port = Number(str.slice(idx + 1));
    if (!host || !Number.isInteger(port) || port <= 0 || port > 65535) return null;
    return { host, port };
}

export function attachMeshCluster(broker, compat, options) {
    const {
        nodeId,
        secret,
        peers = [],
        host = '0.0.0.0',
        port = 9444,
        key,
        cert,
        ca = undefined,
        rejectUnauthorized = false,
        maxPayloadBytes = 1024 * 1024,
        maxBufferedBytes = 8 * 1024 * 1024,
        dedupeMax = 50000,
        snapshotIntervalMs = 5000,
        peerTtlMs = 15000,
        heartbeatIntervalMs = 5000,
        linkIdleTimeoutMs = 20000,
        handshakeTimeoutMs = 5000,
        maxClockSkewMs = 5 * 60 * 1000,
        reconnectMinMs = 1000,
        reconnectMaxMs = 15000,
    } = options || {};

    if (typeof nodeId !== 'string' || !nodeId) {
        throw new Error('Кластеру нужен непустой nodeId (NODE_ID)');
    }
    if (typeof secret !== 'string' || secret.length < 8) {
        throw new Error('Кластеру нужен secret (CLUSTER_SECRET) длиной не менее 8 символов');
    }
    if (!key || !cert) {
        throw new Error('Кластерному TLS-серверу нужны key и cert');
    }

    const server = tls.createServer({ key, cert });
    server.on('error', () => {});
    const rawSockets = new Set();
    server.on('connection', (socket) => {
        rawSockets.add(socket);
        socket.on('close', () => rawSockets.delete(socket));
    });

    const allLinks = new Set();
    const linksByNodeId = new Map();
    const remotePresence = new Map();
    const dedupeIds = new Map();
    const dialers = [];
    let closed = false;
    let started = false;

    const hmacOf = (id, ts, nonce) =>
        createHmac('sha256', secret).update(`${id}:${ts}:${nonce}`).digest('hex');

    const makeHello = () => {
        const ts = Date.now();
        const nonce = randomBytes(12).toString('hex');
        return { kind: 'hello', nodeId, ts, nonce, hmac: hmacOf(nodeId, ts, nonce) };
    };

    const verifyHello = (frame) => {
        if (!frame || typeof frame.nodeId !== 'string' || !frame.nodeId || frame.nodeId === nodeId) return false;
        if (!Number.isFinite(frame.ts) || Math.abs(Date.now() - frame.ts) > maxClockSkewMs) return false;
        if (typeof frame.nonce !== 'string' || frame.nonce.length < 8) return false;
        if (typeof frame.hmac !== 'string') return false;
        const expected = Buffer.from(hmacOf(frame.nodeId, frame.ts, frame.nonce), 'hex');
        const actual = Buffer.from(frame.hmac, 'hex');
        if (expected.length !== actual.length || expected.length === 0) return false;
        return timingSafeEqual(expected, actual);
    };

    const hasSeen = (id) => {
        if (dedupeIds.has(id)) {
            dedupeIds.delete(id);
            dedupeIds.set(id, 1);
            return true;
        }
        dedupeIds.set(id, 1);
        if (dedupeIds.size > dedupeMax) {
            const oldest = dedupeIds.keys().next().value;
            dedupeIds.delete(oldest);
        }
        return false;
    };

    const sendSerialized = (link, line) => {
        if (link.closed || link.socket.destroyed) return false;
        if (link.socket.writableLength + line.length > maxBufferedBytes) {
            link.socket.destroy();
            return false;
        }
        link.socket.write(line, 'utf8');
        return true;
    };

    const sendFrame = (link, obj) => sendSerialized(link, `${JSON.stringify(obj)}\n`);

    const broadcast = (obj) => {
        const line = `${JSON.stringify(obj)}\n`;
        for (const link of linksByNodeId.values()) {
            if (link.ready) sendSerialized(link, line);
        }
    };

    const buildSnapshot = () => ({ kind: 'presence-snapshot', ts: Date.now(), channels: compat.localSnapshot() });

    const destroyLink = (link) => {
        if (!link.socket.destroyed) link.socket.destroy();
    };

    const scheduleReconnect = (d) => {
        if (closed || d.stopped || d.timer) return;
        const exp = Math.min(reconnectMaxMs, reconnectMinMs * Math.pow(1.8, Math.min(d.attempt++, 10)));
        const delay = Math.min(reconnectMaxMs, Math.round(exp * (0.85 + Math.random() * 0.3)));
        d.timer = unref(setTimeout(() => {
            d.timer = null;
            dial(d);
        }, delay));
    };

    const linkPriority = (dir, remoteNodeId) => {
        const preferred = (dir === 'out' && nodeId < remoteNodeId) || (dir === 'in' && nodeId > remoteNodeId);
        return preferred ? 2 : 1;
    };

    const registerReadyLink = (link) => {
        clearTimeout(link.hsTimer);
        link.hsTimer = null;
        link.ready = true;
        link.priority = linkPriority(link.dir, link.remoteNodeId);
        if (link.dialer) {
            link.dialer.knownRemoteNodeId = link.remoteNodeId;
            link.dialer.attempt = 0;
            link.dialer.activeLink = link;
        }
        const existing = linksByNodeId.get(link.remoteNodeId);
        if (existing && existing !== link && !existing.closed) {
            if (existing.priority >= link.priority) {
                link.rejectedDuplicate = true;
                destroyLink(link);
                return;
            }
            if (linksByNodeId.get(link.remoteNodeId) === existing) {
                linksByNodeId.delete(link.remoteNodeId);
            }
            destroyLink(existing);
        }
        linksByNodeId.set(link.remoteNodeId, link);
        sendFrame(link, buildSnapshot());
    };

    const getRemoteEntry = (id) => {
        let entry = remotePresence.get(id);
        if (!entry) {
            entry = { snapshotAt: Date.now(), channels: new Map() };
            remotePresence.set(id, entry);
        }
        return entry;
    };

    const handlePub = (link, frame) => {
        if (frame.originNode !== link.remoteNodeId || link.remoteNodeId === nodeId) return;
        if (typeof frame.id !== 'string' || !frame.id) return;
        if (hasSeen(frame.id)) return;
        if (typeof frame.topic !== 'string' || !frame.topic || frame.topic.length > 65535) return;
        if (frame.topic.startsWith('$') || frame.topic.startsWith('emitter/')) return;
        if (typeof frame.payloadB64 !== 'string') return;
        const payload = Buffer.from(frame.payloadB64, 'base64');
        if (payload.length > maxPayloadBytes) return;
        const skipClientId = typeof frame.skipClientId === 'string' && frame.skipClientId ? frame.skipClientId : null;
        compat.deliverClusterPublish({ topic: frame.topic, payload, skipClientId });
    };

    const handlePresenceEvent = (link, frame) => {
        if (frame.originNode !== link.remoteNodeId || link.remoteNodeId === nodeId) return;
        if (typeof frame.id !== 'string' || !frame.id) return;
        if (hasSeen(frame.id)) return;
        if (typeof frame.channel !== 'string' || !frame.channel) return;
        if (frame.channel.startsWith('$') || frame.channel.startsWith('emitter/')) return;
        if (frame.event !== 'subscribe' && frame.event !== 'unsubscribe') return;
        const rawWho = frame.who;
        if (!rawWho || typeof rawWho !== 'object' || typeof rawWho.id !== 'string' || !rawWho.id) return;
        const who = { id: rawWho.id, username: typeof rawWho.username === 'string' ? rawWho.username : '' };
        const channel = normalizeChannel(frame.channel);

        const entry = getRemoteEntry(link.remoteNodeId);
        let bucket = entry.channels.get(channel);
        let notify = true;
        if (frame.event === 'subscribe') {
            if (!bucket) {
                bucket = new Map();
                entry.channels.set(channel, bucket);
            }
            if (bucket.has(who.id)) notify = false;
            bucket.set(who.id, who);
        } else if (bucket) {
            bucket.delete(who.id);
            if (!bucket.size) entry.channels.delete(channel);
        }

        if (notify) compat.deliverClusterPresence({ channel, event: frame.event, who });
    };

    const handleSnapshot = (link, frame) => {
        if (link.remoteNodeId === nodeId) return;
        if (!frame.channels || typeof frame.channels !== 'object' || Array.isArray(frame.channels)) return;
        const channels = new Map();
        for (const [rawChannel, list] of Object.entries(frame.channels)) {
            if (typeof rawChannel !== 'string' || !rawChannel || rawChannel.startsWith('$') || rawChannel.startsWith('emitter/')) continue;
            if (!Array.isArray(list)) continue;
            const channel = normalizeChannel(rawChannel);
            const bucket = new Map();
            for (const item of list) {
                if (item && typeof item.id === 'string' && item.id) {
                    bucket.set(item.id, { id: item.id, username: typeof item.username === 'string' ? item.username : '' });
                }
            }
            if (bucket.size) channels.set(channel, bucket);
        }
        remotePresence.set(link.remoteNodeId, { snapshotAt: Date.now(), channels });
    };

    const handleFrame = (link, frame) => {
        if (!frame || typeof frame !== 'object') {
            destroyLink(link);
            return;
        }
        link.lastRxAt = Date.now();

        if (!link.helloReceived) {
            if (frame.kind !== 'hello' || !link.helloSent || !verifyHello(frame)) {
                destroyLink(link);
                return;
            }
            link.helloReceived = true;
            link.remoteNodeId = frame.nodeId;
            registerReadyLink(link);
            return;
        }

        if (!link.ready) return;

        switch (frame.kind) {
            case 'ping':
                sendFrame(link, { kind: 'pong', ts: Date.now() });
                break;
            case 'pong':
                break;
            case 'pub':
                handlePub(link, frame);
                break;
            case 'presence-event':
                handlePresenceEvent(link, frame);
                break;
            case 'presence-snapshot':
                handleSnapshot(link, frame);
                break;
            default:
                break;
        }
    };

    const onSocketData = (link, chunk) => {
        link.lastRxAt = Date.now();
        link.buf += chunk;
        if (link.buf.length > maxBufferedBytes) {
            destroyLink(link);
            return;
        }
        let idx;
        while ((idx = link.buf.indexOf('\n')) !== -1) {
            let line = link.buf.slice(0, idx);
            link.buf = link.buf.slice(idx + 1);
            if (line.endsWith('\r')) line = line.slice(0, -1);
            if (!line.trim()) continue;
            let frame;
            try {
                frame = JSON.parse(line);
            } catch {
                destroyLink(link);
                return;
            }
            handleFrame(link, frame);
            if (link.closed || link.socket.destroyed) return;
        }
    };

    const onLinkClose = (link) => {
        if (link.closed) return;
        link.closed = true;
        if (link.hsTimer) {
            clearTimeout(link.hsTimer);
            link.hsTimer = null;
        }
        allLinks.delete(link);
        if (link.remoteNodeId && linksByNodeId.get(link.remoteNodeId) === link) {
            linksByNodeId.delete(link.remoteNodeId);
        }
        if (link.dialer) {
            if (link.dialer.activeLink === link) link.dialer.activeLink = null;
            if (!closed && !link.dialer.stopped) {
                if (link.rejectedDuplicate && link.dialer.knownRemoteNodeId) {
                    const existing = linksByNodeId.get(link.dialer.knownRemoteNodeId);
                    if (existing && existing.ready && !existing.closed) return;
                }
                scheduleReconnect(link.dialer);
            }
        }
        if (!closed && link.remoteNodeId) {
            for (const d of dialers) {
                if (!d.timer && !d.stopped && d.knownRemoteNodeId === link.remoteNodeId) {
                    scheduleReconnect(d);
                }
            }
        }
    };

    const setupLink = (socket, dir, dialer) => {
        socket.setNoDelay(true);
        socket.setEncoding('utf8');
        const link = {
            socket,
            dir,
            dialer: dialer || null,
            remoteNodeId: null,
            ready: false,
            helloReceived: false,
            helloSent: false,
            closed: false,
            buf: '',
            lastRxAt: Date.now(),
            hsTimer: null,
            priority: 1,
        };
        allLinks.add(link);
        link.hsTimer = unref(setTimeout(() => {
            if (!link.ready) destroyLink(link);
        }, handshakeTimeoutMs));
        socket.on('data', (chunk) => onSocketData(link, chunk));
        socket.on('error', () => {});
        socket.on('close', () => onLinkClose(link));
        socket.on('end', () => {
            if (!socket.destroyed) socket.destroy();
        });
        return link;
    };

    const dial = (d) => {
        if (closed || d.stopped) return;
        if (d.activeLink && !d.activeLink.closed && !d.activeLink.socket.destroyed) {
            scheduleReconnect(d);
            return;
        }
        if (d.knownRemoteNodeId) {
            const existing = linksByNodeId.get(d.knownRemoteNodeId);
            if (existing && existing.ready && !existing.closed) {
                scheduleReconnect(d);
                return;
            }
        }
        let socket;
        try {
            socket = tls.connect({
                host: d.host,
                port: d.port,
                ca,
                rejectUnauthorized,
                servername: net.isIP(d.host) ? undefined : d.host,
            });
        } catch {
            scheduleReconnect(d);
            return;
        }
        const link = setupLink(socket, 'out', d);
        socket.once('secureConnect', () => {
            if (link.closed || link.socket.destroyed) return;
            link.helloSent = true;
            sendFrame(link, makeHello());
        });
    };

    server.on('secureConnection', (socket) => {
        const link = setupLink(socket, 'in', null);
        link.helloSent = true;
        sendFrame(link, makeHello());
    });

    for (const rawPeer of Array.isArray(peers) ? peers : []) {
        const parsed = parsePeer(rawPeer);
        if (!parsed) continue;
        dialers.push({
            key: `${parsed.host}:${parsed.port}`,
            host: parsed.host,
            port: parsed.port,
            timer: null,
            attempt: 0,
            knownRemoteNodeId: null,
            activeLink: null,
            stopped: false,
        });
    }

    const snapshotTimer = unref(setInterval(() => {
        if (!closed) broadcast(buildSnapshot());
    }, snapshotIntervalMs));

    const heartbeatTimer = unref(setInterval(() => {
        if (closed) return;
        const now = Date.now();
        for (const link of linksByNodeId.values()) {
            if (now - link.lastRxAt > linkIdleTimeoutMs) {
                destroyLink(link);
            } else {
                sendFrame(link, { kind: 'ping', ts: now });
            }
        }
    }, heartbeatIntervalMs));

    const start = async () => {
        if (started) return server.address().port;
        started = true;
        const boundPort = await new Promise((resolve, reject) => {
            const onError = (err) => reject(err);
            server.once('error', onError);
            server.listen(port, host, () => {
                server.off('error', onError);
                resolve(server.address().port);
            });
        });
        for (const d of dialers) {
            d.timer = unref(setTimeout(() => {
                d.timer = null;
                dial(d);
            }, Math.floor(Math.random() * 50)));
        }
        return boundPort;
    };

    const close = async () => {
        if (closed) return;
        closed = true;
        clearInterval(snapshotTimer);
        clearInterval(heartbeatTimer);
        for (const d of dialers) {
            d.stopped = true;
            if (d.timer) {
                clearTimeout(d.timer);
                d.timer = null;
            }
        }
        for (const link of Array.from(allLinks)) {
            if (link.hsTimer) clearTimeout(link.hsTimer);
            link.socket.destroy();
        }
        for (const socket of rawSockets) socket.destroy();
        rawSockets.clear();
        allLinks.clear();
        linksByNodeId.clear();
        remotePresence.clear();
        dedupeIds.clear();
        await closeServer(server);
    };

    return {
        start,
        close,
        dropLinks: () => {
            for (const link of Array.from(allLinks)) destroyLink(link);
        },
        stats: () => ({
            nodeId,
            peersConfigured: dialers.length,
            links: linksByNodeId.size,
        }),
        bridge: {
            publish: ({ topic, payload, skipClientId = null }) => {
                if (closed) return;
                const buf = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
                broadcast({
                    id: randomUUID(),
                    kind: 'pub',
                    originNode: nodeId,
                    topic,
                    payloadB64: buf.toString('base64'),
                    skipClientId: skipClientId || null,
                });
            },
            presenceEvent: ({ channel, event, who }) => {
                if (closed) return;
                broadcast({
                    id: randomUUID(),
                    kind: 'presence-event',
                    originNode: nodeId,
                    channel,
                    event,
                    who: { id: who.id, username: who.username },
                });
            },
            getRemoteSubscribers: (channel) => {
                const now = Date.now();
                const out = new Map();
                for (const entry of remotePresence.values()) {
                    if (now - entry.snapshotAt > peerTtlMs) continue;
                    const bucket = entry.channels.get(channel);
                    if (!bucket) continue;
                    for (const s of bucket.values()) {
                        if (!out.has(s.id)) out.set(s.id, { id: s.id, username: s.username });
                    }
                }
                return Array.from(out.values());
            },
        },
    };
}
