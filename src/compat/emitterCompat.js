import { normalizeChannel, parseKeyTopic } from '../protocol/topic.js';
import { createRateLimiter } from '../security/rateLimit.js';

function pushToClient(client, topic, body) {
    if (!client || client.closed || client._disconnectSent) return;
    client.deliver0({
        cmd: 'publish',
        topic,
        payload: Buffer.from(JSON.stringify(body), 'utf-8'),
        qos: 0,
        retain: false,
        dup: false,
    }, () => {});
}

export function attachEmitterCompat(broker, { keys = [], maxPayloadBytes = 1024 * 1024, cluster = null, keyAuthorizer = null, rateLimit = {} } = {}) {
    const validKeys = new Set(keys);
    const checkKey = typeof keyAuthorizer === 'function'
        ? keyAuthorizer
        : (key) => validKeys.has(key);
    const limiter = createRateLimiter(rateLimit);
    let rateLimitedDropped = 0;
    let unauthorizedPublishDropped = 0;
    const basePublish = broker.publish.bind(broker);
    const prevAuthorizePublish = broker.authorizePublish;
    const prevAuthorizeSubscribe = broker.authorizeSubscribe;
    const prevAuthorizeForward = broker.authorizeForward;
    const baseHandle = broker.handle.bind(broker);

    const watchers = new Map();
    const clientWatches = new Map();
    const channelSubs = new Map();
    const clientChannels = new Map();
    const clientOrigTopics = new Map();

    const whoOf = (client) => ({ id: client.id, username: client._sdsUsername || '' });

    const removeWatcher = (clientId, channel) => {
        const bucket = watchers.get(channel);
        if (!bucket) return;
        bucket.delete(clientId);
        if (!bucket.size) watchers.delete(channel);
    };

    const notifyWatchers = (channel, event, who) => {
        const bucket = watchers.get(channel);
        if (!bucket) return;
        const message = { channel, event, status: 200, who };
        for (const [clientId, entry] of bucket) {
            if (entry.changes && entry.client.id !== who.id) {
                pushToClient(entry.client, 'emitter/presence', message);
            }
        }
    };

    const recordOrigTopic = (client, originalTopic, cleanTopic) => {
        let map = clientOrigTopics.get(client.id);
        if (!map) {
            map = new Map();
            clientOrigTopics.set(client.id, map);
        }
        map.set(originalTopic, cleanTopic);
    };

    const forgetOrigTopicForClean = (clientId, cleanTopic) => {
        const map = clientOrigTopics.get(clientId);
        if (!map) return;
        for (const [orig, clean] of map) {
            if (clean === cleanTopic) map.delete(orig);
        }
        if (!map.size) clientOrigTopics.delete(clientId);
    };

    const removeLocalSubscriber = (client, channel) => {
        const bucket = channelSubs.get(channel);
        const entry = bucket && bucket.get(client.id);
        if (!entry || entry.client !== client) return false;
        bucket.delete(client.id);
        if (!bucket.size) channelSubs.delete(channel);
        return true;
    };

    broker.authorizePublish = (client, packet, cb) => {
        if (packet.payload && packet.payload.length > maxPayloadBytes) {
            return cb(new Error('payload exceeds maxPayloadBytes'));
        }
        if (typeof prevAuthorizePublish === 'function') {
            return prevAuthorizePublish(client, packet, cb);
        }
        cb();
    };

    broker.authorizeSubscribe = (client, sub, cb) => {
        const finish = (err, granted) => {
            if (err || granted === null || granted === false) return cb(err || null, null);
            const candidate = granted || sub;
            const parsed = parseKeyTopic(candidate.topic);
            if (!parsed || !checkKey(parsed.key, parsed.channel, 'subscribe')) {
                return cb(null, null);
            }
            recordOrigTopic(client, candidate.topic, parsed.channel);
            cb(null, { ...candidate, topic: parsed.channel, qos: 0 });
        };
        if (typeof prevAuthorizeSubscribe === 'function') {
            return prevAuthorizeSubscribe(client, sub, finish);
        }
        finish(null, sub);
    };

    broker.authorizeForward = (client, packet) => {
        const props = packet.properties;
        if (props && props._skipClientId !== undefined) {
            if (props._skipClientId === client.id) return null;
            const forwarded = typeof prevAuthorizeForward === 'function' ? prevAuthorizeForward(client, packet) : packet;
            if (!forwarded) return null;
            return { ...forwarded, properties: { ...forwarded.properties, _skipClientId: undefined } };
        }
        return typeof prevAuthorizeForward === 'function' ? prevAuthorizeForward(client, packet) : packet;
    };

    broker.handle = (conn, req) => {
        const client = baseHandle(conn, req);
        if (client && client._parser && typeof client._parser.prependListener === 'function') {
            client._parser.prependListener('packet', (packet) => {
                if (!packet || packet.cmd !== 'unsubscribe' || !Array.isArray(packet.unsubscriptions)) return;
                const map = client.id ? clientOrigTopics.get(client.id) : null;
                if (!map) return;
                packet.unsubscriptions = packet.unsubscriptions.map((t) => map.get(t) || t);
            });
        }
        return client;
    };

    broker.publish = (packet, client, done) => {
        if (typeof client === 'function') {
            done = client;
            client = null;
        }
        const finish = typeof done === 'function' ? done : () => {};

        if (client && !packet._internalClean && !limiter.allow(client)) {
            rateLimitedDropped++;
            return finish(null, false);
        }

        if (packet.topic === 'emitter/me/' || packet.topic === 'emitter/me') {
            if (client) {
                pushToClient(client, 'emitter/me', {
                    id: client.id,
                    username: client._sdsUsername || '',
                    status: 200,
                });
            }
            return finish(null, false);
        }

        if (packet.topic === 'emitter/presence/' || packet.topic === 'emitter/presence') {
            if (client) {
                let req = null;
                try {
                    req = JSON.parse(Buffer.from(packet.payload).toString('utf-8'));
                } catch {
                    req = null;
                }
                const channel = req && req.channel ? normalizeChannel(req.channel) : '';
                if (req && channel && checkKey(req.key, channel, 'subscribe')) {
                    let bucket = watchers.get(channel);
                    if (!bucket) {
                        bucket = new Map();
                        watchers.set(channel, bucket);
                    }
                    const prevChanges = bucket.get(client.id)?.changes === true;
                    const changes = req.changes === false ? false : (req.changes === true || prevChanges);
                    bucket.set(client.id, { client, changes });

                    let watched = clientWatches.get(client.id);
                    if (!watched) {
                        watched = new Set();
                        clientWatches.set(client.id, watched);
                    }
                    watched.add(channel);

                    if (req.status === true) {
                        const subs = channelSubs.get(channel);
                        const byId = new Map();
                        if (subs) {
                            for (const s of subs.values()) {
                                byId.set(s.id, { id: s.id, username: s.username });
                            }
                        }
                        if (cluster && typeof cluster.getRemoteSubscribers === 'function') {
                            for (const s of cluster.getRemoteSubscribers(channel)) {
                                if (!byId.has(s.id)) byId.set(s.id, { id: s.id, username: s.username });
                            }
                        }
                        pushToClient(client, 'emitter/presence', {
                            channel,
                            event: 'status',
                            status: 200,
                            who: Array.from(byId.values()),
                        });
                    }
                }
            }
            return finish(null, false);
        }

        if (packet.topic.startsWith('$SYS/') || packet._internalClean) {
            return basePublish(packet, client, finish);
        }

        const parsed = parseKeyTopic(packet.topic);
        if (!parsed || !checkKey(parsed.key, parsed.channel, 'publish')) {
            if (parsed) unauthorizedPublishDropped++;
            return finish(null, false);
        }

        const meZero = parsed.params.get('me') === '0' && client;
        const cleanPacket = {
            cmd: 'publish',
            topic: parsed.channel,
            payload: packet.payload,
            qos: 0,
            retain: false,
            dup: false,
        };
        if (meZero) {
            cleanPacket.properties = { _skipClientId: client.id };
        }
        if (cluster && typeof cluster.publish === 'function') {
            cluster.publish({
                topic: parsed.channel,
                payload: packet.payload,
                skipClientId: meZero ? client.id : null,
            });
        }
        return basePublish(cleanPacket, client, finish);
    };

    broker.on('subscribe', (subs, client) => {
        for (const s of Array.isArray(subs) ? subs : []) {
            const topic = s && typeof s.topic === 'string' ? s.topic : '';
            if (!topic || topic.startsWith('emitter/') || topic.startsWith('$')) continue;
            const channel = normalizeChannel(topic);

            let subsBucket = channelSubs.get(channel);
            if (!subsBucket) {
                subsBucket = new Map();
                channelSubs.set(channel, subsBucket);
            }
            subsBucket.set(client.id, { client, id: client.id, username: client._sdsUsername || '' });

            let clientSet = clientChannels.get(client.id);
            if (!clientSet) {
                clientSet = new Set();
                clientChannels.set(client.id, clientSet);
            }
            clientSet.add(channel);
            notifyWatchers(channel, 'subscribe', whoOf(client));
            if (cluster && typeof cluster.presenceEvent === 'function') {
                cluster.presenceEvent({ channel, event: 'subscribe', who: whoOf(client) });
            }
        }
    });

    broker.on('unsubscribe', (topics, client) => {
        if (!client) return;
        for (const rawTopic of Array.isArray(topics) ? topics : []) {
            if (typeof rawTopic !== 'string' || !rawTopic || rawTopic.startsWith('emitter/') || rawTopic.startsWith('$')) continue;
            const channel = normalizeChannel(rawTopic);
            forgetOrigTopicForClean(client.id, channel);
            const clientSet = clientChannels.get(client.id);
            if (clientSet) {
                clientSet.delete(channel);
                if (!clientSet.size) clientChannels.delete(client.id);
            }
            if (removeLocalSubscriber(client, channel)) {
                notifyWatchers(channel, 'unsubscribe', whoOf(client));
                if (cluster && typeof cluster.presenceEvent === 'function') {
                    cluster.presenceEvent({ channel, event: 'unsubscribe', who: whoOf(client) });
                }
            }
        }
    });

    broker.on('clientDisconnect', (client) => {
        const watched = clientWatches.get(client.id);
        if (watched) {
            for (const channel of watched) removeWatcher(client.id, channel);
            clientWatches.delete(client.id);
        }

        const channels = clientChannels.get(client.id);
        if (channels) {
            for (const channel of channels) {
                if (removeLocalSubscriber(client, channel)) {
                    notifyWatchers(channel, 'unsubscribe', whoOf(client));
                    if (cluster && typeof cluster.presenceEvent === 'function') {
                        cluster.presenceEvent({ channel, event: 'unsubscribe', who: whoOf(client) });
                    }
                }
            }
            clientChannels.delete(client.id);
        }
        clientOrigTopics.delete(client.id);
    });

    return {
        stats: () => ({
            clients: broker.connectedClients,
            watchedChannels: watchers.size,
            channelsWithSubs: channelSubs.size,
            rateLimitedDropped,
            unauthorizedPublishDropped,
        }),
        deliverClusterPublish: ({ topic, payload, skipClientId = null }) => {
            const cleanPacket = {
                cmd: 'publish',
                topic,
                payload,
                qos: 0,
                retain: false,
                dup: false,
            };
            if (skipClientId) cleanPacket.properties = { _skipClientId: skipClientId };
            return basePublish(cleanPacket, null, () => {});
        },
        deliverClusterPresence: ({ channel, event, who }) => {
            notifyWatchers(channel, event, who);
        },
        localSnapshot: () => {
            const out = {};
            for (const [channel, bucket] of channelSubs) {
                out[channel] = Array.from(bucket.values(), (s) => ({ id: s.id, username: s.username }));
            }
            return out;
        },
        close: () => {
            limiter.reset();
            watchers.clear();
            clientWatches.clear();
            channelSubs.clear();
            clientChannels.clear();
            clientOrigTopics.clear();
        },
    };
}
