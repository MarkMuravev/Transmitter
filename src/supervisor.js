import tls from 'node:tls';
import dgram from 'node:dgram';

const encodeVarLen = (n) => {
    const bytes = [];
    do {
        let digit = n % 128;
        n = Math.floor(n / 128);
        if (n > 0) digit |= 0x80;
        bytes.push(digit);
    } while (n > 0);
    return Buffer.from(bytes);
};

const encodeStr = (s) => {
    const b = Buffer.from(String(s), 'utf8');
    const len = Buffer.alloc(2);
    len.writeUInt16BE(b.length);
    return Buffer.concat([len, b]);
};

const mqttPacket = (header, body) => Buffer.concat([Buffer.from([header]), encodeVarLen(body.length), body]);

const uint16 = (value) => {
    const b = Buffer.alloc(2);
    b.writeUInt16BE(value);
    return b;
};

const buildConnect = (clientId) => mqttPacket(0x10, Buffer.concat([
    encodeStr('MQTT'),
    Buffer.from([4, 0x02]),
    uint16(30),
    encodeStr(clientId),
]));

const buildSubscribe = (messageId, topic) => mqttPacket(0x82, Buffer.concat([
    uint16(messageId),
    encodeStr(topic),
    Buffer.from([0]),
]));

const buildPublish = (topic, payload) => mqttPacket(0x30, Buffer.concat([
    encodeStr(topic),
    Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload), 'utf8'),
]));

function extractPackets(buffer) {
    const packets = [];
    let offset = 0;
    while (offset + 2 <= buffer.length) {
        let len = 0;
        let multiplier = 1;
        let pos = offset + 1;
        let complete = false;
        while (pos < buffer.length && pos <= offset + 4) {
            const byte = buffer[pos];
            len += (byte & 0x7f) * multiplier;
            pos++;
            if ((byte & 0x80) === 0) {
                complete = true;
                break;
            }
            multiplier *= 128;
        }
        if (!complete || pos + len > buffer.length) break;
        packets.push({ header: buffer[offset], body: buffer.subarray(pos, pos + len) });
        offset = pos + len;
    }
    return { packets, rest: buffer.subarray(offset) };
}

export function createSelfTestProbe({
    host = '127.0.0.1',
    port,
    key,
    timeoutMs = 5000,
    rejectUnauthorized = false,
    channel = '__transmitter_watchdog/',
} = {}) {
    if (!port || !key) throw new Error('Для self-test probe нужны port и key');

    return () => new Promise((resolve) => {
        const startedAt = Date.now();
        const token = `wd-${process.pid}-${startedAt}-${Math.random().toString(16).slice(2)}`;
        const filter = `${key}/${channel}`;
        let settled = false;
        let socket = null;
        let rx = Buffer.alloc(0);
        let stage = 'connect';
        let subscribed = false;
        let gotPayload = false;
        let gotMe = false;

        const timer = setTimeout(() => {
            finish({ ok: false, error: `probe timeout (${timeoutMs} мс), стадия ${stage}` });
        }, timeoutMs);

        const finish = (result) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            if (socket) {
                socket.removeAllListeners('close');
                try {
                    socket.end(Buffer.from([0xe0, 0x00]));
                } catch {}
                socket.destroy();
            }
            resolve({ latencyMs: Date.now() - startedAt, ...result });
        };

        timer.unref();

        try {
            socket = tls.connect({
                host,
                port,
                rejectUnauthorized,
                servername: host === '127.0.0.1' ? 'localhost' : host,
            });
        } catch (err) {
            finish({ ok: false, error: err.message });
            return;
        }

        socket.setNoDelay(true);
        socket.on('error', (err) => finish({ ok: false, error: `socket: ${err.message}` }));
        socket.on('close', () => {
            if (!settled) finish({ ok: false, error: `socket закрыт на стадии ${stage}` });
        });
        socket.on('secureConnect', () => {
            socket.write(buildConnect(`tx-watchdog-${process.pid}-${Math.floor(Math.random() * 1e6)}`));
        });
        socket.on('data', (chunk) => {
            if (settled) return;
            rx = Buffer.concat([rx, chunk]);
            const { packets, rest } = extractPackets(rx);
            rx = rest;
            for (const { header, body } of packets) {
                if (settled) return;
                const type = header >> 4;
                if (type === 2) {
                    if (body.length < 2 || body[1] !== 0) {
                        finish({ ok: false, error: `CONNACK отказан (${body[1]})` });
                        return;
                    }
                    stage = 'subscribe';
                    socket.write(buildSubscribe(1, filter));
                } else if (type === 9) {
                    const code = body.length >= 3 ? body[2] : 0x80;
                    if (code === 0x80) {
                        finish({ ok: false, error: 'SUBACK отказан для ключа self-test' });
                        return;
                    }
                    subscribed = true;
                    stage = 'roundtrip';
                    socket.write(buildPublish(`${key}/${channel}`, token));
                    socket.write(buildPublish('emitter/me/', Buffer.alloc(0)));
                } else if (type === 3) {
                    const topicLen = body.readUInt16BE(0);
                    const topic = body.subarray(2, 2 + topicLen).toString('utf8');
                    const payload = body.subarray(2 + topicLen);
                    if (topic === channel && payload.toString('utf8') === token) gotPayload = true;
                    if (topic === 'emitter/me') {
                        try {
                            if (JSON.parse(payload.toString('utf8')).status === 200) gotMe = true;
                        } catch {
                            finish({ ok: false, error: 'невалидный JSON в ответе me' });
                            return;
                        }
                    }
                    if (subscribed && gotPayload && gotMe) {
                        finish({ ok: true });
                        return;
                    }
                }
            }
        });
    });
}

export function parseNotifyTarget(notifySocket) {
    if (!notifySocket || typeof notifySocket !== 'string') return null;
    const spec = notifySocket.trim();
    if (!spec) return null;

    if (spec.startsWith('udp://')) {
        try {
            const u = new URL(spec);
            const port = Number(u.port);
            if (!u.hostname || !port) return null;
            return { kind: 'udp', socketType: 'udp4', host: u.hostname, port };
        } catch {
            return null;
        }
    }
    if (spec.startsWith('@')) {
        return { kind: 'unix', socketType: 'unix_dgram', path: `\0${spec.slice(1)}` };
    }
    if (spec.startsWith('/')) {
        return { kind: 'unix', socketType: 'unix_dgram', path: spec };
    }
    const hostPort = /^(.*):(\d+)$/.exec(spec);
    if (hostPort) {
        const host = hostPort[1].replace(/^\[|\]$/g, '');
        if (!host) return null;
        return { kind: 'udp', socketType: 'udp4', host, port: Number(hostPort[2]) };
    }
    return null;
}

export function createSupervisor(options = {}) {
    const {
        probe,
        probeOptions,
        intervalMs = 10000,
        probeTimeoutMs = 5000,
        maxFailures = 3,
        watchdogIntervalMs = 10000,
        maxSuccessAgeMs = 20000,
        lagCheckIntervalMs = 1000,
        maxEventLoopLagMs = 15000,
        notifySocket = process.env.NOTIFY_SOCKET || '',
        onFailure = null,
        logger = console,
    } = options;

    const runProbe = probe || (probeOptions ? createSelfTestProbe(probeOptions) : null);
    if (!runProbe) throw new Error('Supervisor требует функцию probe или probeOptions');

    const target = parseNotifyTarget(notifySocket);
    let notifySock = null;
    if (target && !(target.kind === 'unix' && process.platform === 'win32')) {
        try {
            notifySock = dgram.createSocket(target.socketType);
            notifySock.on('error', (err) => {
                logger.warn?.(`[Watchdog] ошибка dgram notify: ${err.message}`);
            });
        } catch (err) {
            logger.warn?.(`[Watchdog] не удалось открыть сокет уведомлений: ${err.message}`);
            notifySock = null;
        }
    }

    const notify = (text) => {
        if (!notifySock || !target) return;
        const buf = Buffer.from(text, 'utf8');
        try {
            if (target.kind === 'unix') notifySock.send(buf, 0, buf.length, target.path, () => {});
            else notifySock.send(buf, 0, buf.length, target.port, target.host, () => {});
        } catch {
            // ошибки доставки sd_notify не должны ронять брокер
        }
    };

    let running = false;
    let probing = false;
    let stopped = false;
    let consecutiveFailures = 0;
    let lastSuccessAt = 0;
    let lastFailureAt = 0;
    let lastLatencyMs = null;
    let lastLagMs = 0;
    let maxLagMs = 0;
    let lastError = null;
    let probeTimer = null;
    let watchdogTimer = null;
    let lagTimer = null;
    let lagExpected = 0;

    const clearTimers = () => {
        for (const t of [probeTimer, watchdogTimer, lagTimer]) if (t) clearInterval(t);
        probeTimer = watchdogTimer = lagTimer = null;
    };

    const triggerFailure = (reason) => {
        if (stopped) return;
        stopped = true;
        running = false;
        clearTimers();
        logger.error?.(`[Watchdog] Отказ MQTT-цикла/зависание: ${reason}. Завершаю процесс.`);
        if (typeof onFailure === 'function') onFailure(reason);
        else process.exit(1);
    };

    const recordProbeResult = (result) => {
        if (stopped) return result;
        if (result && result.ok) {
            consecutiveFailures = 0;
            lastSuccessAt = Date.now();
            lastLatencyMs = result.latencyMs ?? null;
            lastError = null;
            notify('WATCHDOG=1');
        } else {
            consecutiveFailures++;
            lastFailureAt = Date.now();
            lastError = result?.error || 'неизвестная ошибка self-test';
            logger.warn?.(`[Watchdog] Self-test не прошёл (${consecutiveFailures}/${maxFailures}): ${lastError}`);
            if (consecutiveFailures >= maxFailures) {
                triggerFailure(`self-test не прошёл ${consecutiveFailures} раза подряд (последняя ошибка: ${lastError})`);
            }
        }
        return result;
    };

    const runOnce = async () => {
        if (probing || stopped) return null;
        probing = true;
        let timer = null;
        try {
            const probePromise = Promise.resolve()
                .then(() => runProbe())
                .then((r) => (r && typeof r === 'object' && 'ok' in r ? r : { ok: Boolean(r), error: r ? undefined : 'probe вернул false' }));
            const timeoutPromise = new Promise((resolve) => {
                timer = setTimeout(
                    () => resolve({ ok: false, error: `таймаут probe (${probeTimeoutMs} мс)` }),
                    probeTimeoutMs,
                );
            });
            const result = await Promise.race([probePromise, timeoutPromise]);
            return recordProbeResult(result);
        } catch (err) {
            return recordProbeResult({ ok: false, error: err?.message || String(err) });
        } finally {
            if (timer) clearTimeout(timer);
            probing = false;
        }
    };

    return {
        start() {
            if (running) return;
            running = true;
            stopped = false;
            notify('READY=1');
            setImmediate(() => {
                if (running && !probing) void runOnce();
            });
            probeTimer = setInterval(() => {
                void runOnce();
            }, intervalMs);
            watchdogTimer = setInterval(() => {
                if (!lastSuccessAt) return;
                if (Date.now() - lastSuccessAt <= maxSuccessAgeMs && consecutiveFailures === 0) {
                    notify('WATCHDOG=1');
                }
            }, Math.max(100, Math.min(watchdogIntervalMs, maxSuccessAgeMs / 2)));
            lagExpected = Date.now() + lagCheckIntervalMs;
            lagTimer = setInterval(() => {
                const now = Date.now();
                const lag = Math.max(0, now - lagExpected);
                lagExpected = now + lagCheckIntervalMs;
                lastLagMs = lag;
                if (lag > maxLagMs) maxLagMs = lag;
                if (lag > maxEventLoopLagMs) {
                    triggerFailure(`блокировка event loop (задержка таймера ${lag} мс > ${maxEventLoopLagMs} мс)`);
                }
            }, lagCheckIntervalMs);
        },
        runOnce,
        stop() {
            running = false;
            stopped = true;
            clearTimers();
            if (notifySock) {
                try { notifySock.close(); } catch {}
                notifySock = null;
            }
        },
        stats: () => ({
            running,
            consecutiveFailures,
            lastSuccessAt,
            lastFailureAt,
            lastLatencyMs,
            lastError,
            lastLagMs,
            maxLagMs,
            notifyEnabled: Boolean(notifySock && target),
        }),
    };
}
