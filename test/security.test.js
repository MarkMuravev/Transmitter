import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { createRequire } from 'node:module';
import selfsigned from 'selfsigned';
import { createTransmitter } from '../src/server/createBrokerServer.js';
import { deriveRoleKey, verifyRoleKey, authorizeRole, createKeyAuthorizer } from '../src/security/roleKeys.js';
import { createRateLimiter } from '../src/security/rateLimit.js';

const require = createRequire(import.meta.url);
const mqtt5 = require('mqtt5');

const MASTER_KEY = 'test-transmitter-master-key';
const ROLE_SECRET = 'test-role-hmac-secret-0123456789';
const pems = selfsigned.generate([{ name: 'commonName', value: 'localhost' }], { keySize: 2048, days: 1 });

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const httpGetJson = (url) => new Promise((resolve, reject) => {
    http.get(url, (res) => {
        let body = '';
        res.on('data', (chunk) => { body += chunk; });
        res.on('end', () => resolve({ status: res.statusCode, json: JSON.parse(body) }));
    }).on('error', reject);
});

function connectMqtt(port, options = {}) {
    return new Promise((resolve, reject) => {
        const client = mqtt5.connect(`mqtts://127.0.0.1:${port}`, {
            rejectUnauthorized: false,
            connectTimeout: 3000,
            reconnectPeriod: 0,
            ...options,
        });
        const timer = setTimeout(() => {
            client.end(true);
            reject(new Error('таймаут mqtt connect'));
        }, 4000);
        client.once('connect', () => {
            clearTimeout(timer);
            resolve(client);
        });
        client.once('error', (err) => {
            clearTimeout(timer);
            reject(err);
        });
    });
}

function subscribeRaw(client, topic) {
    return new Promise((resolve, reject) => {
        client.subscribe(topic, { qos: 0 }, (err, granted) => {
            if (err) {
                if (err.packet && Array.isArray(err.packet.granted)) {
                    return resolve({ qos: err.packet.granted[0] });
                }
                return reject(err);
            }
            resolve(Array.isArray(granted) ? granted[0] : granted);
        });
    });
}

function publishRaw(client, topic, payload) {
    return new Promise((resolve, reject) => {
        client.publish(topic, payload, { qos: 0 }, (err) => (err ? reject(err) : resolve()));
    });
}

function closeClient(client) {
    return new Promise((resolve) => {
        if (!client || client.disconnected) return resolve();
        try { client.end(true, () => resolve()); } catch { resolve(); }
        setTimeout(resolve, 500).unref();
    });
}

test('Ролевые HMAC-ключи: формат, проверка подписи и матрица прав ролей', () => {
    const key = deriveRoleKey({ secret: ROLE_SECRET, role: 'controller', scope: '12345' });
    assert.deepEqual(verifyRoleKey(key, ROLE_SECRET), { role: 'controller', scope: '12345' });
    assert.equal(verifyRoleKey(key, 'wrong-secret'), null);
    assert.equal(verifyRoleKey(key.slice(0, -2) + (key.endsWith('a') ? 'bb' : 'aa'), ROLE_SECRET), null);
    assert.equal(verifyRoleKey(key.slice(0, -1) + (key.endsWith('a') ? 'b' : 'a'), ROLE_SECRET), null);
    assert.throws(() => deriveRoleKey({ secret: ROLE_SECRET, role: 'admin' }));

    const check = createKeyAuthorizer({ keys: [MASTER_KEY], legacyKeyEnabled: false, roleKeySecret: ROLE_SECRET });
    assert.equal(check(MASTER_KEY, 'volat/collector/', 'publish'), false, 'legacy-ключ выключен');

    const ctrl = key;
    assert.equal(check(ctrl, 'volat/controller/12345/', 'publish'), true);
    assert.equal(check(ctrl, 'volat/controller/12345/', 'subscribe'), true);
    assert.equal(check(ctrl, 'volat/schedule/12345/', 'subscribe'), true);
    assert.equal(check(ctrl, 'volat/collector/', 'publish'), true);
    assert.equal(check(ctrl, 'volat/collector/', 'subscribe'), false);
    assert.equal(check(ctrl, 'volat/config/', 'subscribe'), true);
    assert.equal(check(ctrl, 'volat/config/', 'publish'), false, 'controller не может публиковать конфиг/OTA');
    assert.equal(check(ctrl, 'volat/controller/99999/', 'publish'), false, 'чужой controllerId закрыт scope');
    assert.equal(check(ctrl, 'volat/controller/12345/sub/', 'subscribe'), true);

    const collectorKey = deriveRoleKey({ secret: ROLE_SECRET, role: 'collector' });
    assert.equal(check(collectorKey, 'volat/collector/', 'publish'), true);
    assert.equal(check(collectorKey, 'volat/collector/', 'subscribe'), true);
    assert.equal(check(collectorKey, 'volat/schedule/', 'publish'), true);
    assert.equal(check(collectorKey, 'volat/config/', 'publish'), false);
    assert.equal(check(collectorKey, 'volat/config/', 'subscribe'), true);

    const legacyOn = createKeyAuthorizer({ keys: [MASTER_KEY], legacyKeyEnabled: true, roleKeySecret: ROLE_SECRET });
    assert.equal(legacyOn(MASTER_KEY, 'anything/here/', 'publish'), true);
    assert.equal(authorizeRole({ role: 'collector', channel: 'volat/collectorExtra/', action: 'publish' }), false);
});

test('Token bucket rate limiter: списание токенов, пополнение и reset', () => {
    let now = 1000;
    const realNow = Date.now;
    Date.now = () => now;
    try {
        const limiter = createRateLimiter({ enabled: true, ratePerSec: 10, burst: 3 });
        const client = {};
        assert.equal(limiter.allow(client), true);
        assert.equal(limiter.allow(client), true);
        assert.equal(limiter.allow(client), true);
        assert.equal(limiter.allow(client), false);
        now += 200;
        assert.equal(limiter.allow(client), true, 'за 200 мс при 10/с должен пополниться 2 токена');
        assert.equal(limiter.allow(client), true);
        assert.equal(limiter.allow(client), false);
        limiter.reset();
        assert.equal(limiter.allow(client), true);
    } finally {
        Date.now = realNow;
    }
});

test('Сервер: legacyKeyEnabled=false с ролевыми ключами, отказ легаси-ключу и self-test зонд', { timeout: 25000 }, async (t) => {
    const server = await createTransmitter({
        host: '127.0.0.1',
        mqttsPort: 0,
        healthPort: 0,
        tlsKey: pems.private,
        tlsCert: pems.cert,
        keys: [MASTER_KEY],
        legacyKeyEnabled: false,
        roleKeySecret: ROLE_SECRET,
    });
    const ports = await server.start();
    t.after(async () => { await server.close(); });

    const directProbe = await server.probe();
    assert.equal(directProbe.ok, true, `self-test probe с ролевым ключом должен работать: ${directProbe.error}`);

    const ctrlKey = deriveRoleKey({ secret: ROLE_SECRET, role: 'controller', scope: '12345' });
    const badRoleKey = deriveRoleKey({ secret: 'other-secret-999', role: 'controller', scope: '12345' });

    const legacySub = await connectMqtt(ports.mqtts);
    const legacyPub = await connectMqtt(ports.mqtts);
    const roleSub = await connectMqtt(ports.mqtts);
    const rolePub = await connectMqtt(ports.mqtts);
    t.after(async () => {
        await Promise.all([closeClient(legacySub), closeClient(legacyPub), closeClient(roleSub), closeClient(rolePub)]);
    });

    const legacyGranted = await subscribeRaw(legacySub, `${MASTER_KEY}/volat/controller/12345/`);
    assert.equal(legacyGranted.qos, 128, 'подписка с отключённым legacy-ключом должна отклоняться (0x80)');

    const forgedGranted = await subscribeRaw(roleSub, `${badRoleKey}/volat/controller/12345/`);
    assert.equal(forgedGranted.qos, 128, 'ролевой ключ с чужой HMAC-подписью должен отклоняться');

    const granted = await subscribeRaw(roleSub, `${ctrlKey}/volat/controller/12345`);
    assert.equal(granted.qos, 0);

    const received = [];
    roleSub.on('message', (topic, payload) => received.push({ topic, payload: payload.toString('utf8') }));

    await publishRaw(legacyPub, `${MASTER_KEY}/volat/controller/12345`, 'from-legacy');
    await publishRaw(rolePub, `${badRoleKey}/volat/controller/12345`, 'from-forged');
    await publishRaw(rolePub, `${ctrlKey}/volat/controller/99999`, 'from-other-controller');
    await wait(250);
    assert.equal(received.length, 0, 'ни legacy, ни чужие ключи не должны доставляться подписчику');

    await publishRaw(rolePub, `${ctrlKey}/volat/controller/12345`, 'from-role');
    await new Promise((resolve) => {
        const check = () => (received.length ? resolve() : setTimeout(check, 30));
        check();
    });
    assert.deepEqual(received, [{ topic: 'volat/controller/12345/', payload: 'from-role' }]);

    const deep = await httpGetJson(`http://127.0.0.1:${ports.health}/healthz?deep=1`);
    assert.equal(deep.status, 200);
    assert.equal(deep.json.probe.ok, true);
});

test('Сервер: rate-limit публикаций на клиента (token bucket) с сохранением сокета и изоляцией клиентов', { timeout: 25000 }, async (t) => {
    const server = await createTransmitter({
        host: '127.0.0.1',
        mqttsPort: 0,
        tlsKey: pems.private,
        tlsCert: pems.cert,
        keys: [MASTER_KEY],
        rateLimit: { enabled: true, ratePerSec: 5, burst: 10 },
    });
    const ports = await server.start();
    t.after(async () => { await server.close(); });

    const sub = await connectMqtt(ports.mqtts);
    const pubA = await connectMqtt(ports.mqtts);
    const pubB = await connectMqtt(ports.mqtts);
    t.after(async () => { await Promise.all([closeClient(sub), closeClient(pubA), closeClient(pubB)]); });

    await subscribeRaw(sub, `${MASTER_KEY}/volat/test/ratelimit/`);
    const topics = [];
    sub.on('message', (topic) => topics.push(topic));

    for (let i = 0; i < 200; i++) {
        pubA.publish(`${MASTER_KEY}/volat/test/ratelimit`, `burst-${i}`);
    }
    await wait(700);
    assert.ok(topics.length >= 5, `хотя бы начальный burst должен пройти (получено ${topics.length})`);
    assert.ok(topics.length < 60, `лишние пакеты должны отбрасываться (получено ${topics.length})`);
    assert.equal(pubA.connected, true, 'превышение rate-limit не должно разрывать сокет');

    topics.length = 0;
    await publishRaw(pubB, `${MASTER_KEY}/volat/test/ratelimit`, 'other-client');
    await wait(250);
    assert.equal(topics.length, 1, 'bucket другого клиента не должен быть затронут');
    assert.ok(server.compat.stats().rateLimitedDropped > 0);
});

test('Сервер: /healthz?deep=1 возвращает 503 при зависании MQTT-цикла и 200 после восстановления', { timeout: 25000 }, async (t) => {
    const server = await createTransmitter({
        host: '127.0.0.1',
        mqttsPort: 0,
        healthPort: 0,
        tlsKey: pems.private,
        tlsCert: pems.cert,
        keys: [MASTER_KEY],
        selfTestTimeoutMs: 600,
    });
    const ports = await server.start();
    t.after(async () => { await server.close(); });

    const okRes = await new Promise((resolve, reject) => {
        http.get(`http://127.0.0.1:${ports.health}/healthz?deep=1`, (res) => {
            let body = '';
            res.on('data', (c) => { body += c; });
            res.on('end', () => resolve({ status: res.statusCode, json: JSON.parse(body) }));
        }).on('error', reject);
    });
    assert.equal(okRes.status, 200);

    const origAuthorizePublish = server.broker.authorizePublish;
    server.broker.authorizePublish = () => {};

    const broken = await httpGetJson(`http://127.0.0.1:${ports.health}/healthz?deep=1`);
    assert.equal(broken.status, 503);
    assert.equal(broken.json.ok, false);
    assert.equal(broken.json.probe.ok, false);

    const shallow = await httpGetJson(`http://127.0.0.1:${ports.health}/healthz`);
    assert.equal(shallow.status, 200);

    server.broker.authorizePublish = origAuthorizePublish;
    const recovered = await httpGetJson(`http://127.0.0.1:${ports.health}/healthz?deep=1`);
    assert.equal(recovered.status, 200);
});
