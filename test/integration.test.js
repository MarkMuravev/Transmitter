import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { createRequire } from 'node:module';
import selfsigned from 'selfsigned';
import { createTransmitter } from '../src/server/createBrokerServer.js';

const require = createRequire(import.meta.url);
const emitter = require('emitter-io');
const mqtt5 = require('mqtt5');

const MASTER_KEY = 'test-transmitter-master-key';
const CONTROLLER_ID = '196572650156159';

const pems = selfsigned.generate([{ name: 'commonName', value: 'localhost' }], { keySize: 2048, days: 1 });

function onceFiltered(target, event, predicate = () => true, timeoutMs = 4000) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
            target.off(event, onEvent);
            reject(new Error(`Таймаут ожидания события ${event} (${timeoutMs} мс)`));
        }, timeoutMs);
        const onEvent = (arg) => {
            if (!predicate(arg)) return;
            clearTimeout(timer);
            target.off(event, onEvent);
            resolve(arg);
        };
        target.on(event, onEvent);
    });
}

function connectAsApp(options) {
    return new Promise((resolve, reject) => {
        const client = emitter.connect(options);
        const timer = setTimeout(() => reject(new Error('Не получили me от брокера')), 5000);
        client.on('me', (data) => {
            clearTimeout(timer);
            client.id = data.id;
            resolve(client);
        });
        client.on('connect', () => client.me());
    });
}

const httpGetJson = (url) => new Promise((resolve, reject) => {
    http.get(url, (res) => {
        let body = '';
        res.on('data', (chunk) => { body += chunk; });
        res.on('end', () => resolve({ status: res.statusCode, json: JSON.parse(body) }));
    }).on('error', reject);
});

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test('Transmitter: drop-in совместимость с Controller (mqtts), Collector (wss) и Local (presence)', { timeout: 30000 }, async (t) => {
    const server = await createTransmitter({
        host: '127.0.0.1',
        mqttsPort: 0,
        mqttPort: 0,
        wsPort: 0,
        healthPort: 0,
        tlsKey: pems.private,
        tlsCert: pems.cert,
        keys: [MASTER_KEY],
    });
    const ports = await server.start();

    t.after(async () => {
        await server.close();
    });

    await t.test('Controller подключается по mqtts, Local по mqtts без username, Collector по wss на одном порту', async () => {
        // mqtt@1.11.2 передаёт opts в tls.connect, а на Node 22 url.parse('wss://...')
        // даёт path:'/' — tls.connect уходит в Unix pipe. path:null сбрасывает IPC-путь.
        const controllerOpts = {
            username: CONTROLLER_ID,
            protocol: 'mqtts',
            path: null,
            host: '127.0.0.1',
            port: String(ports.mqtts),
            secure: true,
            rejectUnauthorized: false,
        };
        const localOpts = {
            protocol: 'mqtts',
            path: null,
            host: '127.0.0.1',
            port: String(ports.mqtts),
            secure: true,
            rejectUnauthorized: false,
        };
        const collectorOpts = {
            username: 'volat-collector-nld',
            host: '127.0.0.1',
            port: Number(ports.mqtts),
            secure: true,
            rejectUnauthorized: false,
            autoReconnect: false,
        };

        const controller = await connectAsApp(controllerOpts);
        const collector = await connectAsApp(collectorOpts);
        const local = await connectAsApp(localOpts);

        t.after(() => {
            controller.disconnect();
            collector.disconnect();
            local.disconnect();
        });

        assert.ok(controller.id && local.id && collector.id);
        assert.notEqual(controller.id, local.id);
        assert.notEqual(local.id, collector.id);

        controller.subscribe({ key: MASTER_KEY, channel: `volat/controller/${CONTROLLER_ID}/` });
        controller.subscribe({ key: MASTER_KEY, channel: `volat/schedule/${CONTROLLER_ID}/` });
        controller.subscribe({ key: MASTER_KEY, channel: 'volat/config/' });

        collector.subscribe({ key: MASTER_KEY, channel: 'volat/collector/' });
        collector.subscribe({ key: MASTER_KEY, channel: `volat/schedule/${CONTROLLER_ID}/` });

        local.subscribe({ key: MASTER_KEY, channel: 'volat/collector/' });
        local.subscribe({ key: MASTER_KEY, channel: `volat/controller/${CONTROLLER_ID}` });
        local.presence({ key: MASTER_KEY, channel: `volat/controller/${CONTROLLER_ID}`, status: true, changes: true });
        await wait(250);

        const presenceStatusPromise = onceFiltered(local, 'presence', (m) =>
            m.event === 'status' && m.channel === `volat/controller/${CONTROLLER_ID}/` &&
            Array.isArray(m.who) && m.who.some((w) => w.username === CONTROLLER_ID && w.id === controller.id));
        local.presence({ key: MASTER_KEY, channel: `volat/controller/${CONTROLLER_ID}`, status: true, changes: true });
        await presenceStatusPromise;

        const onlineAtLocal = onceFiltered(local, 'message', (m) => m.asObject()?.type === 'controller:online');
        controller.publish({
            key: MASTER_KEY,
            channel: `volat/controller/${CONTROLLER_ID}/`,
            message: JSON.stringify({ type: 'controller:online', controllerId: CONTROLLER_ID, publisher: controller.id }),
            me: false,
        });
        const onlineMsg = await onlineAtLocal;
        assert.equal(onlineMsg.channel, `volat/controller/${CONTROLLER_ID}/`);

        const discoverAtController = onceFiltered(controller, 'message', (m) => m.asObject()?.type === 'controller:discover');
        let selfEchoOnLocal = false;
        const onSelfEcho = (m) => { if (m.asObject()?.publisher === local.id) selfEchoOnLocal = true; };
        local.on('message', onSelfEcho);

        local.publish({
            key: MASTER_KEY,
            channel: `volat/controller/${CONTROLLER_ID}/`,
            message: JSON.stringify({ type: 'controller:discover', controllerId: CONTROLLER_ID, publisher: local.id }),
            me: false,
        });
        const discoverMsg = await discoverAtController;
        assert.equal(discoverMsg.channel, `volat/controller/${CONTROLLER_ID}/`);

        const offerAtLocal = onceFiltered(local, 'message', (m) => m.asObject()?.offer === 'fake-sdp-offer');
        controller.publish({
            key: MASTER_KEY,
            channel: `volat/controller/${CONTROLLER_ID}/`,
            message: JSON.stringify({ offer: 'fake-sdp-offer', subscriber: discoverMsg.asObject().publisher, publisher: controller.id }),
        });
        const offerMsg = await offerAtLocal;
        assert.equal(offerMsg.asObject().subscriber, local.id);
        assert.equal(offerMsg.asObject().publisher, controller.id);
        await wait(150);
        assert.equal(selfEchoOnLocal, false, 'me:false не должен присылать отправителю его же сообщение');

        const syncAtCollector = onceFiltered(collector, 'message', (m) => m.asObject()?.type === 'schedule:sync');
        const ackAtLocal = onceFiltered(local, 'message', (m) => m.asObject()?.type === 'schedule:ack' && m.asObject().to === local.id);
        local.publish({
            key: MASTER_KEY,
            channel: 'volat/collector/',
            message: JSON.stringify({ type: 'schedule:sync', controllerId: CONTROLLER_ID, publisher: local.id }),
        });
        const syncMsg = await syncAtCollector;
        assert.equal(syncMsg.channel, 'volat/collector/');
        collector.publish({
            key: MASTER_KEY,
            channel: 'volat/collector/',
            message: JSON.stringify({ type: 'schedule:ack', to: local.id, publisher: collector.id, success: true }),
        });
        const ackMsg = await ackAtLocal;
        assert.equal(ackMsg.asObject().success, true);

        const presenceUnsubPromise = onceFiltered(local, 'presence', (m) =>
            m.event === 'unsubscribe' && m.channel === `volat/controller/${CONTROLLER_ID}/` &&
            m.who && m.who.username === CONTROLLER_ID);
        controller.disconnect();
        await presenceUnsubPromise;
        local.off('message', onSelfEcho);
    });

    await t.test('Неверный ключ отклоняется (подписка и публикация)', async () => {
        const badPub = await connectAsApp({
            username: 'bad', protocol: 'mqtts', path: null, host: '127.0.0.1', port: String(ports.mqtts), secure: true, rejectUnauthorized: false,
        });
        const goodSub = await connectAsApp({
            username: 'good', protocol: 'mqtts', path: null, host: '127.0.0.1', port: String(ports.mqtts), secure: true, rejectUnauthorized: false,
        });
        t.after(() => { badPub.disconnect(); goodSub.disconnect(); });

        let leaked = false;
        goodSub.on('message', () => { leaked = true; });
        goodSub.subscribe({ key: MASTER_KEY, channel: `volat/secret/${CONTROLLER_ID}/` });
        badPub.subscribe({ key: 'WRONG_KEY', channel: `volat/secret/${CONTROLLER_ID}/` });
        await wait(250);

        badPub.publish({
            key: 'WRONG_KEY',
            channel: `volat/secret/${CONTROLLER_ID}/`,
            message: JSON.stringify({ secret: true }),
        });
        await wait(250);
        assert.equal(leaked, false);
    });

    await t.test('Современный клиент mqtt@5 взаимодействует с emitter-io клиентом на одной шине', async () => {
        const modern = mqtt5.connect(`mqtts://127.0.0.1:${ports.mqtts}`, { rejectUnauthorized: false });
        t.after(() => modern.end(true));
        await new Promise((resolve, reject) => {
            modern.once('connect', resolve);
            modern.once('error', reject);
        });

        await new Promise((resolve) => modern.subscribe(`${MASTER_KEY}/volat/config/`, resolve));

        const legacy = await connectAsApp({
            protocol: 'mqtts', path: null, host: '127.0.0.1', port: String(ports.mqtts), secure: true, rejectUnauthorized: false,
        });
        t.after(() => legacy.disconnect());
        legacy.subscribe({ key: MASTER_KEY, channel: 'volat/config/' });
        await wait(150);

        const receivedByModern = new Promise((resolve) => modern.once('message', (topic, payload) => resolve({ topic, payload: payload.toString() })));
        legacy.publish({ key: MASTER_KEY, channel: 'volat/config/', message: JSON.stringify({ hello: 'from-legacy' }) });
        const got = await receivedByModern;
        assert.equal(got.topic, 'volat/config/');
        assert.deepEqual(JSON.parse(got.payload), { hello: 'from-legacy' });
    });

    await t.test('HTTP /healthz отвечает состоянием брокера', async () => {
        const res = await httpGetJson(`http://127.0.0.1:${ports.health}/healthz`);
        assert.equal(res.status, 200);
        assert.equal(res.json.ok, true);
        assert.equal(typeof res.json.clients, 'number');
    });
});
