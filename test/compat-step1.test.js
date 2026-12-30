import test from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { createRequire } from 'node:module';
import { Aedes } from 'aedes';
import selfsigned from 'selfsigned';
import { createTransmitter } from '../src/server/createBrokerServer.js';
import { attachEmitterCompat } from '../src/compat/emitterCompat.js';

const require = createRequire(import.meta.url);
const emitter = require('emitter-io');
const mqtt5 = require('mqtt5');

const MASTER_KEY = 'test-transmitter-master-key';
const pems = selfsigned.generate([{ name: 'commonName', value: 'localhost' }], { keySize: 2048, days: 1 });
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function connectEmitterMqtts(port, extra = {}) {
    return new Promise((resolve, reject) => {
        const client = emitter.connect({
            protocol: 'mqtts',
            path: null,
            host: '127.0.0.1',
            port: String(port),
            secure: true,
            rejectUnauthorized: false,
            ...extra,
        });
        const timer = setTimeout(() => reject(new Error('Таймаут me emitter клиента')), 5000);
        client.on('connect', () => client.me());
        client.on('me', (data) => {
            clearTimeout(timer);
            client.id = data.id;
            resolve(client);
        });
        client.on('error', (err) => {
            clearTimeout(timer);
            reject(err);
        });
    });
}

test('Цепочка внешних хуков authorizePublish/authorizeSubscribe сохраняется', { timeout: 15000 }, async (t) => {
    const calls = { pub: 0, sub: 0 };
    const broker = new Aedes({
        authorizePublish: (client, packet, cb) => {
            calls.pub++;
            if (packet.payload && packet.payload.toString() === 'blocked-by-external') {
                return cb(new Error('denied externally'));
            }
            cb();
        },
        authorizeSubscribe: (client, sub, cb) => {
            calls.sub++;
            if (sub.topic.includes('denied-sub')) return cb(null, null);
            cb(null, sub);
        },
    });
    await broker.listen();
    attachEmitterCompat(broker, { keys: [MASTER_KEY] });

    const server = net.createServer((s) => broker.handle(s));
    const port = await new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server.address().port)));
    t.after(async () => {
        await new Promise((resolve) => broker.close(resolve));
        await new Promise((resolve) => server.close(resolve));
    });

    const sub = mqtt5.connect(`mqtt://127.0.0.1:${port}`, { protocolVersion: 5 });
    const pub = mqtt5.connect(`mqtt://127.0.0.1:${port}`, { protocolVersion: 5 });
    t.after(() => { sub.end(true); pub.end(true); });
    await Promise.all([
        new Promise((resolve) => sub.once('connect', resolve)),
        new Promise((resolve) => pub.once('connect', resolve)),
    ]);

    const received = [];
    sub.on('message', (topic, payload) => received.push({ topic, payload: payload.toString() }));

    await new Promise((resolve) => sub.subscribe(`${MASTER_KEY}/volat/allowed/`, resolve));
    await new Promise((resolve) => sub.subscribe(`${MASTER_KEY}/volat/denied-sub/`, resolve));
    assert.ok(calls.sub >= 2, 'внешний authorizeSubscribe должен быть вызван');

    pub.publish(`${MASTER_KEY}/volat/allowed/?me=1`, 'hello-external');
    pub.publish(`${MASTER_KEY}/volat/allowed/?me=1`, 'blocked-by-external');
    pub.publish(`${MASTER_KEY}/volat/denied-sub/?me=1`, 'should-not-arrive');
    await wait(300);

    assert.ok(calls.pub >= 3, `внешний authorizePublish должен быть вызван: ${JSON.stringify({ calls, received })}`);
    assert.deepEqual(received, [{ topic: 'volat/allowed/', payload: 'hello-external' }]);
});

test('MQTT UNSUBSCRIBE от emitter клиента отписывает чистый канал и шлёт presence unsubscribe', { timeout: 15000 }, async (t) => {
    const server = await createTransmitter({
        host: '127.0.0.1',
        mqttsPort: 0,
        tlsKey: pems.private,
        tlsCert: pems.cert,
        keys: [MASTER_KEY],
    });
    const ports = await server.start();
    t.after(() => server.close());

    const channel = `volat/unsub/${Date.now()}`;
    const sub = await connectEmitterMqtts(ports.mqtts, { username: 'unsub-sub' });
    const watcher = await connectEmitterMqtts(ports.mqtts, { username: 'unsub-watcher' });
    t.after(() => { sub.disconnect(); watcher.disconnect(); });

    const presenceEvents = [];
    watcher.on('presence', (m) => presenceEvents.push(m));
    const subMessages = [];
    sub.on('message', (m) => subMessages.push(m));

    sub.subscribe({ key: MASTER_KEY, channel });
    watcher.presence({ key: MASTER_KEY, channel, status: true, changes: true });
    await wait(250);

    sub.unsubscribe({ key: MASTER_KEY, channel });
    await wait(300);

    const unsubEvt = presenceEvents.find((m) => m.event === 'unsubscribe' && m.channel === `${channel}/`);
    assert.ok(unsubEvt, `ожидали событие presence unsubscribe, получили: ${JSON.stringify(presenceEvents)}`);
    assert.equal(unsubEvt.who.id, sub.id);

    watcher.publish({ key: MASTER_KEY, channel, message: JSON.stringify({ afterUnsub: true }) });
    await wait(250);
    assert.equal(subMessages.length, 0, 'после unsubscribe сообщения по каналу не должны приходить');
});

test('Подписчик mqtt@5 получает чужие публикации с me:false без обрыва соединения', { timeout: 15000 }, async (t) => {
    const server = await createTransmitter({
        host: '127.0.0.1',
        mqttsPort: 0,
        tlsKey: pems.private,
        tlsCert: pems.cert,
        keys: [MASTER_KEY],
    });
    const ports = await server.start();
    t.after(() => server.close());

    const sender = mqtt5.connect(`mqtts://127.0.0.1:${ports.mqtts}`, { rejectUnauthorized: false });
    const receiver = mqtt5.connect(`mqtts://127.0.0.1:${ports.mqtts}`, { rejectUnauthorized: false });
    t.after(() => { sender.end(true); receiver.end(true); });
    await Promise.all([
        new Promise((resolve) => sender.once('connect', resolve)),
        new Promise((resolve) => receiver.once('connect', resolve)),
    ]);

    const channel = 'volat/mqtt5-me0/';
    const keyedChannel = `${MASTER_KEY}/${channel}`;
    const senderGot = [];
    const receiverGot = [];
    sender.on('message', (topic, payload) => senderGot.push(payload.toString()));
    receiver.on('message', (topic, payload) => receiverGot.push(payload.toString()));

    await new Promise((resolve) => sender.subscribe(keyedChannel, resolve));
    await new Promise((resolve) => receiver.subscribe(keyedChannel, resolve));

    sender.publish(`${keyedChannel}?me=0`, 'me-zero-msg');
    await wait(300);

    assert.deepEqual(senderGot, [], 'me:false не должен возвращаться отправителю');
    assert.deepEqual(receiverGot, ['me-zero-msg'], `mqtt5 подписчик должен получить сообщение: sender=${JSON.stringify(senderGot)} receiver=${JSON.stringify(receiverGot)}`);
    assert.equal(receiver.connected, true);
});
