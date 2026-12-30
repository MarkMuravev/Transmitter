import test from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { createRequire } from 'node:module';
import selfsigned from 'selfsigned';
import { createTransmitter } from '../src/server/createBrokerServer.js';

const require = createRequire(import.meta.url);
const emitter = require('emitter-io');

const MASTER_KEY = 'test-transmitter-master-key';
const CLUSTER_SECRET = 'cluster-test-secret-0123456789abcdef';
const CONTROLLER_ID = '196572650156159';
const pems = selfsigned.generate([{ name: 'commonName', value: 'localhost' }], { keySize: 2048, days: 1 });

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function getFreePort() {
    const srv = net.createServer();
    await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
    const port = srv.address().port;
    await new Promise((resolve) => srv.close(resolve));
    return port;
}

async function waitFor(cond, timeoutMs = 5000, label = 'условие', details = null) {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
        if (cond()) return;
        await wait(50);
    }
    const extra = details ? ` | состояние: ${details()}` : '';
    throw new Error(`Таймаут ожидания: ${label} (${timeoutMs} мс)${extra}`);
}

function connectApp(opts) {
    return new Promise((resolve, reject) => {
        const client = emitter.connect(opts);
        const timer = setTimeout(() => reject(new Error('Не получили me от брокера')), 5000);
        client.on('me', (data) => {
            clearTimeout(timer);
            client.id = data.id;
            resolve(client);
        });
        client.on('connect', () => client.me());
    });
}

const mqttsOpts = (port, extra = {}) => ({
    protocol: 'mqtts',
    path: null,
    host: '127.0.0.1',
    port: String(port),
    secure: true,
    rejectUnauthorized: false,
    ...extra,
});

const wssOpts = (port, extra = {}) => ({
    host: '127.0.0.1',
    port: Number(port),
    secure: true,
    rejectUnauthorized: false,
    autoReconnect: false,
    ...extra,
});

async function createClusterNodes(count, clusterOverrides = {}) {
    const clusterPorts = await Promise.all(Array.from({ length: count }, getFreePort));
    const nodes = [];
    for (let i = 0; i < count; i++) {
        const peers = clusterPorts.filter((_, j) => j !== i).map((p) => `127.0.0.1:${p}`);
        const server = await createTransmitter({
            host: '127.0.0.1',
            mqttsPort: 0,
            healthPort: null,
            tlsKey: pems.private,
            tlsCert: pems.cert,
            keys: [MASTER_KEY],
            cluster: {
                nodeId: `node-${i + 1}`,
                secret: CLUSTER_SECRET,
                host: '127.0.0.1',
                port: clusterPorts[i],
                peers,
                snapshotIntervalMs: 200,
                peerTtlMs: 2000,
                heartbeatIntervalMs: 500,
                linkIdleTimeoutMs: 3000,
                reconnectMinMs: 500,
                reconnectMaxMs: 2000,
                ...clusterOverrides,
            },
        });
        const ports = await server.start();
        nodes.push({ server, ports, nodeId: `node-${i + 1}` });
    }
    return {
        nodes,
        close: async () => {
            await Promise.all(nodes.map((n) => n.server.close()));
        },
    };
}

test('Кластер: cross-node сигналинг, очереди и отсутствие дублей (3 узла)', { timeout: 30000 }, async (t) => {
    const mesh = await createClusterNodes(3);
    t.after(mesh.close);
    const [n1, n2, n3] = mesh.nodes;

    await waitFor(() =>
        mesh.nodes.every((n) => n.server.cluster.stats().links === 2),
    5000, 'полносвязный mesh 3 узлов');

    const channel = `volat/controller/${CONTROLLER_ID}`;
    const controller = await connectApp(mqttsOpts(n1.ports.mqtts, { username: CONTROLLER_ID }));
    const local = await connectApp(mqttsOpts(n2.ports.mqtts));
    const collector = await connectApp(wssOpts(n2.ports.mqtts, { username: 'volat-collector-nld' }));
    const observer = await connectApp(mqttsOpts(n3.ports.mqtts, { username: 'observer' }));
    t.after(() => { controller.disconnect(); local.disconnect(); collector.disconnect(); observer.disconnect(); });

    const ctrlIn = [];
    const localIn = [];
    const colIn = [];
    const obsIn = [];
    controller.on('message', (m) => ctrlIn.push({ ch: m.channel, body: m.asObject() }));
    local.on('message', (m) => localIn.push({ ch: m.channel, body: m.asObject() }));
    collector.on('message', (m) => colIn.push({ ch: m.channel, body: m.asObject() }));
    observer.on('message', (m) => obsIn.push({ ch: m.channel, body: m.asObject() }));

    controller.subscribe({ key: MASTER_KEY, channel: `volat/controller/${CONTROLLER_ID}/` });
    local.subscribe({ key: MASTER_KEY, channel });
    local.subscribe({ key: MASTER_KEY, channel: 'volat/collector/' });
    collector.subscribe({ key: MASTER_KEY, channel: 'volat/collector/' });
    observer.subscribe({ key: MASTER_KEY, channel: `volat/controller/${CONTROLLER_ID}/` });
    local.presence({ key: MASTER_KEY, channel, status: true, changes: true });

    await wait(400);

    controller.publish({
        key: MASTER_KEY,
        channel: `${channel}/`,
        message: JSON.stringify({ type: 'controller:online', publisher: controller.id }),
        me: false,
    });
    await waitFor(() => obsIn.some((m) => m.body?.type === 'controller:online') && localIn.some((m) => m.body?.type === 'controller:online'), 4000, 'controller:online на узлах 2 и 3');

    local.publish({
        key: MASTER_KEY,
        channel: `${channel}/`,
        message: JSON.stringify({ type: 'controller:discover', publisher: local.id }),
        me: false,
    });
    await waitFor(() => ctrlIn.some((m) => m.body?.type === 'controller:discover'), 4000, 'controller:discover на узле 1');

    controller.publish({
        key: MASTER_KEY,
        channel: `${channel}/`,
        message: JSON.stringify({ type: 'offer', subscriber: local.id, publisher: controller.id, sdp: 'offer-sdp' }),
    });
    await waitFor(() => localIn.some((m) => m.body?.type === 'offer'), 4000, 'offer на узле 2');

    local.publish({
        key: MASTER_KEY,
        channel: `${channel}/`,
        message: JSON.stringify({ type: 'answer', subscriber: controller.id, publisher: local.id, sdp: 'answer-sdp' }),
    });
    await waitFor(() => ctrlIn.some((m) => m.body?.type === 'answer'), 4000, 'answer на узле 1');

    local.publish({
        key: MASTER_KEY,
        channel: 'volat/collector/',
        message: JSON.stringify({ type: 'schedule:sync', publisher: local.id }),
    });
    await waitFor(() => colIn.some((m) => m.body?.type === 'schedule:sync'), 4000, 'schedule:sync до Collector (wss)');

    controller.publish({
        key: MASTER_KEY,
        channel: 'volat/collector/',
        message: JSON.stringify({ type: 'schedule:sync', fromController: true, publisher: controller.id }),
    });
    await waitFor(() => colIn.filter((m) => m.body?.type === 'schedule:sync').length >= 2, 4000, 'cross-node schedule:sync от Controller к Collector');

    collector.publish({
        key: MASTER_KEY,
        channel: 'volat/collector/',
        message: JSON.stringify({ type: 'schedule:ack', to: local.id, publisher: collector.id, success: true }),
    });
    await waitFor(() => localIn.some((m) => m.body?.type === 'schedule:ack'), 4000, 'schedule:ack обратно к Local',
        () => JSON.stringify({ localIn, colIn }));

    await wait(300);

    assert.equal(obsIn.filter((m) => m.body?.type === 'controller:online').length, 1, 'fanout на 3-й узел без дублей и петель');
    assert.equal(localIn.filter((m) => m.body?.type === 'controller:online').length, 1);
    assert.equal(ctrlIn.filter((m) => m.body?.type === 'controller:online').length, 0, 'me:false не вернулся Controller на его узле');

    assert.equal(ctrlIn.filter((m) => m.body?.type === 'controller:discover').length, 1);
    assert.equal(localIn.filter((m) => m.body?.type === 'offer').length, 1);
    assert.equal(ctrlIn.filter((m) => m.body?.type === 'answer').length, 1);

    assert.equal(colIn.filter((m) => m.body?.type === 'schedule:sync').length, 2);
    assert.equal(localIn.filter((m) => m.body?.type === 'schedule:ack').length, 1);
    assert.equal(obsIn.filter((m) => m.ch === 'volat/collector/').length, 0, 'изоляция топиков между узлами');

    for (const m of [...localIn, ...ctrlIn]) {
        if (m.body && m.ch.startsWith('volat/controller/')) {
            assert.equal(m.ch, `${channel}/`);
        }
    }
});

test('Кластер: глобальный presence status и события subscribe/unsubscribe между узлами', { timeout: 20000 }, async (t) => {
    const mesh = await createClusterNodes(2);
    t.after(mesh.close);
    const [n1, n2] = mesh.nodes;

    const local = await connectApp(mqttsOpts(n2.ports.mqtts));
    t.after(() => local.disconnect());

    const channel = `volat/controller/${CONTROLLER_ID}`;
    const presenceEvents = [];
    local.on('presence', (m) => {
        if (m.channel === `${channel}/`) presenceEvents.push(m);
    });

    local.subscribe({ key: MASTER_KEY, channel });
    local.presence({ key: MASTER_KEY, channel, status: true, changes: true });
    await wait(300);

    const controller = await connectApp(mqttsOpts(n1.ports.mqtts, { username: CONTROLLER_ID }));
    controller.subscribe({ key: MASTER_KEY, channel });

    await waitFor(() => presenceEvents.some((m) => m.event === 'subscribe' && m.who?.username === CONTROLLER_ID), 4000, 'remote presence subscribe');
    const subEvt = presenceEvents.find((m) => m.event === 'subscribe' && m.who?.username === CONTROLLER_ID);
    assert.equal(subEvt.who.id, controller.id);
    assert.ok(!Array.isArray(subEvt.who));

    local.presence({ key: MASTER_KEY, channel, status: true });
    await waitFor(() => presenceEvents.some((m) =>
        m.event === 'status' && Array.isArray(m.who) && m.who.some((w) => w.id === controller.id && w.username === CONTROLLER_ID),
    ), 4000, 'status видит удалённого подписчика');

    const beforeUnsub = presenceEvents.filter((m) => m.event === 'unsubscribe').length;
    controller.disconnect();
    await waitFor(() => presenceEvents.filter((m) => m.event === 'unsubscribe' && m.who?.username === CONTROLLER_ID).length > beforeUnsub, 4000, 'remote presence unsubscribe');

    await wait(100);
    local.presence({ key: MASTER_KEY, channel, status: true });
    await waitFor(() => {
        const statuses = presenceEvents.filter((m) => m.event === 'status');
        const last = statuses[statuses.length - 1];
        return last && !last.who.some((w) => w.id === controller.id);
    }, 3000, 'status после ухода контроллера больше не содержит его id');
});

test('Кластер: me:false не доставляется обратно отправителю через кластер', { timeout: 20000 }, async (t) => {
    const mesh = await createClusterNodes(2);
    t.after(mesh.close);
    const [n1, n2] = mesh.nodes;

    const a = await connectApp(mqttsOpts(n1.ports.mqtts, { username: 'A' }));
    const b = await connectApp(mqttsOpts(n2.ports.mqtts, { username: 'B' }));
    t.after(() => { a.disconnect(); b.disconnect(); });

    const channel = 'volat/me0-cluster-test/';
    const aGot = [];
    const bGot = [];
    a.on('message', (m) => aGot.push(m.asObject()?.tag));
    b.on('message', (m) => bGot.push(m.asObject()?.tag));

    a.subscribe({ key: MASTER_KEY, channel });
    b.subscribe({ key: MASTER_KEY, channel });
    await wait(350);

    a.publish({ key: MASTER_KEY, channel, message: JSON.stringify({ tag: 'no-echo' }), me: false });
    await wait(350);
    assert.deepEqual(aGot, []);
    assert.deepEqual(bGot, ['no-echo']);

    a.publish({ key: MASTER_KEY, channel, message: JSON.stringify({ tag: 'with-echo' }), me: true });
    await wait(350);
    assert.deepEqual(aGot, ['with-echo']);
    assert.deepEqual(bGot, ['no-echo', 'with-echo']);
});

test('Кластер: обрыв межузлового соединения и восстановление без петель и лавины дублей', { timeout: 25000 }, async (t) => {
    const mesh = await createClusterNodes(2, { reconnectMinMs: 700, reconnectMaxMs: 1500 });
    t.after(mesh.close);
    const [n1, n2] = mesh.nodes;

    await waitFor(() => n1.server.cluster.stats().links === 1 && n2.server.cluster.stats().links === 1, 5000, 'линк установлен');

    const channel = 'volat/break-test/';
    const p1 = await connectApp(mqttsOpts(n1.ports.mqtts, { username: 'pub' }));
    const s1 = await connectApp(mqttsOpts(n1.ports.mqtts, { username: 'sub-local' }));
    const s2 = await connectApp(mqttsOpts(n2.ports.mqtts, { username: 'sub-remote' }));
    t.after(() => { p1.disconnect(); s1.disconnect(); s2.disconnect(); });

    const gotS1 = [];
    const gotS2 = [];
    s1.on('message', (m) => { if (m.channel === channel) gotS1.push(m.asObject().tag); });
    s2.on('message', (m) => { if (m.channel === channel) gotS2.push(m.asObject().tag); });

    s1.subscribe({ key: MASTER_KEY, channel });
    s2.subscribe({ key: MASTER_KEY, channel });
    await wait(300);

    p1.publish({ key: MASTER_KEY, channel, message: JSON.stringify({ tag: 'before-break' }) });
    await waitFor(() => gotS2.includes('before-break'), 4000, 'доставка до обрыва');

    n1.server.cluster.dropLinks();
    n2.server.cluster.dropLinks();
    await wait(80);
    assert.equal(n1.server.cluster.stats().links, 0);
    assert.equal(n2.server.cluster.stats().links, 0);

    p1.publish({ key: MASTER_KEY, channel, message: JSON.stringify({ tag: 'during-break' }) });
    await waitFor(() => gotS1.includes('during-break'), 2000, 'локальная доставка во время обрыва');
    await wait(250);
    assert.deepEqual(gotS2, ['before-break'], 'во время обрыва пакеты на другой узел не уходят');

    await waitFor(() => n1.server.cluster.stats().links === 1 && n2.server.cluster.stats().links === 1, 6000, 'кластерный линк восстановлен');
    await wait(300);

    p1.publish({ key: MASTER_KEY, channel, message: JSON.stringify({ tag: 'after-heal' }) });
    await waitFor(() => gotS2.includes('after-heal') && gotS1.includes('after-heal'), 4000, 'доставка после восстановления');
    await wait(400);

    assert.deepEqual(gotS2, ['before-break', 'after-heal'], 'без дублей, петель и доигрывания старого трафика');
    assert.deepEqual(gotS1, ['before-break', 'during-break', 'after-heal']);
});

test('Кластер: узел с чужим CLUSTER_SECRET не проходит handshake', { timeout: 15000 }, async (t) => {
    const mesh = await createClusterNodes(1);
    t.after(mesh.close);
    const base = mesh.nodes[0];

    const rogue = await createTransmitter({
        host: '127.0.0.1',
        mqttsPort: 0,
        tlsKey: pems.private,
        tlsCert: pems.cert,
        keys: [MASTER_KEY],
        cluster: {
            nodeId: 'rogue',
            secret: 'wrong-secret-987654321',
            host: '127.0.0.1',
            port: await getFreePort(),
            peers: [`127.0.0.1:${base.ports.cluster}`],
            snapshotIntervalMs: 200,
            reconnectMinMs: 300,
            reconnectMaxMs: 800,
        },
    });
    await rogue.start();
    t.after(() => rogue.close());

    await wait(800);
    assert.equal(base.server.cluster.stats().links, 0, 'узел с неверным секретом не должен попасть в links');
    assert.equal(rogue.cluster.stats().links, 0, 'rogue тоже не должен считать узел своим пиром');
});
