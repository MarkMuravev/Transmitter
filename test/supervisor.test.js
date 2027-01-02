import test from 'node:test';
import assert from 'node:assert/strict';
import dgram from 'node:dgram';
import { spawn } from 'node:child_process';
import { pathToFileURL } from 'node:url';
import path from 'node:path';
import selfsigned from 'selfsigned';
import { parseNotifyTarget, createSupervisor } from '../src/supervisor.js';

const pems = selfsigned.generate([{ name: 'commonName', value: 'localhost' }], { keySize: 2048, days: 1 });

const SERVER_URL = pathToFileURL(path.resolve('src/server/createBrokerServer.js')).href;
const SUPERVISOR_URL = pathToFileURL(path.resolve('src/supervisor.js')).href;

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function createUdpCollector() {
    const sock = dgram.createSocket('udp4');
    const events = [];
    sock.on('message', (msg) => events.push({ text: msg.toString('utf8'), at: Date.now() }));
    await new Promise((resolve, reject) => {
        sock.once('error', reject);
        sock.bind(0, '127.0.0.1', () => resolve());
    });
    return {
        events,
        port: sock.address().port,
        close() {
            return new Promise((resolve) => sock.close(() => resolve()));
        },
    };
}

async function waitFor(predicate, timeoutMs = 7000, label = 'условие') {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
        if (predicate()) return;
        await wait(50);
    }
    throw new Error(`Таймаут ожидания: ${label} (${timeoutMs} мс)`);
}

function makeChildSource() {
    return `
import { createTransmitter } from ${JSON.stringify(SERVER_URL)};
import { createSupervisor } from ${JSON.stringify(SUPERVISOR_URL)};

const server = await createTransmitter({
    host: '127.0.0.1',
    mqttsPort: 0,
    tlsKey: process.env.TEST_TLS_KEY,
    tlsCert: process.env.TEST_TLS_CERT,
    keys: ['test-transmitter-master-key'],
    rateLimit: { enabled: false },
});
await server.start();

const sup = createSupervisor({
    probe: () => server.probe({ timeoutMs: 600 }),
    intervalMs: 250,
    probeTimeoutMs: 1000,
    maxFailures: 3,
    lagCheckIntervalMs: 100,
    maxEventLoopLagMs: Number(process.env.MAX_LAG_MS || 5000),
    notifySocket: process.env.TEST_NOTIFY_SOCKET,
});
server.setSupervisor(sup);
sup.start();

const scenario = process.env.SCENARIO || '';
if (scenario === 'mqtt-hang') {
    setTimeout(() => {
        server.broker.authorizePublish = () => {};
    }, 1200);
} else if (scenario === 'loop-block') {
    setTimeout(() => {
        const end = Date.now() + 2000;
        while (Date.now() < end) {}
    }, 1200);
}
`;
}

function spawnBrokerChild(port, scenario, extraEnv = {}) {
    const source = makeChildSource();
    const child = spawn(process.execPath, ['--input-type=module', '-e', source], {
        cwd: process.cwd(),
        env: {
            ...process.env,
            TEST_TLS_KEY: pems.private,
            TEST_TLS_CERT: pems.cert,
            TEST_NOTIFY_SOCKET: `127.0.0.1:${port}`,
            SCENARIO: scenario,
            ...extraEnv,
        },
        stdio: ['ignore', 'pipe', 'pipe'],
    });
    let output = '';
    child.stdout.on('data', (d) => { output += d.toString(); });
    child.stderr.on('data', (d) => { output += d.toString(); });
    const exited = new Promise((resolve) => child.once('exit', (code, signal) => resolve({ code, signal })));
    return { child, exited, output: () => output };
}

test('parseNotifyTarget разбирает форматы systemd/udp notify', () => {
    assert.deepEqual(parseNotifyTarget('/run/systemd/notify'), {
        kind: 'unix', socketType: 'unix_dgram', path: '/run/systemd/notify',
    });
    const abstractTarget = parseNotifyTarget('@notify');
    assert.equal(abstractTarget.kind, 'unix');
    assert.equal(abstractTarget.path.charCodeAt(0), 0);
    assert.equal(abstractTarget.path.slice(1), 'notify');
    assert.deepEqual(parseNotifyTarget('udp://127.0.0.1:12345'), {
        kind: 'udp', socketType: 'udp4', host: '127.0.0.1', port: 12345,
    });
    assert.deepEqual(parseNotifyTarget('127.0.0.1:23456'), {
        kind: 'udp', socketType: 'udp4', host: '127.0.0.1', port: 23456,
    });
    assert.equal(parseNotifyTarget(''), null);
    assert.equal(parseNotifyTarget('not-a-socket'), null);
});

test('Supervisor: счётчик неудач, сброс успехом, стоп при пороге и WATCHDOG=1 через dgram', async () => {
    const collector = await createUdpCollector();
    try {
        const queue = [
            { ok: false, error: 'fail-1' },
            { ok: false, error: 'fail-2' },
            { ok: true, latencyMs: 12 },
            { ok: false, error: 'bad-a' },
            { ok: false, error: 'bad-b' },
            { ok: false, error: 'bad-c' },
        ];
        const failures = [];
        const sup = createSupervisor({
            probe: async () => queue.shift() ?? { ok: true },
            maxFailures: 3,
            notifySocket: `udp://127.0.0.1:${collector.port}`,
            onFailure: (reason) => failures.push(reason),
        });

        await sup.runOnce();
        assert.equal(sup.stats().consecutiveFailures, 1);
        await sup.runOnce();
        assert.equal(sup.stats().consecutiveFailures, 2);
        assert.equal(failures.length, 0);

        await sup.runOnce();
        assert.equal(sup.stats().consecutiveFailures, 0);
        assert.equal(sup.stats().lastLatencyMs, 12);

        await sup.runOnce();
        await sup.runOnce();
        assert.equal(failures.length, 0);
        await sup.runOnce();
        assert.equal(failures.length, 1);
        assert.match(failures[0], /bad-c/);
        assert.equal(sup.stats().running, false);

        const callsBefore = failures.length;
        await sup.runOnce();
        assert.equal(failures.length, callsBefore, 'после срабатывания onFailure повторно не вызывается');

        await new Promise((resolve) => setTimeout(resolve, 120));
        const wdCount = collector.events.filter((m) => m.text === 'WATCHDOG=1').length;
        assert.equal(wdCount, 1, 'WATCHDOG=1 отправлен ровно один раз — за успешную пробу');
        sup.stop();
    } finally {
        await collector.close();
    }
});

test('Supervisor.start: шлёт READY=1 и периодические WATCHDOG=1 и прекращает при неудачах пробы', async () => {
    const collector = await createUdpCollector();
    let healthy = true;
    const sup = createSupervisor({
        probe: async () => (healthy ? { ok: true, latencyMs: 3 } : { ok: false, error: 'degraded' }),
        intervalMs: 120,
        watchdogIntervalMs: 100,
        maxFailures: 50,
        notifySocket: `127.0.0.1:${collector.port}`,
    });
    try {
        sup.start();
        await waitFor(() => collector.events.some((e) => e.text === 'READY=1'), 3000, 'READY=1');
        await waitFor(() => collector.events.filter((e) => e.text === 'WATCHDOG=1').length >= 2, 3000, 'первые WATCHDOG=1');

        healthy = false;
        await waitFor(() => sup.stats().consecutiveFailures >= 2, 3000, 'накопление неудач');
        await wait(50);
        const wdBefore = collector.events.filter((e) => e.text === 'WATCHDOG=1').length;
        await wait(500);
        const wdAfter = collector.events.filter((e) => e.text === 'WATCHDOG=1').length;
        assert.equal(wdAfter, wdBefore, 'пока пробы падают, WATCHDOG=1 не отправляется');
        assert.equal(sup.stats().running, true);

        healthy = true;
        await waitFor(() => sup.stats().consecutiveFailures === 0, 3000, 'восстановление после сбоя');
        await waitFor(() => collector.events.filter((e) => e.text === 'WATCHDOG=1').length > wdAfter, 2000, 'WATCHDOG=1 после восстановления');
    } finally {
        sup.stop();
        await collector.close();
    }
});

test('Supervisor в дочернем процессе: зависание MQTT -> exit(1) -> повторный запуск поднимает здоровый узел', { timeout: 30000 }, async () => {
    const collector = await createUdpCollector();
    let second = null;
    let first = null;
    try {
        first = spawnBrokerChild(collector.port, 'mqtt-hang');
        await waitFor(() => collector.events.some((e) => e.text === 'READY=1'), 8000, 'READY=1 от 1-го процесса');
        await waitFor(() => collector.events.some((e) => e.text === 'WATCHDOG=1'), 8000, 'WATCHDOG=1 от 1-го процесса');

        const res1 = await Promise.race([
            first.exited,
            wait(12000).then(() => ({ timeout: true })),
        ]);
        assert.equal(res1.code, 1, `1-й процесс должен завершиться с кодом 1 при зависшем MQTT; лог:\n${first.output()}`);

        // Аналог systemd Restart=always: перезапускаем сервис после exit(1)
        const mark = collector.events.length;
        second = spawnBrokerChild(collector.port, 'none');
        await waitFor(
            () => collector.events.slice(mark).some((e) => e.text === 'READY=1'),
            8000,
            `READY=1 от перезапущенного процесса; лог: ${second.output()}`,
        );
        await waitFor(
            () => collector.events.slice(mark).filter((e) => e.text === 'WATCHDOG=1').length >= 2,
            8000,
            `WATCHDOG=1 от перезапущенного процесса; лог: ${second.output()}`,
        );
        assert.equal(second.child.exitCode, null, 'перезапущенный процесс остаётся работать');
    } finally {
        if (second && second.child.exitCode === null) second.child.kill();
        if (first && first.child.exitCode === null) first.child.kill();
        await collector.close();
    }
});

test('Supervisor в дочернем процессе: блокировка event loop прекращает WATCHDOG=1 и завершает процесс', { timeout: 30000 }, async () => {
    const collector = await createUdpCollector();
    let child = null;
    try {
        child = spawnBrokerChild(collector.port, 'loop-block', { MAX_LAG_MS: '1200' });
        const exitResult = await Promise.race([
            child.exited.then((r) => ({ ...r, exitedAt: Date.now() })),
            wait(15000).then(() => ({ timeout: true })),
        ]);
        assert.equal(exitResult.code, 1, `процесс с заблокированным event loop должен выйти с кодом 1; лог:\n${child.output()}`);

        const wdTimes = collector.events.filter((e) => e.text === 'WATCHDOG=1').map((e) => e.at);
        assert.ok(wdTimes.length >= 2, `должны быть периодические WATCHDOG до блокировки: ${wdTimes.length}`);
        let maxGap = exitResult.exitedAt - wdTimes[wdTimes.length - 1];
        for (let i = 1; i < wdTimes.length; i++) maxGap = Math.max(maxGap, wdTimes[i] - wdTimes[i - 1]);
        assert.ok(maxGap >= 1700, `во время блокировки цикла рассылка WATCHDOG должна прерываться (maxGap=${maxGap} мс)`);
    } finally {
        if (child && child.child.exitCode === null) child.child.kill();
        await collector.close();
    }
});
