import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import tls from 'node:tls';
import { X509Certificate } from 'node:crypto';
import { createRequire } from 'node:module';
import { loadConfig } from '../src/config.js';
import { createTransmitter } from '../src/server/createBrokerServer.js';

const require = createRequire(import.meta.url);
const mqtt = require('mqtt5');

const makeTmpDir = (t) => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'transmitter-certs-'));
    t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
    return dir;
};

test('TLS-сертификаты: автогенерация при старте, повторное использование и реальный MQTT/TLS коннект', { timeout: 30000 }, async (t) => {
    const dir = makeTmpDir(t);
    const env = { TRANSMITTER_KEY: 'k', TLS_EXTRA_SANS: 'broker.example.test, 10.1.2.3' };

    const cfg1 = loadConfig(env, dir);
    assert.equal(cfg1.tlsCertGenerated, true);
    assert.ok(Buffer.isBuffer(cfg1.tlsKey) && cfg1.tlsKey.length > 0);
    assert.ok(Buffer.isBuffer(cfg1.tlsCert) && cfg1.tlsCert.length > 0);
    assert.ok(fs.existsSync(cfg1.tlsKeyFile) && fs.existsSync(cfg1.tlsCertFile));
    if (process.platform !== 'win32') {
        assert.equal(fs.statSync(cfg1.tlsKeyFile).mode & 0o777, 0o600);
    }

    const x509 = new X509Certificate(cfg1.tlsCert);
    assert.match(x509.subjectAltName, /DNS:localhost/);
    assert.match(x509.subjectAltName, /IP Address:127\.0\.0\.1/);
    assert.match(x509.subjectAltName, /DNS:broker\.example\.test/);
    assert.match(x509.subjectAltName, /IP Address:10\.1\.2\.3/);

    const cfg2 = loadConfig(env, dir);
    assert.equal(cfg2.tlsCertGenerated, false, 'существующая пара не должна перегенерироваться');
    assert.ok(cfg2.tlsCert.equals(cfg1.tlsCert) && cfg2.tlsKey.equals(cfg1.tlsKey));

    const server = await createTransmitter({
        keys: ['k'],
        host: '127.0.0.1',
        mqttsPort: 0,
        healthPort: null,
        tlsKey: cfg1.tlsKey,
        tlsCert: cfg1.tlsCert,
    });
    const ports = await server.start();
    let closed = false;
    const closeOnce = async () => {
        if (!closed) {
            closed = true;
            await server.close();
        }
    };
    t.after(closeOnce);

    const client = mqtt.connect({
        protocol: 'mqtts',
        host: '127.0.0.1',
        port: ports.mqtts,
        rejectUnauthorized: false,
        connectTimeout: 5000,
    });
    t.after(() => client.end(true));
    await new Promise((resolve, reject) => {
        client.once('connect', resolve);
        client.once('error', reject);
    });
    client.end(true);
    await closeOnce();
});

test('TLS-сертификаты: неполная пара заменяется согласованной, поддерживаются вложенные TLS_KEY_FILE/TLS_CERT_FILE', { timeout: 15000 }, (t) => {
    const dir = makeTmpDir(t);
    const env = {
        TRANSMITTER_KEY: 'k',
        TLS_KEY_FILE: path.join('ssl', 'nested', 'node-key.pem'),
        TLS_CERT_FILE: path.join('ssl', 'nested', 'node-cert.pem'),
    };

    const keyAbs = path.resolve(dir, env.TLS_KEY_FILE);
    fs.mkdirSync(path.dirname(keyAbs), { recursive: true });
    fs.writeFileSync(keyAbs, 'not-a-valid-key');

    const cfg = loadConfig(env, dir);
    assert.equal(cfg.tlsCertGenerated, true);
    assert.ok(cfg.tlsKeyFile.endsWith(path.join('ssl', 'nested', 'node-key.pem')));
    assert.ok(cfg.tlsCertFile.endsWith(path.join('ssl', 'nested', 'node-cert.pem')));
    const testServer = tls.createServer({ key: cfg.tlsKey, cert: cfg.tlsCert });
    testServer.close();
});

test('TLS-сертификаты: TLS_AUTO_GENERATE=false отключает создание файлов', (t) => {
    const dir = makeTmpDir(t);
    const cfg = loadConfig({ TRANSMITTER_KEY: 'k', TLS_AUTO_GENERATE: 'false' }, dir);
    assert.equal(cfg.tlsKey, null);
    assert.equal(cfg.tlsCert, null);
    assert.equal(cfg.tlsCertGenerated, false);
    assert.equal(fs.existsSync(cfg.tlsKeyFile), false);
    assert.equal(fs.existsSync(cfg.tlsCertFile), false);
});
