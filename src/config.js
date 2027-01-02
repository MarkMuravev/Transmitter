import os from 'node:os';
import path from 'node:path';
import { ensureCertificates } from './server/certs.js';

const optionalPort = (value) => {
    if (value == null || String(value).trim() === '') return null;
    return Number(value);
};

const boolValue = (value, fallback) => {
    if (value == null || String(value).trim() === '') return fallback;
    return !['false', '0', 'no', 'off'].includes(String(value).trim().toLowerCase());
};

export function loadConfig(env = process.env, cwd = process.cwd()) {
    const masterKey = String(env.TRANSMITTER_KEY || '').trim();
    const extraKeys = String(env.TRANSMITTER_EXTRA_KEYS || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);

    const keyPath = path.resolve(cwd, env.TLS_KEY_FILE || 'certs/key.pem');
    const certPath = path.resolve(cwd, env.TLS_CERT_FILE || 'certs/cert.pem');
    const extraSans = String(env.TLS_EXTRA_SANS || '').split(',').map((s) => s.trim()).filter(Boolean);
    const certs = ensureCertificates({
        keyPath,
        certPath,
        autoGenerate: boolValue(env.TLS_AUTO_GENERATE, true),
        commonName: os.hostname() || 'localhost',
        extraSans: [os.hostname(), ...extraSans].filter(Boolean),
    });

    const clusterSecret = String(env.CLUSTER_SECRET || '').trim();
    const clusterPeers = String(env.CLUSTER_PEERS || '').split(',').map((s) => s.trim()).filter(Boolean);
    const clusterEnabled = Boolean(clusterSecret || clusterPeers.length || env.NODE_ID);

    return {
        host: env.BIND_HOST || '0.0.0.0',
        mqttsPort: Number(env.MQTTS_PORT || 8883),
        mqttPort: optionalPort(env.MQTT_PORT),
        wsPort: optionalPort(env.WS_PORT),
        healthPort: optionalPort(env.HEALTH_PORT ?? '8081'),
        tlsKey: certs.key,
        tlsCert: certs.cert,
        tlsKeyFile: certs.keyPath,
        tlsCertFile: certs.certPath,
        tlsCertGenerated: certs.generated,
        keys: Array.from(new Set([...(masterKey ? [masterKey] : []), ...extraKeys])),
        maxPayloadBytes: Number(env.MAX_PAYLOAD_BYTES || 512 * 1024),
        legacyKeyEnabled: boolValue(env.LEGACY_KEY_ENABLED, true),
        roleKeySecret: String(env.ROLE_KEY_SECRET || '').trim() || null,
        rateLimit: {
            enabled: boolValue(env.RATE_LIMIT_ENABLED, true),
            ratePerSec: Number(env.RATE_LIMIT_PER_SEC || 300),
            burst: Number(env.RATE_LIMIT_BURST || 600),
        },
        watchdog: {
            enabled: boolValue(env.WATCHDOG_ENABLED, true),
            intervalMs: Number(env.WATCHDOG_INTERVAL_MS || 10000),
            probeTimeoutMs: Number(env.WATCHDOG_PROBE_TIMEOUT_MS || 5000),
            maxFailures: Number(env.WATCHDOG_MAX_FAILURES || 3),
            maxEventLoopLagMs: Number(env.WATCHDOG_MAX_EVENT_LOOP_LAG_MS || 15000),
            notifySocket: env.TRANSMITTER_NOTIFY_SOCKET || env.NOTIFY_SOCKET || '',
        },
        cluster: clusterEnabled ? {
            nodeId: env.NODE_ID || os.hostname(),
            secret: clusterSecret,
            peers: clusterPeers,
            port: Number(env.CLUSTER_PORT || 9444),
            host: env.CLUSTER_BIND_HOST || env.BIND_HOST || '0.0.0.0',
        } : null,
    };
}
