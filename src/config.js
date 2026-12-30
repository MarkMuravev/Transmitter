import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const optionalPort = (value) => {
    if (value == null || String(value).trim() === '') return null;
    return Number(value);
};

export function loadConfig(env = process.env, cwd = process.cwd()) {
    const masterKey = String(env.TRANSMITTER_KEY || '').trim();
    const extraKeys = String(env.TRANSMITTER_EXTRA_KEYS || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);

    const keyPath = path.resolve(cwd, env.TLS_KEY_FILE || 'certs/key.pem');
    const certPath = path.resolve(cwd, env.TLS_CERT_FILE || 'certs/cert.pem');

    const clusterSecret = String(env.CLUSTER_SECRET || '').trim();
    const clusterPeers = String(env.CLUSTER_PEERS || '').split(',').map((s) => s.trim()).filter(Boolean);
    const clusterEnabled = Boolean(clusterSecret || clusterPeers.length || env.NODE_ID);

    return {
        host: env.BIND_HOST || '0.0.0.0',
        mqttsPort: Number(env.MQTTS_PORT || 8883),
        mqttPort: optionalPort(env.MQTT_PORT),
        wsPort: optionalPort(env.WS_PORT),
        healthPort: optionalPort(env.HEALTH_PORT ?? '8081'),
        tlsKey: fs.existsSync(keyPath) ? fs.readFileSync(keyPath) : null,
        tlsCert: fs.existsSync(certPath) ? fs.readFileSync(certPath) : null,
        keys: Array.from(new Set([...(masterKey ? [masterKey] : []), ...extraKeys])),
        maxPayloadBytes: Number(env.MAX_PAYLOAD_BYTES || 512 * 1024),
        cluster: clusterEnabled ? {
            nodeId: env.NODE_ID || os.hostname(),
            secret: clusterSecret,
            peers: clusterPeers,
            port: Number(env.CLUSTER_PORT || 9444),
            host: env.CLUSTER_BIND_HOST || env.BIND_HOST || '0.0.0.0',
        } : null,
    };
}
