import { loadConfig } from './config.js';
import { createTransmitter } from './server/createBrokerServer.js';
import { createSupervisor } from './supervisor.js';

const config = loadConfig();

if (!config.keys.length && (config.legacyKeyEnabled || !config.roleKeySecret)) {
    console.error('Не задан ключ доступа. Укажите TRANSMITTER_KEY (и при необходимости TRANSMITTER_EXTRA_KEYS) в env или настройте ROLE_KEY_SECRET при LEGACY_KEY_ENABLED=false.');
    process.exit(1);
}

if (!config.tlsKey || !config.tlsCert) {
    console.error(`Не найдены сертификаты TLS (${config.tlsKeyFile}, ${config.tlsCertFile}) и их автогенерация отключена (TLS_AUTO_GENERATE=false).`);
    process.exit(1);
}

if (config.tlsCertGenerated) {
    console.log(`[Transmitter] TLS-сертификаты отсутствовали — создан самоподписанный сертификат: ${config.tlsCertFile} (ключ: ${config.tlsKeyFile})`);
}

const server = await createTransmitter(config);

server.broker.on('clientError', (client, err) => {
    if (client) console.log('[ClientError]', client.id, err.message);
});

const ports = await server.start();
console.log('[Transmitter] Запущен. Порты:', JSON.stringify(ports), '| ключей:', config.keys.length,
    config.cluster ? `| кластер: ${config.cluster.nodeId} (пиров: ${config.cluster.peers.length})` : '| кластер выключен');

let supervisor = null;
if (config.watchdog.enabled) {
    supervisor = createSupervisor({
        probe: () => server.probe({ timeoutMs: config.watchdog.probeTimeoutMs }),
        intervalMs: config.watchdog.intervalMs,
        probeTimeoutMs: config.watchdog.probeTimeoutMs + 1000,
        maxFailures: config.watchdog.maxFailures,
        maxEventLoopLagMs: config.watchdog.maxEventLoopLagMs,
        notifySocket: config.watchdog.notifySocket,
    });
    server.setSupervisor(supervisor);
    supervisor.start();
    console.log(`[Transmitter] Self-watchdog включён (интервал ${config.watchdog.intervalMs} мс, maxFailures ${config.watchdog.maxFailures})`);
}

let shuttingDown = false;
const shutdown = async (signal) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`[Transmitter] Получен ${signal}, остановка...`);
    if (supervisor) supervisor.stop();
    await server.close();
    process.exit(0);
};

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
