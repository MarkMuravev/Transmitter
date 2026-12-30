import { loadConfig } from './config.js';
import { createTransmitter } from './server/createBrokerServer.js';

const config = loadConfig();

if (!config.keys.length) {
    console.error('Не задан ключ доступа. Укажите TRANSMITTER_KEY (и при необходимости TRANSMITTER_EXTRA_KEYS) в env.');
    process.exit(1);
}

if (!config.tlsKey || !config.tlsCert) {
    console.error('Не найдены сертификаты TLS (certs/key.pem, certs/cert.pem). Запустите: npm run gen-certs');
    process.exit(1);
}

const server = await createTransmitter(config);

server.broker.on('clientError', (client, err) => {
    if (client) console.log('[ClientError]', client.id, err.message);
});

const ports = await server.start();
console.log('[Transmitter] Запущен. Порты:', JSON.stringify(ports), '| ключей:', config.keys.length,
    config.cluster ? `| кластер: ${config.cluster.nodeId} (пиров: ${config.cluster.peers.length})` : '| кластер выключен');

let shuttingDown = false;
const shutdown = async (signal) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`[Transmitter] Получен ${signal}, остановка...`);
    await server.close();
    process.exit(0);
};

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
