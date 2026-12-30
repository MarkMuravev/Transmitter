import path from 'node:path';
import os from 'node:os';
import { ensureCertificates } from '../src/server/certs.js';

const outDir = path.resolve(process.cwd(), 'certs');
const result = ensureCertificates({
    keyPath: path.join(outDir, 'key.pem'),
    certPath: path.join(outDir, 'cert.pem'),
    force: true,
    commonName: os.hostname() || 'localhost',
    extraSans: [os.hostname()].filter(Boolean),
});

console.log('Сертификаты сохранены в', outDir, result.keyPath, result.certPath);
