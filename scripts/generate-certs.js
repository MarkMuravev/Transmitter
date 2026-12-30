import fs from 'node:fs';
import path from 'node:path';
import selfsigned from 'selfsigned';

const outDir = path.resolve(process.cwd(), 'certs');
fs.mkdirSync(outDir, { recursive: true });

const pems = selfsigned.generate([{ name: 'commonName', value: 'localhost' }], {
    keySize: 2048,
    days: 3650,
    extensions: [{
        name: 'subjectAltName',
        altNames: [
            { type: 2, value: 'localhost' },
            { type: 7, ip: '127.0.0.1' },
        ],
    }],
});

fs.writeFileSync(path.join(outDir, 'key.pem'), pems.private);
fs.writeFileSync(path.join(outDir, 'cert.pem'), pems.cert);
console.log('Сертификаты сохранены в', outDir);
