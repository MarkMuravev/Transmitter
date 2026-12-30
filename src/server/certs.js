import fs from 'node:fs';
import path from 'node:path';
import net from 'node:net';
import selfsigned from 'selfsigned';

export function generateCertPair({ commonName = 'localhost', days = 3650, extraSans = [] } = {}) {
    const altNames = [];
    const seen = new Set();
    const addAltName = (entry) => {
        const id = `${entry.type}:${entry.ip || entry.value}`;
        if (seen.has(id)) return;
        seen.add(id);
        altNames.push(entry);
    };

    addAltName({ type: 2, value: 'localhost' });
    addAltName({ type: 7, ip: '127.0.0.1' });
    addAltName({ type: 7, ip: '::1' });
    for (const raw of Array.isArray(extraSans) ? extraSans : []) {
        const value = String(raw || '').trim();
        if (!value) continue;
        addAltName(net.isIP(value) ? { type: 7, ip: value } : { type: 2, value });
    }

    const pems = selfsigned.generate([{ name: 'commonName', value: commonName }], {
        keySize: 2048,
        days,
        extensions: [{ name: 'subjectAltName', altNames }],
    });
    return { key: pems.private, cert: pems.cert };
}

function writeFileAtomic(filePath, data, mode) {
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    const tmpPath = `${filePath}.${process.pid}.${Date.now()}.tmp`;
    try {
        fs.writeFileSync(tmpPath, data, { mode });
        fs.renameSync(tmpPath, filePath);
    } finally {
        if (fs.existsSync(tmpPath)) fs.rmSync(tmpPath, { force: true });
    }
}

export function ensureCertificates({
    keyPath,
    certPath,
    autoGenerate = true,
    force = false,
    commonName = 'localhost',
    extraSans = [],
    days = 3650,
} = {}) {
    const resolvedKey = path.resolve(keyPath);
    const resolvedCert = path.resolve(certPath);

    if (!force && fs.existsSync(resolvedKey) && fs.existsSync(resolvedCert)) {
        return {
            key: fs.readFileSync(resolvedKey),
            cert: fs.readFileSync(resolvedCert),
            generated: false,
            keyPath: resolvedKey,
            certPath: resolvedCert,
        };
    }

    if (!force && !autoGenerate) {
        return { key: null, cert: null, generated: false, keyPath: resolvedKey, certPath: resolvedCert };
    }

    const pair = generateCertPair({ commonName, extraSans, days });
    writeFileAtomic(resolvedKey, pair.key, 0o600);
    writeFileAtomic(resolvedCert, pair.cert, 0o644);

    return {
        key: Buffer.from(pair.key),
        cert: Buffer.from(pair.cert),
        generated: true,
        keyPath: resolvedKey,
        certPath: resolvedCert,
    };
}
