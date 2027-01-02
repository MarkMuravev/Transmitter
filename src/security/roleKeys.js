import crypto from 'node:crypto';

const ROLES = new Set(['collector', 'controller', 'operator', 'watchdog']);
const SCOPE_RE = /^[A-Za-z0-9-]{0,64}$/;
const MAC_HEX_LEN = 32;
const KEY_PREFIX = 'rk';

function computeMac(secret, role, scope) {
    return crypto
        .createHmac('sha256', String(secret))
        .update(`transmitter-role-key:${role}:${scope}`)
        .digest('hex')
        .slice(0, MAC_HEX_LEN);
}

export function deriveRoleKey({ secret, role, scope = '' } = {}) {
    if (!secret || String(secret).length < 8) {
        throw new Error('Для ролевого ключа нужен secret длиной не менее 8 символов');
    }
    if (!ROLES.has(role)) {
        throw new Error(`Неизвестная роль ключа: ${role}`);
    }
    const normScope = String(scope || '');
    if (!SCOPE_RE.test(normScope)) {
        throw new Error('Недопустимый scope ролевого ключа (только латиница, цифры и дефис до 64 символов)');
    }
    return `${KEY_PREFIX}_${role}_${normScope || '*'}_${computeMac(secret, role, normScope)}`;
}

export function verifyRoleKey(key, secret) {
    if (typeof key !== 'string' || !secret) return null;
    const parts = key.split('_');
    if (parts.length !== 4 || parts[0] !== KEY_PREFIX) return null;
    const [, role, scopePart, mac] = parts;
    if (!ROLES.has(role) || !/^[0-9a-f]{32}$/.test(mac)) return null;
    const scope = scopePart === '*' ? '' : scopePart;
    if (!SCOPE_RE.test(scope)) return null;
    const expected = Buffer.from(computeMac(secret, role, scope), 'hex');
    const actual = Buffer.from(mac, 'hex');
    if (expected.length !== actual.length || !crypto.timingSafeEqual(expected, actual)) return null;
    return { role, scope };
}

export function authorizeRole({ role, scope = '', channel, action } = {}) {
    if (typeof channel !== 'string' || !channel.endsWith('/')) return false;
    const canPub = action === 'publish';
    const canSub = action === 'subscribe';
    if (!canPub && !canSub) return false;

    switch (role) {
        case 'watchdog':
            return channel === '__transmitter_watchdog/';
        case 'collector':
            if (channel.startsWith('volat/collector/') || channel.startsWith('volat/schedule/')) return true;
            return canSub && channel.startsWith('volat/config/');
        case 'controller': {
            const controllerPrefix = scope ? `volat/controller/${scope}/` : 'volat/controller/';
            const schedulePrefix = scope ? `volat/schedule/${scope}/` : 'volat/schedule/';
            if (channel.startsWith(controllerPrefix) || channel.startsWith(schedulePrefix)) return true;
            if (channel.startsWith('volat/collector/')) return canPub;
            return canSub && channel.startsWith('volat/config/');
        }
        case 'operator':
            return channel.startsWith('volat/controller/')
                || channel.startsWith('volat/schedule/')
                || channel.startsWith('volat/config/');
        default:
            return false;
    }
}

export function createKeyAuthorizer({ keys = [], legacyKeyEnabled = true, roleKeySecret = null } = {}) {
    const validLegacyKeys = new Set(keys);
    return (key, channel, action) => {
        if (legacyKeyEnabled && validLegacyKeys.has(key)) return true;
        if (!key || !roleKeySecret) return false;
        const identity = verifyRoleKey(key, roleKeySecret);
        if (!identity) return false;
        return authorizeRole({ ...identity, channel, action });
    };
}
