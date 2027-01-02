export function createRateLimiter({ enabled = true, ratePerSec = 300, burst = 600 } = {}) {
    const isEnabled = enabled !== false;
    const rate = Number(ratePerSec) > 0 ? Number(ratePerSec) : 300;
    const maxTokens = Number(burst) > 0 ? Number(burst) : 600;
    let buckets = new WeakMap();

    return {
        allow(client) {
            if (!isEnabled || !client) return true;
            const now = Date.now();
            const prev = buckets.get(client);
            const tokens = prev
                ? Math.min(maxTokens, prev.tokens + ((now - prev.updatedAt) / 1000) * rate)
                : maxTokens;
            if (tokens < 1) {
                buckets.set(client, { tokens, updatedAt: now });
                return false;
            }
            buckets.set(client, { tokens: tokens - 1, updatedAt: now });
            return true;
        },
        reset() {
            buckets = new WeakMap();
        },
    };
}
