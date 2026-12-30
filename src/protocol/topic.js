export function normalizeChannel(channel) {
    const value = String(channel || '');
    return value.endsWith('/') ? value : `${value}/`;
}

export function parseKeyTopic(topic) {
    if (typeof topic !== 'string' || topic.startsWith('emitter/') || topic.startsWith('$')) {
        return null;
    }
    const qIndex = topic.indexOf('?');
    const path = qIndex === -1 ? topic : topic.slice(0, qIndex);
    const query = qIndex === -1 ? '' : topic.slice(qIndex + 1);
    const slash = path.indexOf('/');
    if (slash <= 0 || slash === path.length - 1) {
        return null;
    }
    const key = path.slice(0, slash);
    const channel = normalizeChannel(path.slice(slash + 1));
    return { key, channel, params: new URLSearchParams(query) };
}
