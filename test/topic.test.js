import test from 'node:test';
import assert from 'node:assert/strict';
import { normalizeChannel, parseKeyTopic } from '../src/protocol/topic.js';

test('normalizeChannel приводит канал к финальному слешу', () => {
    assert.equal(normalizeChannel('volat/config'), 'volat/config/');
    assert.equal(normalizeChannel('volat/config/'), 'volat/config/');
    assert.equal(normalizeChannel('volat/controller/123'), 'volat/controller/123/');
    assert.equal(normalizeChannel(''), '/');
    assert.equal(normalizeChannel(null), '/');
});

test('parseKeyTopic разбирает ключ, канал и query-параметры', () => {
    const p1 = parseKeyTopic('K123/volat/config');
    assert.equal(p1.key, 'K123');
    assert.equal(p1.channel, 'volat/config/');
    assert.equal(p1.params.toString(), '');

    const p2 = parseKeyTopic('K123/volat/controller/42/?me=0');
    assert.equal(p2.key, 'K123');
    assert.equal(p2.channel, 'volat/controller/42/');
    assert.equal(p2.params.get('me'), '0');

    const p3 = parseKeyTopic('K123/volat/controller/42?me=1');
    assert.equal(p3.key, 'K123');
    assert.equal(p3.channel, 'volat/controller/42/');
    assert.equal(p3.params.get('me'), '1');

    const p4 = parseKeyTopic('key/with/slash/subtopic/?me=0&foo=bar');
    assert.equal(p4.key, 'key');
    assert.equal(p4.channel, 'with/slash/subtopic/');
    assert.equal(p4.params.get('me'), '0');
    assert.equal(p4.params.get('foo'), 'bar');
});

test('parseKeyTopic отклоняет невалидные и служебные топики', () => {
    assert.equal(parseKeyTopic(''), null);
    assert.equal(parseKeyTopic(null), null);
    assert.equal(parseKeyTopic(undefined), null);
    assert.equal(parseKeyTopic(42), null);
    assert.equal(parseKeyTopic('nokey'), null);
    assert.equal(parseKeyTopic('/channel'), null);
    assert.equal(parseKeyTopic('key/'), null);
    assert.equal(parseKeyTopic('key'), null);
    assert.equal(parseKeyTopic('emitter/me/'), null);
    assert.equal(parseKeyTopic('emitter/me'), null);
    assert.equal(parseKeyTopic('emitter/presence/'), null);
    assert.equal(parseKeyTopic('$SYS/broker/clients/connected'), null);
});
