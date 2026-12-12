const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const source = readFileSync(join(__dirname, '../src/main/resources/static/javascript/jquery.jsonview.js'), 'utf8');

function render(value, options) {
    const element = { getElementsByClassName: () => [] };
    let html;
    const jquery = () => ({ 0: element, html: rendered => { html = rendered; } });
    jquery.fn = {};
    jquery.extend = Object.assign;
    vm.runInNewContext(source, { jQuery: jquery });
    jquery.fn.JSONView.call({ each: callback => callback.call(element) }, value, options);
    return html;
}

test('document text and property names stay escaped in both display modes', () => {
    for (const nl2br of [true, false]) {
        const html = render({ '<heading>': ['<sample> & text'] }, { nl2br });
        assert.ok(html.includes('&lt;heading&gt;'));
        assert.ok(html.includes('&lt;sample&gt; &amp; text'));
        assert.ok(!html.includes('<sample>'));
    }
});

test('links preserve their label and escape the attribute value', () => {
    const html = render({ url: 'https://example.org/?a=1&b=2' });
    assert.ok(html.includes('href="https://example.org/?a=1&amp;b=2"'));
});
