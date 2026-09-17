import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const src = readFileSync(new URL('../static/index.html', import.meta.url), 'utf8');
function harness() {
  const bubbles = [];
  const elements = new Map();
  const element = () => ({ textContent:'', dataset:{}, style:{},
    setAttribute() {}, removeAttribute() {}, getAttribute() { return 'false'; },
    querySelector() { return { style:{} }; } });
  const context = vm.createContext({
    bubbles, state:{}, fmtK:String, render() {}, scroll() {},
    collapseToolNotes() {}, settleThinkFold() {}, attachThumbs() {}, onErr() {},
    paint() {}, mkEl:(_tag, _class, text) => ({ textContent:text }),
    $:id => { if (!elements.has(id)) elements.set(id, element()); return elements.get(id); },
    setText:(el, text) => { el.__text = text; },
    add:(_role, text) => {
      const el = { ...element(), __text:text,
        remove() { const i = bubbles.indexOf(this); if (i >= 0) bubbles.splice(i, 1); } };
      bubbles.push(el); return el;
    },
  });
  vm.runInContext(src.slice(src.indexOf('let pendingEl ='), src.indexOf('let ws = null')), context);
  vm.runInContext(src.slice(src.indexOf('function onFinal('), src.indexOf('function foldUnheard(')), context);
  const run = code => vm.runInContext(code, context);
  return { bubbles, run, context, elements };
}

test('stream, say and final share one bubble and its call usage', () => {
  const h = harness();
  h.run(`onDelta('Hello.'); onCallDone({text:'Hello.', usage:{in:100,out:5,cached:20}});
    onSay({text:'Hello.'}); onFinal({text:'Hello.', spoken:true});`);
  assert.equal(h.bubbles.length, 1);
  assert.equal(h.bubbles[0].__text, 'Hello.');
  assert.match(h.bubbles[0].__tokline.textContent, /^Context before: 100 · Tools: .* · Thinking: .* · Total: 105 · 20 cached$/);
  assert.equal(h.bubbles[0].__tokline.hidden, true, 'behind the Σ pill until asked');
  assert.equal(h.bubbles[0].__tokens.textContent, 'Σ');
});

test('the pill shows output tokens per second when the call reports its wall time', () => {
  const h = harness();
  h.run(`onCallDone({text:'Hello.', usage:{in:100,out:50,cached:0,secs:2.5}}); onFinal({text:'Hello.'});
    callEl = null; callUsage = null;
    onCallDone({text:'Again.', usage:{in:100,out:5,secs:0}}); onFinal({text:'Again.'});`);
  assert.match(h.bubbles[0].__tokline.textContent, /Total: 150 · 20 tok\/s$/);
  assert.doesNotMatch(h.bubbles[1].__tokline.textContent, /tok\/s/, 'no rate without a measured time');
});

test('separate calls keep separate usage and final does not duplicate its stream', () => {
  const h = harness();
  h.run(`onDelta('Checking.'); onCallDone({text:'Checking.',usage:{in:100,out:3}});
    onDelta('Done.'); onCallDone({text:'Done.',usage:{in:200,out:2}});
    onFinal({text:'Done.'});`);
  assert.deepEqual(h.bubbles.map(el => el.__text), ['Checking.', 'Done.']);
  assert.match(h.bubbles[0].__tokline.textContent, /Context before: 100 /);
  assert.match(h.bubbles[1].__tokline.textContent, /Context before: 200 /);
});

test('non-streamed calls and repeated words in a later turn stay distinct', () => {
  const h = harness();
  h.run(`onCallDone({text:'Hello.'}); onFinal({text:'Hello.'});
    callEl = null; callUsage = null;
    onCallDone({text:'Hello.'}); onFinal({text:'Hello.'});`);
  assert.equal(h.bubbles.length, 2);
  assert.equal(h.bubbles[1].__tokline.textContent, 'Token usage not reported');
});

test('a closing summary of already-rendered working text adds no duplicate', () => {
  const h = harness();
  h.run(`onCallDone({text:'One.'}); onCallDone({text:'Two.'});
    onCallDone({text:''}); onFinal({text:'One.\\nTwo.',rendered:true});`);
  assert.deepEqual(h.bubbles.map(el => el.__text), ['One.', 'Two.']);
});

test('context chip shows tokens rather than presenting compression budget as capacity', () => {
  const h = harness();
  h.run('let ctxLast = null; function renderContextCard() {}');
  h.run(src.slice(src.indexOf('function onContext('), src.indexOf('function renderContextCard(')));
  h.run('onContext({total:49000,budget:40000,tokenizer:true})');
  assert.equal(h.elements.get('ctx-pct').textContent, '49000');
  assert.match(h.elements.get('ctx').title, /before auto-compress/);
});

test('messages from another session are not suppressed when their text repeats', () => {
  const h = harness();
  h.run('let hear = null; function withPictures(el) { return el; }');
  const start = src.indexOf("    else if (m.t === 'chat_user') {")
    + "    else if (m.t === 'chat_user') {".length;
  const end = src.indexOf("    else if (m.t === 'say')", start);
  const body = src.slice(start, end).replace(/}\s*$/, '');
  h.run(`function receivedUser(m) { ${body} }`);
  h.run("add('user', 'yes'); receivedUser({text:'yes'}); receivedUser({text:'yes'});");
  assert.equal(h.bubbles.length, 3);
});
