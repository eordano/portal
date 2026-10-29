"""Opt-in live Portal coding trials (real LLM; isolated files and simulated audio).

Run from projects/portal: nix develop --command python3 tests/live_code.py
--host llm.example.org --out /tmp/portal-live-run. No live patches are activated. Each case gets
12 tool rounds and 4096 output tokens per call; production defaults are larger.
"""

import argparse
import ast
import asyncio
import difflib
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / 'tests'))
import fakes
import server

PROMPTS = {
    'whitespace': 'Portal sends a message when I type only spaces into the composer. Fix that. Normal text should be trimmed, while sending a capture or a file without any typed text must still work. Propose the fix in the app.',
    'tool_labels': 'The tool activity descriptions for Portal\'s built-in code tools are hard to read. Give code_read a "reading <path>" summary, code_search a summary with its queries and optional path, and patch_propose a "proposing <name>" summary. Preserve existing tool summaries. Propose the change in the app.',
    'stale_rate': 'The voice speed control is accepting extreme rates. Fix clamp_rate in server.py so inputs clamp to 0.5 through 2.0 inclusive, numeric strings still work, and non-numeric input still raises an error. Propose the fix.',
}

PROMPTS['rate'] = PROMPTS['stale_rate']

def validate(case, files, original=None):
    for name, source in files.items():
        if name.endswith('.py'):
            compile(source, name, 'exec')
        elif name.endswith(('.js', '.mjs')):
            result = subprocess.run(['node', '--check', '--input-type=module'],
                                    input=source, capture_output=True, text=True, timeout=5)
            if result.returncode:
                return {'passed':False, 'error':result.stderr[:1500]}
        elif name.endswith('.html'):
            for attrs, script in re.findall(r'<script\b([^>]*)>(.*?)</script>', source, re.S | re.I):
                if re.search(r'\bsrc\s*=', attrs):
                    continue
                result = subprocess.run(['node', '--check', '--input-type=module'],
                                        input=script, capture_output=True, text=True, timeout=5)
                if result.returncode:
                    return {'passed':False, 'error':result.stderr[:1500]}
    if case in ('rate', 'stale_rate'):
        source = files.get('server.py')
        if source is None:
            return {'passed': False, 'error': 'no server.py proposal'}
        tree = ast.parse(source)
        selected = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'clamp_rate'
                    or isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == 'RATE_RANGE' for t in n.targets)]
        env = {}
        exec(compile(ast.Module(body=selected, type_ignores=[]), '<proposed>', 'exec'), env)
        fn = env['clamp_rate']
        checks = [(v, fn(v), expected) for v, expected in
                  [(-2, .5), (0, .5), (.5, .5), (1.5, 1.5), (2, 2), (9, 2), ('1.25', 1.25)]]
        try:
            fn('nonsense')
            invalid_rejected = False
        except (ValueError, TypeError):
            invalid_rejected = True
        return {'passed': all(got == want for _, got, want in checks) and invalid_rejected,
                'cases': checks, 'invalid_rejected': invalid_rejected}
    source = files.get('static/index.html')
    if source is None:
        return {'passed': False, 'error': 'no index.html proposal'}
    name = 'send' if case == 'whitespace' else 'toolDetail'
    match = re.search(r'function ' + name + r'\([^\n]*\) \{.*?^\}', source, re.S | re.M)
    if not match:
        return {'passed': False, 'error': 'function not found'}
    if case == 'tool_labels':
        checks = r'''
const read = toolDetail('code_read', {path:'static/index.html'});
const search = toolDetail('code_search', {queries:['composer','send'],path:'static/index.html'});
const proposal = toolDetail('patch_propose', {name:'fix-composer'});
const legacy = toolDetail('read_file', {path:'a.txt'});
const noPath = toolDetail('code_search', {queries:['hello']});
const passed = read === 'reading static/index.html'
  && search.includes('composer') && search.includes('send') && search.includes('static/index.html')
  && proposal === 'proposing fix-composer' && legacy === 'reading a.txt'
  && noPath.includes('hello') && !noPath.includes('undefined');
console.log(JSON.stringify({passed,read,search,proposal,legacy,noPath}));
'''
        baseline_source = (original or {}).get('static/index.html', (REPO / 'static/index.html').read_text())
        baseline = re.search(r'function toolDetail\([^\n]*\) \{.*?^\}', baseline_source, re.S | re.M).group(0)
        names = re.findall(r"name === '([^']+)'", baseline)
        preserve = (
            "const originalToolDetail = " + baseline.replace('function toolDetail', 'function') + ";\n"
            "const oldNames = " + json.dumps(names) + ";\n"
            "const samples = [{}, {path:'a.txt',pattern:'needle',cmd:'pwd',pane:'1.2',agent:'a',prompt:'help',rate:1.25,voice:'v'}, {voice:'v'}, {rate:1.5}];\n"
            "const regressions = oldNames.flatMap(name => samples.flatMap(input => {\n"
            " const before=originalToolDetail(name,input), after=toolDetail(name,input);\n"
            " return before===after ? [] : [{name,input,before,after}]; }));\n")
        checks = checks.replace('const passed = ', 'const passed = regressions.length === 0 && ')
        checks = checks.replace('{passed,read,search,proposal,legacy,noPath}', '{passed,read,search,proposal,legacy,noPath,regressions}')
        program = match[0] + preserve + checks
    else:
        program = 'const vm=require("node:vm"); const source=' + json.dumps(match[0]) + r''';
const results = [];
for (const [value, picture, file, expected] of [['   ',false,false,null],[' hello ',false,false,'hello'],['  ',true,false,''],['  ',false,true,'[file a.txt]\ncontent']]) {
  const sent=[];
  const ctx={input:{value},shots:picture?[{src:'data:image/png;base64,x'}]:[],files:file?[{name:'a.txt',text:'content'}]:[],
    ws:{readyState:1,send:p=>sent.push(JSON.parse(p))},WebSocket:{OPEN:1},cfg:{capture:'native'},Blob,
    setAlert:()=>{},shareFrame:()=>null,attachedLabel:()=>'',brainNow:()=>false,
    stopSpeech:()=>{},hearClear:()=>{},add:()=>({}),withPictures:x=>x,
    armGenerate:()=>{},disarmGenerate:()=>{},scroll:()=>{},renderShots:()=>{},grow:()=>{},render:()=>{}};
  vm.runInNewContext(source+';send();',ctx,{timeout:1000});
  const passed = expected===null ? sent.length===0 : sent.length===1 && sent[0].text===expected;
  results.push({value,picture,file,expected,sent,passed});
}
console.log(JSON.stringify({passed:results.every(r=>r.passed),cases:results}));
'''
    proc = subprocess.run(['node', '-e', program], capture_output=True, text=True, timeout=5)
    if proc.returncode:
        return {'passed': False, 'error': proc.stderr[:1500]}
    return json.loads(proc.stdout)

async def run(args):
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=False)
    fixture = out / 'fixture'
    static = fixture / 'static'
    static.mkdir(parents=True)
    for name in server.CODE_MODULES:
        shutil.copyfile(REPO / name, fixture / name)
    for path in (REPO / 'static').rglob('*'):
        if path.is_file() and path.suffix in server.CODE_TEXT_SUFFIXES:
            target = static / path.relative_to(REPO / 'static')
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, target)
    if args.case == 'whitespace':
        path = static / 'index.html'
        old = "function send() {\n  const text = input.value.trim();"
        content = path.read_text()
        assert content.count(old) == 1
        path.write_text(content.replace(old, "function send() {\n  const text = input.value;"))
    elif args.case in ('rate', 'stale_rate'):
        path = fixture / 'server.py'
        content = path.read_text()
        old = 'return max(RATE_RANGE[0], min(RATE_RANGE[1], float(v)))'
        assert content.count(old) == 1
        path.write_text(content.replace(old, 'return float(v)'))
    baseline = validate(args.case, {name: (fixture / name).read_text()
                                   for name in ('server.py', 'static/index.html')})
    assert not baseline['passed'], 'The fixture must fail the task checks before the LLM edits it'
    requests, frames = [], []
    real_sse = server._post_sse
    started = time.monotonic()

    def measured_sse(host, path, payload, headers):
        payload = dict(payload, stream_options={'include_usage': True})
        entry = {'round': len(requests) + 1, 'started_s': time.monotonic() - started,
                 'request_chars': len(json.dumps(payload)), 'payload': payload}
        requests.append(entry)
        first = None
        chunks = []
        try:
            for chunk in real_sse(host, path, payload, headers):
                chunks.append(chunk)
                if first is None:
                    first = time.monotonic()
                    entry['first_chunk_s'] = first - started - entry['started_s']
                if chunk.get('model'):
                    entry['model'] = chunk['model']
                if chunk.get('usage'):
                    entry['usage'] = chunk['usage']
                for choice in chunk.get('choices') or []:
                    if choice.get('finish_reason'):
                        entry['finish_reason'] = choice['finish_reason']
                yield chunk
        finally:
            entry['duration_s'] = time.monotonic() - started - entry['started_s']
            (out / f'round-{entry["round"]}-sse.json').write_text(json.dumps(chunks, indent=2))
            (out / 'requests.json').write_text(json.dumps(requests, indent=2))
            print(json.dumps({'event': 'round', **{k:v for k,v in entry.items() if k != 'payload'}}), flush=True)

    old_put = server.patch_put
    injected = False
    def maybe_stale(msg, by):
        nonlocal injected
        if (args.case == 'stale_rate' and not injected and by == 'agent'
                and (msg.get('path') or isinstance(msg.get('line_edits'), list) and msg['line_edits'])):
            path = fixture / 'server.py'
            path.write_text(path.read_text() + '\n# Concurrent edit during the live harness trial.\n')
            injected = True
            print(json.dumps({'event':'concurrent_edit_injected'}), flush=True)
        return old_put(msg, by)

    fakes.reset_rooms()
    env = dict(DATA_DIR=str(out / 'data'), CODE_TOKEN='local-evaluation', STATIC_DIR=static,
               PRISTINE_DIR=fixture, OVERLAY=None, TRAJECTORY=None,
               AGENT_API='openai', AGENT_HOST=args.host, AGENT_MODEL=args.model,
               AGENT_KEY='', AGENT_STREAM=True, META_ON=True, META_STEPS=12,
               AGENT_MAX_TOKENS=4096, AGENT_THINK=False, TOKENCOUNT='', FETCH_PROXY='',
               KAGI_KEY='', SPEAK_MIN_CHARS=10,
               SPEACHES_HOSTS=frozenset({args.host} if args.speaches else ()))
    with mock.patch.multiple(server, **env), mock.patch.object(server, '_post_sse', measured_sse), \
         mock.patch.object(server, 'patch_put', maybe_stale):
        async with fakes.FakeSpeaches() as speaches, fakes.PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                room = 'live-' + args.case
                chat = await fakes.open_chat(portal, room)
                audio = await portal.connect('audio', room)
                await speaches.take_type('session.update')
                print(json.dumps({'event':'start','case':args.case,'model':args.model,'prompt':PROMPTS[args.case]}), flush=True)
                await chat.send(json.dumps({'t':'chat','text':PROMPTS[args.case]}))
                deadline = time.monotonic() + 480
                while True:
                    frame = await fakes.recv_json(chat, timeout=max(1, deadline - time.monotonic()))
                    frame['elapsed_s'] = time.monotonic() - started
                    frames.append(frame)
                    if frame.get('t') in ('tool_result','say','chat_retry','chat_err','chat_final'):
                        print(json.dumps({k:v for k,v in frame.items() if k not in ('context','text')} |
                                         {'text':str(frame.get('text',''))[:300]}), flush=True)
                    if frame.get('t') in ('chat_final','chat_err'):
                        break
                history = server.ROOMS[room].history
                await chat.close()
                await audio.close()
        patches = server.all_patches()
        files = {}
        for patch in patches:
            for name, item in patch.get('files', {}).items():
                files[name] = item['text']
                proposed = out / 'proposed' / name
                proposed.parent.mkdir(parents=True, exist_ok=True)
                proposed.write_text(item['text'])
        diff = ''.join(''.join(difflib.unified_diff((fixture / name).read_text().splitlines(True),
                       text.splitlines(True), fromfile=name, tofile=name + ' (proposed)'))
                       for name, text in files.items())
        (out / 'proposal.diff').write_text(diff)
        try:
            validation = validate(args.case, files, {name: (fixture / name).read_text()
                                                     for name in ('server.py', 'static/index.html')})
            if args.case == 'stale_rate' and not injected:
                validation = {'passed':False, 'error':'concurrent edit was not exercised'}
            if injected:
                validation['concurrent_edit_preserved'] = 'Concurrent edit during the live harness trial.' in files.get('server.py','')
                validation['passed'] &= validation['concurrent_edit_preserved']
        except Exception as exc:
            validation = {'passed':False,'error':str(exc)}
    calls = [tc for m in history if m.get('role') == 'assistant' for tc in m.get('tool_calls', [])]
    results = [f for f in frames if f.get('t') == 'tool_result']
    report = {'case': args.case, 'model_requested': args.model, 'baseline': baseline,
              'models_returned': sorted({r['model'] for r in requests if r.get('model')}),
              'elapsed_s': time.monotonic()-started, 'rounds':len(requests),
              'calls': [{'name':t['function']['name'],'input':json.loads(t['function']['arguments'])} for t in calls],
              'tool_errors': [r for r in results if not r['ok']],
              'source_chars':sum(r['bytes'] for r in results if r['name'] in ('code_read','code_search')),
              'usage': {k:sum(r.get('usage',{}).get(k,0) for r in requests)
                        for k in ('prompt_tokens','completion_tokens')},
              'injected_stale_revision':injected, 'validation':validation,
              'patches':[{k:p[k] for k in ('name','enabled','title')} for p in patches],
              'final':frames[-1], 'first_tool_s':next((f['elapsed_s'] for f in results),None)}
    (out / 'history.json').write_text(json.dumps(history, indent=2))
    (out / 'frames.json').write_text(json.dumps(frames, indent=2))
    (out / 'report.json').write_text(json.dumps(report, indent=2))
    print(json.dumps({'event':'complete',**report}), flush=True)
    return report

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--case', choices=PROMPTS, help='omit to run all four cases')
    parser.add_argument('--host', required=True, help='OpenAI-compatible agent host')
    parser.add_argument('--speaches', action='store_true',
                        help='the host is a speaches-plus gateway (PORTAL_SPEACHES_HOSTS profile)')
    parser.add_argument('--model', default='llm-default')
    parser.add_argument('--out', required=True, help='new directory for fixtures and traces')
    args = parser.parse_args()
    if args.case:
        return 0 if asyncio.run(run(args))['validation']['passed'] else 1
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=False)
    reports = []
    for case in ('whitespace', 'tool_labels', 'rate', 'stale_rate'):
        with (out / (case + '.log')).open('w') as log:
            proc = subprocess.run([sys.executable, str(Path(__file__).resolve()),
                                   '--case', case, '--model', args.model, '--host', args.host,
                                   *(['--speaches'] if args.speaches else []),
                                   '--out', str(out / case)], stdout=log, stderr=subprocess.STDOUT)
        path = out / case / 'report.json'
        report = json.loads(path.read_text()) if path.exists() else {
            'case':case, 'validation':{'passed':False}, 'error':f'runner exit {proc.returncode}'}
        reports.append(report)
        print(json.dumps({k:report.get(k) for k in
              ('case', 'elapsed_s', 'rounds', 'validation', 'tool_errors', 'source_chars')}), flush=True)
    (out / 'summary.json').write_text(json.dumps(reports, indent=2))
    return 0 if all(r['validation']['passed'] for r in reports) else 1


if __name__ == '__main__':
    raise SystemExit(main())
