"""Synthetic tool-routing records for portal, written by the fleet's own LLM.

For each tool in the catalog (and for "none") the model writes utterances a
user might say to portal's voice assistant whose right first move is that
tool. A second, blind pass asks the model to pick the tool for each utterance
from the full list; only agreements are kept, which drops the ambiguous ones.
Every record offers a realistic room: the meta and memory tools always, each
other lane with some probability, and always the lane holding the label."""

import argparse
import concurrent.futures
import hashlib
import json
import random
import re
import time
import urllib.error
import urllib.request

from extract import INSTRUCTIONS, NONE, NONE_DESC

GROUPS = {
    "meta": ["now", "set_reminder", "tune_voice", "set_turn_detection", "hold", "resume", "chime", "ocr"],
    "memory": ["remember", "recall", "compact"],
    "files": ["list_dir", "read_file", "read_bytes", "grep", "write_file", "edit_file"],
    "tmux": ["tmux_list", "tmux_read", "tmux_run", "tmux_send", "tmux_wait"],
    "agents": ["claude_ask", "claude_list", "codex_ask", "codex_list", "agent_run", "spawn_agents"],
    "code": ["code_search", "code_read", "patch_propose", "patch_list"],
    "web": ["web_search", "fetch_url"],
}
ALWAYS = ("meta", "memory")
EXTRA = {"web_search": "Search the public web", "fetch_url": "Fetch one public http(s) page and return its text"}

STYLE = (
    "They are spoken, then transcribed: vary length from 2 to 40 words, formality, "
    "and phrasing; some lowercase without punctuation, a few with filler words or "
    "self-corrections; about one in six in Portuguese and one in twelve in Spanish. "
    "About a third are follow-ups: give them 1-2 short lines of earlier conversation "
    "in \"earlier\" (\"User: ...\" / \"Assistant: ...\" / \"Assistant used: <tool>\"), "
    "and write the message so it only makes sense with that context.")


def chat(host, model, prompt, max_tokens=8000, temperature=0.9, attempts=8):
    body = json.dumps({"model": model, "temperature": temperature, "max_tokens": max_tokens,
                       "messages": [{"role": "user", "content": prompt}]}).encode()
    for n in range(attempts):
        req = urllib.request.Request(host + "/v1/chat/completions", body, {"content-type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=900) as r:
                return json.load(r)["choices"][0]["message"].get("content") or ""
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as e:
            if n + 1 == attempts or getattr(e, "code", 503) not in (429, 500, 502, 503, 504):
                raise
            time.sleep(min(120, 5 * 2 ** n))


def json_block(text):
    m = re.search(r"\[.*\]", text, re.S)
    return json.loads(m.group(0)) if m else []


def tool_list(catalog):
    return "\n".join(f"- {k}: {v or ''}" for k, v in catalog.items())


def write_prompt(catalog, tool, n):
    if tool == NONE:
        goal = ("the assistant should call NO tool and just answer from its own knowledge or "
                "the conversation: small talk, thanks, goodbyes, opinions, general knowledge, "
                "explanations, jokes, follow-ups about its previous answer. Include hard cases "
                "that mention files, terminals, time, agents or the web as topics but need no "
                "action (\"what does tmux do?\", \"is it better to use grep or ripgrep?\").")
    else:
        goal = (f"the right FIRST tool call is `{tool}` ({catalog[tool]}) and not any other "
                f"tool in the list. Make them concrete and varied in subject.")
    return (f"A voice assistant on the user's computer has these tools:\n{tool_list(catalog)}\n\n"
            f"Write {n} different things the user might say where {goal} {STYLE}\n\n"
            "Answer with only a JSON array of objects: "
            "[{\"earlier\": [\"User: ...\", \"Assistant: ...\"], \"message\": \"...\"}]; "
            "\"earlier\" is [] for standalone messages.")


def judge_prompt(catalog, items):
    lines = []
    for n, (earlier, message) in enumerate(items, 1):
        ctx = (" [earlier: " + " | ".join(earlier) + "]") if earlier else ""
        lines.append(f"{n}.{ctx} {message}")
    return (f"A voice assistant has these tools:\n- {NONE}: {NONE_DESC}\n{tool_list(catalog)}\n\n"
            "For each numbered user message below (with any earlier conversation in brackets), "
            "decide which ONE tool the assistant should call first, or none.\n\n"
            + "\n".join(lines) + "\n\nAnswer with only a JSON array of tool names, one per message, in order.")


def state_of(earlier, message):
    return (("Earlier:\n" + "\n".join(earlier) + "\n\n") if earlier else "") + "Latest user message: " + message


def offered(catalog, label, rng):
    group = next((g for g, ts in GROUPS.items() if label in ts), None)
    keep = [g for g in GROUPS if g in ALWAYS or g == group or rng.random() < 0.6]
    return {k: catalog[k] for g in keep for k in GROUPS[g] if k in catalog}


def cached(path, key, fn):
    try:
        with open(path) as f:
            for line in f:
                r = json.loads(line)
                if r["key"] == key:
                    return r["value"]
    except FileNotFoundError:
        pass
    value = fn()
    with open(path, "a") as f:
        f.write(json.dumps({"key": key, "value": value}, ensure_ascii=False) + "\n")
    return value


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog", default="catalog.json")
    ap.add_argument("--host", required=True, help="OpenAI-compatible base URL")
    ap.add_argument("--model", required=True)
    ap.add_argument("--per_tool", type=int, default=60)
    ap.add_argument("--none", type=int, default=300)
    ap.add_argument("--batch", type=int, default=20)
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--cache", default="synth-cache.jsonl")
    ap.add_argument("--candidates", nargs="*", help="jsonl of {tool, earlier, message} written elsewhere; skips generation")
    ap.add_argument("--no_judge", action="store_true")
    ap.add_argument("--out", default="synth.jsonl")
    a = ap.parse_args()
    catalog = {k: v for k, v in json.load(open(a.catalog)).items() if k not in ("say", "end_turn")}
    catalog.update({k: v for k, v in EXTRA.items() if k not in catalog})
    catalog = {k: catalog[k] for g in GROUPS.values() for k in g if k in catalog}
    jobs = [(t, i) for t in catalog for i in range(-(-a.per_tool // a.batch))]
    jobs += [(NONE, i) for i in range(-(-a.none // a.batch))]
    pool = concurrent.futures.ThreadPoolExecutor(a.workers)

    def gen(job):
        tool, i = job
        try:
            return tool, cached(a.cache, f"gen/{tool}/{i}/{a.batch}", lambda: json_block(
                chat(a.host, a.model, write_prompt(catalog, tool, a.batch))))
        except Exception as e:
            print("gen", tool, e, flush=True)
            return tool, []
    cands = []
    if a.candidates:
        jobs = []
        for p in a.candidates:
            for line in open(p):
                it = json.loads(line)
                if it.get("tool") in catalog or it.get("tool") == NONE:
                    cands.append((it["tool"], [str(x) for x in it.get("earlier") or []][:3],
                                  str(it.get("message", "")).strip()))
        cands = [c for c in cands if c[2]]
    for tool, items in pool.map(gen, jobs):
        for it in items:
            if isinstance(it, dict) and isinstance(it.get("message"), str) and it["message"].strip():
                earlier = [str(x) for x in it.get("earlier") or []][:3]
                cands.append((tool, earlier, it["message"].strip()))
    cands = list({(t, tuple(e), m): (t, e, m) for t, e, m in cands}.values())
    random.Random(a.seed).shuffle(cands)
    print(len(cands), "candidates", flush=True)

    def judge(chunk):
        if a.no_judge:
            return [(c, c[0]) for c in chunk]
        items = [(e, m) for _, e, m in chunk]
        key = "judge/" + hashlib.sha256(json.dumps(items).encode()).hexdigest()[:16]
        try:
            names = cached(a.cache, key, lambda: json_block(
                chat(a.host, a.model, judge_prompt(catalog, items), 8000, 0.0)))
        except Exception as e:
            print("judge", e, flush=True)
            names = []
        if len(names) != len(chunk):
            return [(c, None) for c in chunk]
        return [(c, str(n).strip().lower()) for c, n in zip(chunk, names)]
    chunks = [cands[i:i + a.batch] for i in range(0, len(cands), a.batch)]
    rng = random.Random(a.seed)
    kept, dropped = [], {}
    for verdicts in pool.map(judge, chunks):
        for (tool, earlier, message), verdict in verdicts:
            if verdict != tool:
                dropped[tool] = dropped.get(tool, 0) + 1
                continue
            kept.append({"state": state_of(earlier, message), "conv": "synth", "source": "synth",
                         "questions": {"tool": {"type": "choice", "instructions": INSTRUCTIONS,
                                                "criteria": {NONE: NONE_DESC, **offered(catalog, tool, rng)},
                                                "label": tool}}})
    with open(a.out, "w") as o:
        for r in kept:
            o.write(json.dumps(r, ensure_ascii=False) + "\n")
    from collections import Counter
    print(len(kept), "kept", dict(Counter(r["questions"]["tool"]["label"] for r in kept)))
    print("dropped by judge", dropped)


if __name__ == "__main__":
    main()
