"""Portal trajectories -> Kev tool-routing records.

Reads the speaches trajectory jsonl files (full rendered prompt + completion
per chat call) and keeps the calls portal stamped with x-trajectory-tag. Each
user message becomes one decision: the first capability tool the assistant
called before the next user message, or "none" when it only spoke (say,
end_turn, plain text). Records overlap -- every call re-sends the whole
conversation -- so decisions are deduplicated on their state; the latest
label wins. Conversations are grouped by their first user message, so a
split never puts one conversation on both sides."""

import argparse
import glob
import hashlib
import json
import os
import re

PLUMBING = {"say", "end_turn"}
FILE_TOOLS = {"list_dir", "read_file", "read_bytes", "grep", "write_file", "edit_file"}
NONE = "none"
NONE_DESC = "No tool: answer or chat directly from what is already known."
INSTRUCTIONS = ("A voice assistant just heard the user's latest message. "
                "Which tool should it call first to handle it? Choose none "
                "if it should just answer.")
MSG = re.compile(r"<(system|user|assistant|tool_response)>(.*?)(?:</\1>|(?=<(?:system|user|assistant|tool_response)>)|\Z)", re.S)
CALL = re.compile(r"<tool_call>\s*([A-Za-z_][\w.-]*)")
THINK = re.compile(r"<think>.*?</think>", re.S)
PREV_TURNS = 2
USER_CHARS = 700
PREV_CHARS = 220
DESC_CHARS = 90

def tools_of(system):
    m = re.search(r"<available_tools>(.*?)</available_tools>", system, re.S)
    if not m:
        return None
    out = {}
    for line in m.group(1).splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            fn = json.loads(line)["function"]
        except (ValueError, KeyError):
            continue
        desc = re.split(r"(?<=[.:;])\s", fn.get("description", "").strip(), maxsplit=1)[0]
        out[fn["name"]] = desc[:DESC_CHARS].rstrip(" .") or None
    return out

def spoken(assistant):
    """What the user got from one assistant message: its text and the text
    args of say/end_turn, without thinking or other calls."""
    body = THINK.sub("", assistant)
    parts = [re.split(r"<tool_call>", body, maxsplit=1)[0].strip()]
    for name, args in re.findall(r"<tool_call>\s*(say|end_turn)(.*?)(?:</tool_call>|\Z)", body, re.S):
        parts += re.findall(r"<arg_value>(.*?)</arg_value>", args, re.S)
    return " ".join(p.strip() for p in parts if p.strip())

def clip(s, n):
    s = " ".join(s.split())
    return s if len(s) <= n else s[:n - 1] + "…"

def decisions(rec):
    text = rec["prompt"] + rec["completion"]
    msgs = [(m.group(1), m.group(2)) for m in MSG.finditer(text)]
    system = next((b for r, b in msgs if r == "system"), "")
    tools = tools_of(system)
    if not tools:
        return
    options = {k: v for k, v in tools.items() if k not in PLUMBING}
    users = [i for i, (r, _) in enumerate(msgs) if r == "user"]
    if not users:
        return
    conv = hashlib.sha256((system[:400] + msgs[users[0]][1]).encode()).hexdigest()[:16]
    for n, i in enumerate(users):
        end = users[n + 1] if n + 1 < len(users) else len(msgs)
        after = msgs[i + 1:end]
        if not any(r == "assistant" for r, _ in after):
            continue
        called = [c for r, b in after if r == "assistant" for c in CALL.findall(THINK.sub("", b))]
        label = next((c for c in called if c not in PLUMBING), None)
        if label is None:
            finished = "end_turn" in called or any(spoken(b) for r, b in after if r == "assistant")
            if not finished or n + 1 == len(users) and not rec["completion"].strip():
                continue
            label = NONE
        if label != NONE and label not in options:
            continue
        history = []
        for r, b in msgs[:i]:
            if r == "user":
                history.append("User: " + clip(b, PREV_CHARS))
            elif r == "assistant":
                s = spoken(b)
                calls = [c for c in CALL.findall(THINK.sub("", b)) if c not in PLUMBING]
                if calls:
                    history.append("Assistant used: " + ", ".join(calls))
                if s:
                    history.append("Assistant: " + clip(s, PREV_CHARS))
        recent = []
        seen_users = 0
        for h in reversed(history):
            recent.append(h)
            seen_users += h.startswith("User: ")
            if seen_users >= PREV_TURNS:
                break
        state = ("Earlier:\n" + "\n".join(reversed(recent)) + "\n\n" if recent else "") \
            + "Latest user message: " + clip(msgs[i][1], USER_CHARS)
        yield {"state": state, "conv": conv, "ts": rec["ts"], "forced": bool(FILE_TOOLS & set(options)),
               "questions": {"tool": {
                   "type": "choice", "instructions": INSTRUCTIONS,
                   "criteria": {NONE: NONE_DESC, **options}, "label": label}}}

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="/var/lib/speaches/trajectories")
    ap.add_argument("--out", required=True)
    ap.add_argument("--catalog", help="also write every offered tool's short description here")
    a = ap.parse_args()
    best, catalog = {}, {}
    for f in sorted(glob.glob(os.path.join(a.dir, "trajectories-*.jsonl"))):
        for line in open(f, encoding="utf-8", errors="replace"):
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if not rec.get("tag") or rec.get("endpoint") != "chat":
                continue
            if a.catalog:
                m = MSG.search(rec["prompt"])
                if m and m.group(1) == "system":
                    catalog.update(tools_of(m.group(2)) or {})
            for d in decisions(rec):
                best[hashlib.sha256(d["state"].encode()).hexdigest()] = d
    with open(a.out, "w") as o:
        for d in sorted(best.values(), key=lambda d: d["ts"]):
            o.write(json.dumps(d, ensure_ascii=False) + "\n")
    if a.catalog:
        with open(a.catalog, "w") as o:
            json.dump(catalog, o, indent=1)
    from collections import Counter
    c = Counter(d["questions"]["tool"]["label"] for d in best.values())
    print(len(best), "decisions,", len({d["conv"] for d in best.values()}), "conversations")
    print(dict(c.most_common()))

if __name__ == "__main__":
    main()
