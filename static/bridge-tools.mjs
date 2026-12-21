export const LIMITS = {
  MAX_READ: 256 * 1024,
  MAX_BYTES_READ: 4 * 1024 * 1024,
  MAX_WRITE: 256 * 1024,
  MAX_GREP_HITS: 100,
  MAX_GREP_FILES: 2000,
  MAX_GREP_BYTES: 32 * 1024 * 1024,
  MAX_LIST: 500,
  MAX_DEPTH: 12,
  MAX_GREP_LINE: 4096,
  MAX_GREP_MS: 10000,
  MAX_CMD_OUT: 100 * 1024,
  SKIP_DIRS: ['.git', 'node_modules', '__pycache__', '.venv'],
};

export const DESCRIPTORS = {
  list_dir: {
    description: 'List one directory, not recursively: the files and directories at a path relative to the connected project root. Entries are sorted, directories marked with a trailing slash.',
    input_schema: {
      type: 'object',
      properties: { path: { type: 'string', description: 'Directory to list; defaults to the root.' } },
      required: [],
    },
  },
  read_file: {
    description: 'Read a text file (up to 256KB, longer files come back truncated with their real size). Path is relative to the project root.',
    input_schema: {
      type: 'object',
      properties: { path: { type: 'string' } },
      required: ['path'],
    },
  },
  read_bytes: {
    description: 'Read a file as raw bytes, for images and other binary content read_file would mangle. Returns a JSON document {"b64", "mime", "size"} with the whole file base64-encoded. Files over 4MB are refused with their size rather than truncated, since a partial image decodes to nothing.',
    input_schema: {
      type: 'object',
      properties: { path: { type: 'string' } },
      required: ['path'],
    },
  },
  grep: {
    description: 'Search file contents recursively from a path with a case-sensitive JavaScript regular expression. Returns up to 100 matching lines as path:line:text, skipping .git, node_modules, __pycache__ and .venv. Run this before reporting that something is not in the project.',
    input_schema: {
      type: 'object',
      properties: {
        pattern: { type: 'string', description: 'Regular expression to search for.' },
        path: { type: 'string', description: 'File or directory to search; defaults to the root.' },
      },
      required: ['pattern'],
    },
  },
  write_file: {
    description: 'Create or overwrite one file with the given text (up to 256KB); missing parent directories are created. Path is relative to the project root.',
    input_schema: {
      type: 'object',
      properties: {
        path: { type: 'string' },
        content: { type: 'string', description: 'The complete new file contents.' },
      },
      required: ['path', 'content'],
    },
  },
  edit_file: {
    description: 'Replace one exact occurrence of old with new in a text file. old must match exactly once; zero or several matches is an error reporting the count, so include enough surrounding text to pin the spot.',
    input_schema: {
      type: 'object',
      properties: {
        path: { type: 'string' },
        old: { type: 'string', description: 'Exact text to replace, unique in the file.' },
        new: { type: 'string', description: 'Replacement text.' },
      },
      required: ['path', 'old', 'new'],
    },
  },
  sh_run: {
    description: 'Run one non-interactive shell command on the bridge host with /bin/sh -c. Output (stdout and stderr interleaved) is capped at 100KB and the exit code is appended; a non-zero exit comes back as an error carrying the same output. Calls go through the bridge-side permission policy: one the human does not approve within 60s fails.',
    input_schema: {
      type: 'object',
      properties: {
        cmd: { type: 'string', description: 'The shell command line to run.' },
        timeout_s: { type: 'number', description: 'Seconds before the command is killed; default 60, max 600.' },
      },
      required: ['cmd'],
    },
  },
  tmux_list: {
    description: 'List the tmux panes on the bridge host, one per line: id (session:window.pane), current command and where it is. Use the id with tmux_read, tmux_run, tmux_wait and tmux_send.',
    input_schema: { type: 'object', properties: {}, required: [] },
  },
  tmux_read: {
    description: 'Read the tail of a tmux pane: the last visible lines of its screen, blank lines dropped. pane is an id from tmux_list, like 0:1.2.',
    input_schema: {
      type: 'object',
      properties: {
        pane: { type: 'string', description: 'Pane id from tmux_list.' },
        lines: { type: 'number', description: 'How many lines of tail to return; default 40.' },
      },
      required: ['pane'],
    },
  },
  tmux_run: {
    description: 'Run a command in a tmux pane and wait for it to finish: a unique completion marker is appended to the command, the call polls the pane until the marker prints, then returns the pane tail with the marker lines removed. Failure of the command is reported as an error with the same tail; only success or failure is visible, not the numeric exit code. Works whatever shell the pane runs (bash, zsh, fish).',
    input_schema: {
      type: 'object',
      properties: {
        pane: { type: 'string', description: 'Pane id from tmux_list.' },
        cmd: { type: 'string', description: 'Command line to type into the pane.' },
        timeout_s: { type: 'number', description: 'Seconds to wait for completion; default 300, max 600.' },
      },
      required: ['pane', 'cmd'],
    },
  },
  tmux_wait: {
    description: 'Wait until a pattern appears on a tmux pane screen, then return the pane tail. For a command already started with tmux_send, or a long job whose completion prints a known line. The pane echoes what was typed, so pick a marker that is not in the command itself. Times out as an error with the tail so far.',
    input_schema: {
      type: 'object',
      properties: {
        pane: { type: 'string', description: 'Pane id from tmux_list.' },
        marker: { type: 'string', description: 'Extended regular expression to wait for on the screen.' },
        timeout_s: { type: 'number', description: 'Seconds to wait; default 300, max 600.' },
        lines: { type: 'number', description: 'How many lines of tail to return; default 20.' },
      },
      required: ['pane', 'marker'],
    },
  },
  tmux_send: {
    description: 'Send raw keys to a tmux pane for interactive moments (answering a prompt, a pager, ctrl-c). The string is passed to tmux send-keys as one argument: a key name like Enter or C-c is sent as that key, anything else as literal text. Nothing is awaited; follow up with tmux_read to see the effect.',
    input_schema: {
      type: 'object',
      properties: {
        pane: { type: 'string', description: 'Pane id from tmux_list.' },
        keys: { type: 'string', description: 'One send-keys argument: a key name (Enter, C-c, Up) or literal text.' },
      },
      required: ['pane', 'keys'],
    },
  },
  agy_list: {
    description: 'List the panes on the bridge host that are running Antigravity (agy), one per line: pane id, state (idle, busy, or prompt -- blocked on its own permission dialog), working directory and the pane process. Panes are classified by what is on their screen, so a session reached over ssh or running in a sandbox is found too. Use the id with agy_ask.',
    input_schema: { type: 'object', properties: {}, required: [] },
  },
  agy_ask: {
    description: 'Send a prompt to another Antigravity (agy) session running in a tmux pane and wait for its answer. The pane must be idle; a busy or dialog-blocked one is refused rather than typed into. The reply is what appeared on the pane screen after the prompt.',
    input_schema: {
      type: 'object',
      properties: {
        pane: { type: 'string', description: 'Pane id from agy_list.' },
        prompt: { type: 'string', description: 'The prompt to send; may span several lines.' },
        timeout_s: { type: 'number', description: 'Seconds to wait for the answer; default 300, max 600.' },
      },
      required: ['pane', 'prompt'],
    },
  },
  claude_list: {
    description: 'List the panes on the bridge host that are running Claude Code, one per line: pane id, state (idle, busy, or prompt -- blocked on its own permission dialog), working directory and the pane process. Panes are classified by what is on their screen, so a session reached over ssh or running in a sandbox is found too. Use the id with claude_ask.',
    input_schema: { type: 'object', properties: {}, required: [] },
  },
  claude_ask: {
    description: 'Send a prompt to another Claude Code session running in a tmux pane and wait for its answer. The pane must be idle; a busy or dialog-blocked one is refused rather than typed into. The reply is what appeared on the pane screen after the prompt -- Claude Code draws on the alternate screen, so there is no scrollback and an answer longer than the pane is tall is reported as scrolled away rather than truncated silently.',
    input_schema: {
      type: 'object',
      properties: {
        pane: { type: 'string', description: 'Pane id from claude_list.' },
        prompt: { type: 'string', description: 'The prompt to send; may span several lines.' },
        timeout_s: { type: 'number', description: 'Seconds to wait for the answer; default 300, max 600.' },
      },
      required: ['pane', 'prompt'],
    },
  },
  codex_list: {
    description: 'List the panes on the bridge host that are running Codex, one per line: pane id, state (idle, busy, or prompt -- blocked on its own permission dialog), working directory and the pane process. Panes are classified by what is on their screen, so a session reached over ssh or running in a sandbox is found too. Use the id with codex_ask.',
    input_schema: { type: 'object', properties: {}, required: [] },
  },
  codex_ask: {
    description: 'Send a prompt to another Codex session running in a tmux pane and wait for its answer. The pane must be idle; a busy or dialog-blocked one is refused rather than typed into. The reply is what appeared on the pane screen after the prompt -- Only the visible screen is returned; output that scrolled away is unavailable. Existing drafts, busy sessions, and approval dialogs are refused.',
    input_schema: {
      type: 'object',
      properties: {
        pane: { type: 'string', description: 'Pane id from codex_list.' },
        prompt: { type: 'string', description: 'The prompt to send; may span several lines.' },
        timeout_s: { type: 'number', description: 'Seconds to wait for the answer; default 300, max 600.' },
      },
      required: ['pane', 'prompt'],
    },
  },
  agent_run: {
    description: 'Run a named coding agent configured on the bridge side (see the bridge --agents file) with a prompt, non-interactively, and return its captured output capped at 100KB. A non-zero exit comes back as an error with the same output.',
    input_schema: {
      type: 'object',
      properties: {
        agent: { type: 'string', description: 'Agent name as configured on the bridge.' },
        prompt: { type: 'string', description: 'The prompt handed to the agent as one argument.' },
        timeout_s: { type: 'number', description: 'Seconds before the agent is killed; default 300, max 600.' },
      },
      required: ['agent', 'prompt'],
    },
  },
};

export function hello(root, runners) {
  const own = Object.entries(runners)
    .filter(([name, r]) => !DESCRIPTORS[name] && r && r.descriptor)
    .map(([, r]) => r.descriptor);
  return Object.keys(DESCRIPTORS)
    .filter((name) => runners[name])
    .map((name) => ({
      name,
      description: DESCRIPTORS[name].description,
      input_schema: DESCRIPTORS[name].input_schema,
    }))
    .concat(own);
}

export function listing(names) {
  return names.slice(0, LIMITS.MAX_LIST).sort().join('\n') || '(empty)';
}

export function truncated(text, size) {
  return size > LIMITS.MAX_READ
    ? `${text}\n...(truncated, ${size} bytes total)`
    : text;
}

export const BYTES_MIME = {
  '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg',
  '.gif': 'image/gif', '.webp': 'image/webp', '.wav': 'audio/wav',
};

export function bytesCap(size, p) {
  if (size > LIMITS.MAX_BYTES_READ) {
    throw new Error(`${p} is ${size} bytes; the binary read cap is ${LIMITS.MAX_BYTES_READ}`);
  }
  return size;
}

export function bytesPayload(buf, ext) {
  return JSON.stringify({
    b64: buf.toString('base64'),
    mime: BYTES_MIME[ext] || 'application/octet-stream',
    size: buf.length,
  });
}

export function grepCap(files, bytes, elapsedMs = 0) {
  if (files >= LIMITS.MAX_GREP_FILES) return `${LIMITS.MAX_GREP_FILES} files`;
  if (bytes >= LIMITS.MAX_GREP_BYTES) return `${LIMITS.MAX_GREP_BYTES >> 20}MB`;
  if (elapsedMs >= LIMITS.MAX_GREP_MS) return `${LIMITS.MAX_GREP_MS / 1000}s`;
  return '';
}

export function writeCap(bytes) {
  if (bytes > LIMITS.MAX_WRITE) {
    throw new Error(`content is ${bytes} bytes; the write cap is ${LIMITS.MAX_WRITE}`);
  }
  return bytes;
}

export function editApply(text, old, next) {
  if (!old) throw new Error('old must not be empty');
  const count = text.split(old).length - 1;
  if (count !== 1) {
    throw new Error(`old matches ${count} times in the file; it must match exactly once`);
  }
  return text.split(old).join(next);
}

export function cmdCap(text) {
  return text.length > LIMITS.MAX_CMD_OUT
    ? text.slice(0, LIMITS.MAX_CMD_OUT) + `\n...(truncated, ${text.length} bytes total)`
    : text;
}

export function grepResult(hits, capped) {
  const note = capped
    ? `\n...(stopped after ${capped}; narrow the path or the pattern)`
    : '';
  return (hits.join('\n') || '(no matches)') + note;
}
