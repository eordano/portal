import fs from 'node:fs';
import path from 'node:path';

function lexists(p) {
  try {
    fs.lstatSync(p);
    return true;
  } catch {
    return false;
  }
}

const MAX_LINK_HOPS = 8;

export function makeConfine(root) {
  return function confine(p) {
    let abs = path.resolve(root, p || '.');
    for (let hop = 0; ; hop++) {
      if (hop > MAX_LINK_HOPS) throw new Error(`too many symlinks: ${p}`);
      let probe = abs;
      while (!lexists(probe)) probe = path.dirname(probe);
      const dangling = !fs.existsSync(probe);
      const head = dangling
        ? path.resolve(path.dirname(probe), fs.readlinkSync(probe))
        : fs.realpathSync(probe);
      const real = head + abs.slice(probe.length);
      if (real !== root && !real.startsWith(root + path.sep)) {
        throw new Error(`path escapes --root: ${p}`);
      }
      if (!dangling) return real;
      abs = real;
    }
  };
}
