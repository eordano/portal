import fs from 'node:fs';
import path from 'node:path';

// A path exists for confinement's purpose if lstat can see it: existsSync
// follows the link and answers false for a broken one, and realpathSync has
// the same blind spot -- which is how a write could leave --root through a
// dangling symlink that writeFileSync would happily follow and create. So a
// dangling link is read by hand and its destination re-checked from the top.
function lexists(p) {
  try {
    fs.lstatSync(p);
    return true;
  } catch {
    return false;
  }
}

const MAX_LINK_HOPS = 8;

// Every path a bridge tool touches goes through this: resolved against the
// deepest ancestor that really exists, then required to land under root.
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
