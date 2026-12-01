// Split from config.ts by hand extraction (wave).
import * as fs from 'fs';
/** Mockable filesystem seam (ESM-safe) for config I/O paths. */
export const fsHooks = {
  existsSync: fs.existsSync as typeof fs.existsSync,
  readFileSync: fs.readFileSync as typeof fs.readFileSync,
  writeFileSync: fs.writeFileSync as typeof fs.writeFileSync,
  renameSync: fs.renameSync as typeof fs.renameSync,
  unlinkSync: fs.unlinkSync as typeof fs.unlinkSync,
  mkdirSync: fs.mkdirSync as typeof fs.mkdirSync,
  watch: fs.watch as typeof fs.watch,
  readdirSync: fs.readdirSync as typeof fs.readdirSync,
  lstatSync: fs.lstatSync as typeof fs.lstatSync,
  readlinkSync: fs.readlinkSync as typeof fs.readlinkSync,
  statSync: fs.statSync as typeof fs.statSync,
  chmodSync: fs.chmodSync as typeof fs.chmodSync,
};
export const jsonHooks = { parse: JSON.parse as (text: string) => unknown };
