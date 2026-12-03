import { execFileSync } from 'node:child_process';
import { copyFileSync, mkdirSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const dist = resolve(root, 'dist');

function runMoon(args) {
  execFileSync('moon', args, {
    cwd: root,
    stdio: 'inherit',
    env: {
      ...process.env,
      PATH: `${process.env.HOME}/.moon/bin:${process.env.PATH}`,
    },
  });
}

runMoon(['build', '--release', '--target', 'js', 'src/bridge']);
runMoon(['build', '--release', '--target', 'wasm-gc', 'src/bridge']);

rmSync(dist, { recursive: true, force: true });
mkdirSync(dist, { recursive: true });
writeFileSync(resolve(dist, '.nojekyll'), '');

const assets = [
  ['web/index.html', 'dist/index.html'],
  ['web/index.css', 'dist/index.css'],
  ['web/runtime.js', 'dist/runtime.js'],
  ['web/tab-transport.js', 'dist/tab-transport.js'],
  ['web/app.js', 'dist/app.js'],
  ['_build/js/release/build/f4ah6o/quackwire/bridge/bridge.js', 'dist/bridge.js'],
  ['_build/wasm-gc/release/build/f4ah6o/quackwire/bridge/bridge.wasm', 'dist/bridge.wasm'],
  ['vendor/uPlot.mbt/vendor/cousine/Cousine-Regular.ttf', 'dist/Cousine-Regular.ttf'],
];

for (const [srcRel, dstRel] of assets) {
  const src = resolve(root, srcRel);
  const dst = resolve(root, dstRel);
  copyFileSync(src, dst);
  const sizeKiB = (statSync(dst).size / 1024).toFixed(1);
  console.log(`staged ${dstRel} (${sizeKiB} KiB)`);
}
