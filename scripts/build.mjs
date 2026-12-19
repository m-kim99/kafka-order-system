// Bundles every services/<name>/src/main.ts into services/<name>/dist/main.js.
import { build } from 'esbuild';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const pkg = JSON.parse(readFileSync(path.join(root, 'package.json'), 'utf8'));
const external = Object.keys(pkg.dependencies ?? {}).flatMap((d) => [d, `${d}/*`]);

const servicesDir = path.join(root, 'services');
const only = process.argv.slice(2);
const services = readdirSync(servicesDir, { withFileTypes: true })
  .filter((d) => d.isDirectory() && existsSync(path.join(servicesDir, d.name, 'src/main.ts')))
  .map((d) => d.name)
  .filter((n) => only.length === 0 || only.includes(n));

const banner = [
  "import { createRequire as __kosCreateRequire } from 'node:module';",
  'const require = __kosCreateRequire(import.meta.url);',
].join('\n');

const started = Date.now();
await Promise.all(
  services.map(async (name) => {
    const outfile = path.join(servicesDir, name, 'dist/main.js');
    await build({
      entryPoints: [path.join(servicesDir, name, 'src/main.ts')],
      outfile,
      bundle: true,
      platform: 'node',
      format: 'esm',
      target: 'node22',
      sourcemap: true,
      external,
      banner: { js: banner },
      logLevel: 'warning',
    });
    console.log(`built ${path.relative(root, outfile)}`);
  }),
);
console.log(`${services.length} service(s) built in ${Date.now() - started}ms`);
