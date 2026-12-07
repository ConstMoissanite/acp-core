import { basename } from 'node:path';
import { readFile } from 'node:fs/promises';
import { parseArgs } from 'node:util';
import { Catalog, packageRef, parseManifest } from './packages.mjs';
import { array, conflict, errorBody, invalid, object, parseRecord, text } from './shared.mjs';

const usage = 'Usage: node src/termpacket.mjs pack [--packages DIR] ROOT.yaml [ROOT.yaml ...]\n' +
  '       node src/termpacket.mjs replay [--packages DIR] CONTEXT.json';

async function main() {
  const { values, positionals } = parseArgs({
    options: { packages: { type: 'string' }, help: { type: 'boolean' } },
    allowPositionals: true,
  });
  const [command, ...files] = positionals;
  if (values.help) {
    console.log(usage);
    return;
  }
  const catalog = new Catalog();
  await catalog.load(values.packages);

  if (command === 'pack' && files.length > 0) {
    const roots = [];
    for (const file of files) {
      roots.push(catalog.add(await readFile(file), undefined, basename(file)).ref);
    }
    const { context_id, term_imports, artifacts } = catalog.resolve(roots);
    console.log(JSON.stringify({ context_id, term_imports, artifacts }));
    return;
  }
  if (command === 'replay' && files.length === 1) {
    const source = await readFile(files[0], 'utf8');
    const snapshot = parseRecord(source.replace(/^\uFEFF/, ''));
    const expected = text(snapshot.context_id, 'context_id');
    for (const artifact of array(snapshot.artifacts ?? [], 'artifacts')) {
      object(artifact, 'artifact');
      const ref = packageRef(artifact.package_ref);
      catalog.add(Buffer.from(text(artifact.bytes, 'artifact bytes'), 'base64'), ref);
    }
    const resolved = catalog.resolve(array(snapshot.term_imports, 'term_imports').map(packageRef));
    if (resolved.context_id !== expected) throw conflict('Context digest mismatch', 'context_mismatch');
    const message = snapshot.message === undefined ? undefined : object(snapshot.message, 'message');
    if (message && message.context_id !== expected) {
      throw conflict('Message uses a different context', 'context_mismatch');
    }
    const releases = resolved.artifacts.map(({ package_ref, bytes }) => ({
      package_ref, metadata: parseManifest(Buffer.from(bytes, 'base64').toString('utf8')).metadata,
    }));
    console.log(JSON.stringify({
      context_id: expected, term_imports: resolved.term_imports, releases, terms: resolved.terms, message,
    }));
    return;
  }
  throw invalid(usage);
}

try {
  await main();
} catch (error) {
  console.error(JSON.stringify({ error: errorBody(error) }));
  process.exitCode = 1;
}
