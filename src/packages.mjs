import { createHash } from 'node:crypto';
import { readFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { Problem, array, conflict, invalid, object, text } from './shared.mjs';

export function hash(value) {
  return 'sha256:' + createHash('sha256').update(value).digest('hex');
}

export function packageRef(value) {
  object(value, 'package_ref');
  const ref = {
    name: text(value.name, 'package_ref.name'),
    version: text(value.version, 'package_ref.version'),
    digest: text(value.digest, 'package_ref.digest'),
  };
  if (!/^sha256:[0-9a-f]{64}$/.test(ref.digest)) throw invalid('Expected a SHA-256 package digest');
  return ref;
}

function checkReleaseIdentity(ref, expected, filename) {
  if (filename && filename !== ref.name + '-' + ref.version + '.yaml') throw invalid('TermPacket filename does not match metadata');
  if (expected && (ref.name !== expected.name || ref.version !== expected.version)) {
    throw conflict('TermPacket identity does not match', 'package_identity_mismatch');
  }
}

function copyRelease({ bytes, ...manifest }) {
  return { ...structuredClone(manifest), bytes: Buffer.from(bytes) };
}

function parseManifestJson(source) {
  const value = JSON.parse(source);
  const keys = [];
  // JSON.parse has checked the syntax. Walk the same tokens to detect keys it would overwrite.
  for (const [token] of source.matchAll(/"(?:[^"\\]|\\.)*"\s*:|"(?:[^"\\]|\\.)*"|[{}\[\]]/g)) {
    if (token === '{') keys.push(new Set());
    else if (token === '[') keys.push(null);
    else if (token === '}' || token === ']') keys.pop();
    else if (token.endsWith(':')) {
      const key = JSON.parse(token.slice(0, -1));
      const objectKeys = keys.at(-1);
      if (objectKeys.has(key)) throw invalid('Duplicate JSON manifest key: ' + key);
      objectKeys.add(key);
    }
  }
  return value;
}

// This parser handles the MVP manifest data model: mappings, sequences, scalar
// strings, JSON-style flow values, and literal blocks. Duplicate keys fail.
export function parseManifest(source) {
  source = source.replace(/^\uFEFF/, '').replace(/\r\n?/g, '\n');
  if (source.trimStart().startsWith('{')) return object(parseManifestJson(source), 'TermPacket');
  const lines = source.split('\n').map(raw => {
    const indent = /^ */.exec(raw)[0].length;
    return { raw, indent, value: raw.slice(indent) };
  });
  let index = 0;
  const blank = line => !line || /^\s*(?:#.*)?$/.test(line.value);
  const skip = () => {
    while (index < lines.length && blank(lines[index])) index++;
  };
  const scalar = value => {
    value = value.trim();
    if (value.startsWith('"')) return JSON.parse(value.replace(/(")\s+#.*$/, '$1'));
    if (value.startsWith("'")) {
      const match = /^'((?:[^']|'')*)'(?:\s*(?:#.*)?)$/.exec(value);
      if (!match) throw invalid('Malformed quoted YAML string');
      return match[1].replaceAll("''", "'");
    }
    value = value.replace(/\s+#.*$/, '').trim();
    if (value.startsWith('[') || value.startsWith('{')) return parseManifestJson(value);
    if (/^[&*!]|^---$|^\.\.\.$|^>/.test(value)) throw invalid('Unsupported YAML manifest syntax');
    return value;
  };
  const pair = (line, indent, destination) => {
    const parts = /^([^:]+):(?:\s+(.*)|$)/.exec(line);
    if (!parts) throw invalid('Expected a YAML mapping entry');
    const key = scalar(parts[1]);
    if (typeof key !== 'string' || Object.hasOwn(destination, key)) throw invalid('Invalid or duplicate YAML key');
    const rawValue = (parts[2] ?? '').trim();
    const literal = /^\|([+-]?)(?:\s+#.*)?$/.exec(rawValue);
    if (literal) {
      const start = index;
      let least = Infinity;
      while (index < lines.length) {
        const entry = lines[index];
        if (entry.raw.trim() && entry.indent <= indent) break;
        if (entry.raw.trim()) least = Math.min(least, entry.indent);
        index++;
      }
      const content = lines.slice(start, index).map(entry => entry.raw.slice(least)).join('\n');
      destination[key] = literal[1] === '-' ? content.replace(/\n+$/, '')
        : literal[1] === '+' ? content : content.replace(/\n*$/, '\n');
    } else if (!rawValue || rawValue.startsWith('#')) {
      skip();
      destination[key] = index < lines.length && lines[index].indent > indent
        ? node(lines[index].indent) : '';
    } else {
      destination[key] = scalar(rawValue);
    }
  };
  function node(indent) {
    const isList = /^-\s/.test(lines[index].value);
    const output = isList ? [] : Object.create(null);
    while (index < lines.length) {
      skip();
      if (!lines[index] || lines[index].indent < indent) break;
      const line = lines[index++];
      if (line.indent !== indent) throw invalid('Unexpected YAML indentation');
      if (!isList) pair(line.value, indent, output);
      else {
        const entry = /^-\s+(.*)$/.exec(line.value)?.[1];
        if (entry === undefined) throw invalid('Expected YAML sequence item');
        if (/^[^:]+:(?:\s|$)/.test(entry)) {
          const row = Object.create(null);
          pair(entry, indent + 2, row);
          skip();
          while (index < lines.length && lines[index].indent === indent + 2) {
            pair(lines[index++].value, indent + 2, row);
            skip();
          }
          output.push(row);
        } else output.push(scalar(entry));
      }
    }
    return output;
  }
  skip();
  if (index >= lines.length || lines[index].indent !== 0) throw invalid('Expected a YAML document');
  return object(node(0), 'TermPacket');
}

export class Catalog {
  #packages = new Map();
  #names = new Map();

  async load(directory) {
    if (!directory) return;
    for (const file of await readdir(directory, { withFileTypes: true })) {
      if (!file.isFile() || !file.name.endsWith('.yaml')) continue;
      this.add(await readFile(join(directory, file.name)), undefined, file.name);
    }
  }

  add(bytes, expected, filename) {
    bytes = Buffer.from(bytes);
    const digest = hash(bytes);
    if (expected && digest !== expected.digest) throw conflict('TermPacket byte digest does not match', 'digest_mismatch');
    const known = this.#packages.get(digest);
    if (known) {
      checkReleaseIdentity(known.ref, expected, filename);
      return copyRelease(known);
    }
    let manifest;
    try {
      manifest = parseManifest(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
    } catch (error) {
      throw invalid('Invalid TermPacket: ' + error.message);
    }
    const meta = object(manifest.metadata, 'metadata');
    const ref = { name: text(meta.name, 'metadata.name'), version: text(meta.version, 'metadata.version'), digest };
    checkReleaseIdentity(ref, expected, filename);
    const key = JSON.stringify([ref.name, ref.version]);
    const registered = this.#packages.get(this.#names.get(key));
    if (registered) throw new Problem(409, 'package_version_conflict', 'Different digest for the same package name and version', {
      existing: { ...registered.ref }, proposed: ref,
    });
    const ids = new Set();
    const terms = array(manifest.terms, 'terms').map(item => {
      object(item, 'term');
      const termId = text(item.id, 'term.id');
      if (ids.has(termId)) throw invalid('Duplicate term ID: ' + termId);
      ids.add(termId);
      return { package_ref: ref, id: termId, definition: text(item.definition, 'term.definition') };
    });
    const dependencies = array(manifest.dependencies ?? [], 'dependencies').map(packageRef);
    const entry = { ref, terms, dependencies, bytes };
    this.#packages.set(digest, entry);
    this.#names.set(key, digest);
    return copyRelease(entry);
  }

  resolve(refs) {
    if (new Set(refs.map(ref => ref.digest)).size !== refs.length) {
      throw conflict('Each TermPacket may be listed only once as an explicit root', 'duplicate_import');
    }
    const packages = new Map();
    const visiting = new Set();
    const names = new Map();
    const missing = new Map();
    const visit = ref => {
      const seen = names.get(ref.name);
      if (seen && seen !== ref.digest) throw conflict('Multiple releases for ' + ref.name, 'package_conflict');
      names.set(ref.name, ref.digest);
      if (visiting.has(ref.digest)) throw conflict('Cyclic TermPacket dependency', 'dependency_cycle');
      const entry = this.#packages.get(ref.digest);
      if (!entry) {
        missing.set(ref.digest, ref);
        return null;
      }
      if (entry.ref.name !== ref.name || entry.ref.version !== ref.version) {
        throw conflict('TermPacket identity does not match', 'package_identity_mismatch');
      }
      if (packages.has(ref.digest)) return packages.get(ref.digest).node;
      visiting.add(ref.digest);
      const children = entry.dependencies.map(visit);
      visiting.delete(ref.digest);
      const node = hash(JSON.stringify([ref.digest, children]));
      packages.set(ref.digest, { entry, node });
      return node;
    };
    const roots = refs.map(visit);
    if (missing.size) throw new Problem(409, 'missing_packages', 'Required TermPacket release unavailable', [...missing.values()]);
    return {
      context_id: hash(JSON.stringify(roots)),
      term_imports: structuredClone(refs),
      terms: structuredClone([...packages.values()].flatMap(({ entry }) => entry.terms)),
      artifacts: [...packages.values()].map(({ entry }) => ({ package_ref: entry.ref, bytes: entry.bytes.toString('base64') })),
    };
  }
}
