// Assemble only verified POMs and application jars. Never copy a whole Maven cache or workspace.
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import assert from 'node:assert/strict';

const read = (file) => readFileSync(file, 'utf8');
const version = read('pom.xml').match(/<version>([^<]+)<\/version>/)[1];
assert.match(version, /^\d+\.\d+\.\d+$/);
const out = resolve('target', 'release');
mkdirSync(out, { recursive: true });
const stage = mkdtempSync(resolve('target', 'maven-'));
const group = 'io.github.thuantran161.taskflow';
const sha = (file) => createHash('sha256').update(readFileSync(file)).digest('hex');
const bom = JSON.parse(read('target/taskflow-sbom.json'));
assert.equal(bom.metadata.component.version, version);
for (const role of ['parent', 'core', 'redis', 'sdk', 'worker', 'server', 'scheduler', 'examples']) {
    const artifact = 'taskflow-' + role;
    const pom = role === 'parent' ? 'pom.xml' : join(artifact, 'pom.xml');
    assert.equal(read(pom).match(/<version>([^<]+)<\/version>/)[1], version);
    assert.ok(!read(pom).includes('-SNAPSHOT'));
    const dest = join(stage, 'repository', ...group.split('.'), artifact, version);
    mkdirSync(dest, { recursive: true });
    const base = artifact + '-' + version;
    const files = [[pom, base + '.pom']];
    if (role !== 'parent') {
        const jar = join(artifact, 'target', base + '.jar');
        assert.ok(existsSync(jar));
        const part = bom.components.find(
            (c) => c.group === group && c.name === artifact && c.version === version,
        );
        assert.ok(part, 'Missing SBOM component ' + artifact);
        // CycloneDX may omit hashes for in-reactor projects. Bind them to the packaged jars.
        part.hashes ??= [];
        const digest = part.hashes.find((h) => h.alg === 'SHA-256');
        if (digest) assert.equal(digest.content, sha(jar), 'SBOM mismatch ' + artifact);
        else part.hashes.push({ alg: 'SHA-256', content: sha(jar) });
        files.push([jar, base + '.jar']);
    }
    for (const [src, name] of files) {
        const output = join(dest, name);
        copyFileSync(src, output);
        for (const hash of ['sha1', 'sha256'])
            writeFileSync(
                output + '.' + hash,
                createHash(hash).update(readFileSync(output)).digest('hex'),
            );
    }
}
const zip = 'taskflow-' + version + '-maven.zip';
execFileSync(
    'jar',
    [
        '--create',
        '--file',
        join(out, zip),
        '--no-manifest',
        '--date=2026-01-01T00:00:00Z',
        '-C',
        stage,
        'repository',
    ],
    { windowsHide: true },
);
const sbom = 'taskflow-' + version + '.cdx.json';
writeFileSync(join(out, sbom), JSON.stringify(bom, null, 2) + '\n');
const checks = [zip, sbom].map((name) => sha(join(out, name)) + '  ' + name + '\n').join('');
writeFileSync(join(out, 'SHA256SUMS'), checks);
console.log(checks);
