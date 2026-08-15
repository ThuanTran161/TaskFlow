// Local release rehearsal. Only the containers and network created here are removed.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { generateKeyPairSync, randomBytes, randomUUID, sign } from 'node:crypto';
import {
    existsSync,
    mkdirSync,
    mkdtempSync,
    readFileSync,
    writeFileSync,
    unlinkSync,
    rmdirSync,
} from 'node:fs';
import { delimiter, join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';

const runId = 'taskflow-check-' + randomUUID();
const password = randomBytes(32).toString('hex');
const metrics = randomBytes(32).toString('hex');
const keys = generateKeyPairSync('rsa', { modulusLength: 2048 });
const issuer = 'https://taskflow.invalid';
const audience = 'release-check';
const redisImage = readFileSync('pom.xml', 'utf8').match(/<redis.image>([^<]+)/)[1];
const consumer = resolve('samples/consumer/target');
assert.ok(existsSync(join(consumer, 'lib')), 'Package samples/consumer before checking the images');
mkdirSync(resolve('.tools'), { recursive: true });
const temp = mkdtempSync(resolve('.tools', 'release-'));
const config = join(temp, 'redis.conf');
const pub = join(temp, 'public.pem');
const backup = join(temp, 'dump.rdb');
const containers = [];
let network;
const docker = (args, env = {}) =>
    execFileSync('docker', args, {
        env: { ...process.env, ...env },
        encoding: 'utf8',
        timeout: 180000,
        windowsHide: true,
        stdio: ['ignore', 'pipe', 'pipe'],
    }).trim();
const token = (scope) => {
    const encode = (obj) => Buffer.from(JSON.stringify(obj)).toString('base64url');
    const data =
        encode({ alg: 'RS256' }) +
        '.' +
        encode({
            iss: issuer,
            aud: audience,
            sub: 'release',
            exp: Math.floor(Date.now() / 1000) + 600,
            scope,
        });
    return data + '.' + sign('sha256', Buffer.from(data), keys.privateKey).toString('base64url');
};
async function wait(label, test, timeout = 60000) {
    const end = Date.now() + timeout;
    while (Date.now() < end) {
        const value = await test();
        if (value) return value;
        await sleep(250);
    }
    throw Error('Timed out waiting for ' + label);
}
function create(role, args, env = {}) {
    const id = docker(
        [
            'create',
            '--network',
            network,
            '--name',
            runId + '-' + role,
            '--label',
            'taskflow.check=' + runId,
            ...Object.keys(env).flatMap((name) => ['--env', name]),
            ...args,
        ],
        env,
    );
    assert.match(id, /^[a-f0-9]{64}$/);
    containers.push(id);
    return id;
}
function endpoint(id, port) {
    const address = docker(['port', id, port + '/tcp']);
    assert.match(address, /^127\.0\.0\.1:\d+$/);
    return address;
}
function start(id) {
    docker(['start', id]);
}
const cmd = (id, ...args) => docker(['exec', id, 'redis-cli', '--raw', ...args]);
function redisReady(id) {
    try {
        return cmd(id, 'PING') === 'PONG';
    } catch (error) {
        if (/connection refused/i.test(error.stderr)) return false;
        throw error;
    }
}
const get = (url, headers = {}) => fetch(url, { headers, signal: AbortSignal.timeout(5000) });
const health = async (base) =>
    get(base + '/actuator/health').then(
        (r) => r.ok,
        () => false,
    );
async function probes(base, expected) {
    for (const path of ['', '/readiness', '/liveness']) {
        const response = await get(base + '/actuator/health' + path);
        const code = path === '/liveness' ? 200 : expected;
        assert.equal(response.status, code, 'Probe ' + path);
        assert.equal((await response.json()).status, code === 200 ? 'UP' : 'DOWN');
    }
}
const auth = (scope) => ({ Authorization: 'Bearer ' + token(scope) });
const redisEnv = { REDISCLI_AUTH: password };
const shared = {
    TASKFLOW_AUTH_MODE: 'jwt',
    TASKFLOW_NAMESPACE: 'rehearsal',
    TASKFLOW_REDIS_URI: 'redis://:' + password + '@store:6379',
    TASKFLOW_MAX_OUTSTANDING: '20',
};
const monitor = {
    TASKFLOW_METRICS_PORT: '8080',
    TASKFLOW_METRICS_HOST: '0.0.0.0',
    TASKFLOW_METRICS_TOKEN: metrics,
};
const serviceArgs = [
    '--memory',
    '512m',
    '--cpus',
    '2',
    '--cap-drop',
    'ALL',
    '--security-opt',
    'no-new-privileges',
    '--read-only',
    '--tmpfs',
    '/tmp:rw,noexec,nosuid,size=32m,mode=1777',
    '-p',
    '127.0.0.1::8080',
];
try {
    writeFileSync(pub, keys.publicKey.export({ type: 'spki', format: 'pem' }));
    writeFileSync(
        config,
        // Only the explicit SAVE below should produce a snapshot, including across shutdown.
        'requirepass ' + password + '\nmaxmemory 128mb\nmaxmemory-policy noeviction\nsave ""\n',
        { mode: 0o600 },
    );
    const images = {};
    for (const role of ['api', 'report-worker', 'scheduler']) {
        const image = docker(['build', '--quiet', '--target', role, '.']).split(/\r?\n/).at(-1);
        assert.match(image, /^sha256:[0-9a-f]{64}$/);
        images[role] = image;
        console.log('Built', role, image);
    }
    network = docker(['network', 'create', '--label', 'taskflow.check=' + runId, runId]);
    const redis = create(
        'redis',
        [
            '--network-alias',
            'store',
            '-p',
            '127.0.0.1::6379',
            redisImage,
            'redis-server',
            '/data/redis.conf',
            '--appendonly',
            'yes',
            '--appendfsync',
            'everysec',
        ],
        redisEnv,
    );
    docker(['cp', config, redis + ':/data/redis.conf']);
    start(redis);
    await wait('Redis', () => redisReady(redis));
    assert.match(docker(['exec', '-e', 'REDISCLI_AUTH=', redis, 'redis-cli', 'PING']), /NOAUTH/);
    const api = create(
        'api',
        [
            ...serviceArgs,
            '--mount',
            'type=bind,source=' + pub + ',target=/public.pem,readonly',
            images.api,
        ],
        {
            ...shared,
            TASKFLOW_JWT_ISSUER: issuer,
            TASKFLOW_JWT_AUDIENCE: audience,
            TASKFLOW_JWT_PUBLIC_KEY: '/public.pem',
        },
    );
    const scheduler = create('scheduler', [...serviceArgs, images.scheduler], { ...shared, ...monitor });
    const worker = create(
        'worker',
        [
            ...serviceArgs,
            '--tmpfs',
            '/reports:rw,nosuid,noexec,uid=10001,gid=10001,mode=0700,size=8m',
            images['report-worker'],
        ],
        { ...shared, ...monitor },
    );
    for (const id of [api, scheduler, worker]) start(id);
    const base = 'http://' + endpoint(api, 8080);
    for (const id of [api, scheduler, worker]) {
        const host = 'http://' + endpoint(id, 8080);
        await wait('role health', () => health(host));
        assert.equal(docker(['exec', id, 'id', '-u']), '10001');
        assert.equal((await get(host + '/actuator/prometheus')).status, 401);
        const headers = id === api ? auth('ops.read') : { Authorization: 'Bearer ' + metrics };
        assert.equal((await get(host + '/actuator/prometheus', headers)).status, 200);
    }
    await probes(base, 200);
    console.log('PASS non-root services, read-only roots, protected metrics');
    const jobs = base + '/api/v1/jobs';
    const post = async (name, key, scope = 'jobs.write') =>
        fetch(jobs, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', ...auth(scope) },
            body: JSON.stringify({
                taskType: 'report.generate',
                payload: { name, rows: 500 },
                idempotencyKey: key,
            }),
            signal: AbortSignal.timeout(6000),
        });
    async function status(id) {
        const reply = await get(jobs + '/' + id, auth('jobs.read'));
        assert.equal(reply.status, 200);
        return reply.json();
    }
    async function verifyReport(id) {
        const done = await wait('SUCCEEDED', async () => {
            const data = await status(id);
            return data.completedAt && data;
        });
        assert.equal(done.status, 'SUCCEEDED');
        assert.equal(
            docker(['exec', worker, 'cat', '/reports/' + id + '.csv']),
            'rows,sum,mean\n500,125250,250.5',
        );
    }
    assert.equal((await post('test', 'key', 'jobs.read')).status, 403);
    const response = await post('test', 'key');
    assert.equal(response.status, 202);
    const { jobId } = await response.json();
    await verifyReport(jobId);
    assert.equal((await post('other', 'key')).status, 409);
    const sdk = execFileSync(
        'java',
        [
            '-cp',
            join(consumer, 'report-producer-1.0.0.jar') + delimiter + join(consumer, 'lib', '*'),
            'example.ReportProducer',
        ],
        {
            encoding: 'utf8',
            timeout: 30000,
            windowsHide: true,
            env: {
                ...process.env,
                ...shared,
                TASKFLOW_REDIS_URI: 'redis://:' + password + '@' + endpoint(redis, 6379),
            },
        },
    );
    const sdkId = sdk.match(/jobId=([a-f0-9-]{36})/)?.[1];
    assert.ok(sdkId, 'Missing SDK receipt');
    await verifyReport(sdkId);
    const scheduled = await status(sdkId);
    assert.ok(Date.parse(scheduled.startedAt) >= Date.parse(scheduled.scheduledAt));
    console.log('PASS authenticated HTTP and independently packaged SDK, scheduled CSV contents');
    docker(['stop', '--time', '20', worker]);
    const queued = await post('recover', 'pending-key');
    assert.equal(queued.status, 202);
    const pending = (await queued.json()).jobId;
    assert.equal((await status(pending)).status, 'QUEUED');
    assert.equal(cmd(redis, 'SAVE'), 'OK');
    docker(['cp', redis + ':/data/dump.rdb', backup]);
    // A job accepted after the snapshot separates restart recovery from snapshot recovery.
    const later = await post('after snapshot', 'post-snapshot-key');
    assert.equal(later.status, 202);
    const afterSnapshot = (await later.json()).jobId;
    assert.equal((await status(afterSnapshot)).status, 'QUEUED');
    assert.match(cmd(redis, 'INFO', 'persistence'), /aof_enabled:1/);
    assert.match(cmd(redis, 'INFO', 'persistence'), /aof_last_write_status:ok/);
    docker(['stop', '--time', '20', redis]);
    await probes(base, 503);
    assert.equal((await post('offline', 'offline-key')).status, 503);
    start(redis);
    await wait('API reconnect', () => health(base));
    await probes(base, 200);
    assert.equal((await status(pending)).status, 'QUEUED');
    assert.equal((await status(afterSnapshot)).status, 'QUEUED');
    assert.equal((await (await post('test', 'key')).json()).jobId, jobId);
    assert.equal(cmd(redis, 'XLEN', 'rehearsal:stream:default'), '2');
    start(worker);
    await verifyReport(pending);
    await verifyReport(afterSnapshot);
    console.log('PASS HTTP 503 during outage, AOF restart, retained deduplication, queue drain');
    const restored = create(
        'restore',
        [redisImage, 'redis-server', '/data/redis.conf', '--appendonly', 'no'],
        redisEnv,
    );
    docker(['cp', config, restored + ':/data/redis.conf']);
    docker(['cp', backup, restored + ':/data/dump.rdb']);
    start(restored);
    await wait('snapshot restore', () => redisReady(restored));
    for (const [id, expected] of [
        [jobId, 'SUCCEEDED'],
        [sdkId, 'SUCCEEDED'],
        [pending, 'QUEUED'],
    ]) {
        assert.equal(cmd(restored, 'HGET', 'rehearsal:jobs:' + id, 'status'), expected);
    }
    assert.equal(cmd(restored, 'XLEN', 'rehearsal:stream:default'), '1');
    assert.equal(cmd(restored, 'EXISTS', 'rehearsal:jobs:' + afterSnapshot), '0');
    assert.equal(
        cmd(restored, 'HGET', cmd(restored, 'HGET', 'rehearsal:jobs:' + pending, 'dedupe'), 'job'),
        pending,
    );
    console.log('PASS independent RDB restore of completed and outstanding jobs');
} finally {
    const failures = [];
    for (const id of containers.reverse()) {
        try {
            docker(['rm', '-f', '-v', id]);
        } catch {
            failures.push(id);
        }
    }
    if (network) {
        try {
            docker(['network', 'rm', network]);
        } catch {
            failures.push(network);
        }
    }
    for (const path of [config, pub, backup]) if (existsSync(path)) unlinkSync(path);
    rmdirSync(temp);
    assert.deepEqual(failures, [], 'Check isolated resources ' + runId);
}
