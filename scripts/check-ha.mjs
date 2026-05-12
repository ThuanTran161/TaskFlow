// Disposable, isolated TLS deployment. No host Redis listener or persistent credentials.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash, generateKeyPairSync, randomBytes, randomUUID, sign } from 'node:crypto';
import {
    existsSync,
    mkdirSync,
    mkdtempSync,
    readFileSync,
    writeFileSync,
    readdirSync,
    rmdirSync,
    unlinkSync,
    chmodSync,
} from 'node:fs';
import { join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import tls from 'node:tls';

const id = 'taskflow-ha-' + randomUUID();
const images = {};
const openssl =
    process.platform === 'win32' && existsSync('C:/Program Files/Git/usr/bin/openssl.exe')
        ? 'C:/Program Files/Git/usr/bin/openssl.exe'
        : 'openssl';
const secret = () => randomBytes(32).toString('hex');
const admin = secret(),
    sentinelAdmin = secret(),
    discovery = secret(),
    metrics = secret();
const users = { api: secret(), worker: secret(), scheduler: secret() };
const keys = generateKeyPairSync('rsa', { modulusLength: 2048 });
const issuer = 'https://ha.taskflow.invalid';
const encode = (o) => Buffer.from(JSON.stringify(o)).toString('base64url');
const claims =
    encode({ alg: 'RS256' }) +
    '.' +
    encode({
        iss: issuer,
        aud: 'taskflow',
        sub: 'check',
        exp: Math.floor(Date.now() / 1000) + 900,
        scope: 'jobs.read jobs.write ops.read',
    });
const token = claims + '.' + sign('sha256', Buffer.from(claims), keys.privateKey).toString('base64url');
const containers = new Map();
let network;
let primaryIp;
mkdirSync('.tools', { recursive: true });
const tmp = mkdtempSync(resolve('.tools', 'ha-'));
const path = (name) => join(tmp, name);
const write = (name, data) => writeFileSync(path(name), data, { mode: 0o600 });
function run(program, args, env = {}, cwd = process.cwd()) {
    return execFileSync(program, args, {
        cwd,
        env: { ...process.env, ...env },
        windowsHide: true,
        encoding: 'utf8',
        timeout: 180000,
        stdio: ['ignore', 'pipe', 'pipe'],
    }).trim();
}
const docker = (args, env) => run('docker', args, env);
function certificate(name, alt) {
    const ssl = (...args) => run(openssl, args, {}, tmp);
    const key = name + '.key',
        cert = name + '.pem';
    ssl(
        'req',
        '-new',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-subj',
        '/CN=' + name,
        '-keyout',
        key,
        '-out',
        name + '.csr',
    );
    write(
        name + '.ext',
        'subjectAltName=' +
            alt +
            '\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth,clientAuth\n',
    );
    ssl(
        'x509',
        '-req',
        '-in',
        name + '.csr',
        '-CA',
        'ca.pem',
        '-CAkey',
        'ca.key',
        '-CAcreateserial',
        '-out',
        cert,
        '-days',
        '1',
        '-extfile',
        name + '.ext',
    );
}
function create(name, args) {
    // Keep the failed node's DNS record resolvable after Docker removes its live network alias.
    const cid = docker([
        'create',
        '--network',
        network,
        '--network-alias',
        name,
        ...(primaryIp ? ['--add-host', 'primary:' + primaryIp] : []),
        '--name',
        id + '-' + name,
        '--label',
        'taskflow.check=' + id,
        ...args,
    ]);
    assert.match(cid, /^[a-f0-9]{64}$/);
    containers.set(name, cid);
    return cid;
}
const start = (name) => docker(['start', containers.get(name)]);
const cli = (name, ...args) =>
    asUser(name, 'default', name.startsWith('snt') ? sentinelAdmin : admin, ...args);
function asUser(name, user, password, ...args) {
    return docker(
        [
            'exec',
            '--env',
            'REDISCLI_AUTH',
            containers.get(name),
            'redis-cli',
            '--tls',
            '--cacert',
            '/data/ca.pem',
            '--raw',
            '--user',
            user,
            '-p',
            name.startsWith('snt') ? '26379' : '6379',
            ...args,
        ],
        { REDISCLI_AUTH: password },
    );
}
async function until(label, test, ms = 60000) {
    const end = Date.now() + ms;
    while (Date.now() < end) {
        const value = await test();
        if (value) return value;
        await sleep(300);
    }
    throw Error('Timeout waiting for ' + label);
}
async function node(name, config, sentinel = false) {
    const cid = create(name, [
        '--memory',
        '192m',
        images['redis-store'],
        'redis-server',
        '/data/node.conf',
        ...(sentinel ? ['--sentinel'] : []),
    ]);
    write(
        name + '.conf',
        [
            'port 0',
            'tls-port ' + (sentinel ? 26379 : 6379),
            'tls-replication yes',
            'tls-auth-clients no',
            'tls-ca-cert-file /data/ca.pem',
            'tls-cert-file /data/redis.pem',
            'tls-key-file /data/redis.key',
            'dir /data',
            ...config,
            '',
        ].join('\n'),
    );
    for (const file of ['ca.pem', 'redis.pem', 'redis.key', name + '.conf'])
        docker(['cp', path(file), cid + ':/data/' + (file === name + '.conf' ? 'node.conf' : file)]);
    start(name);
    await until(
        name,
        () => {
            try {
                return cli(name, 'PING') === 'PONG';
            } catch (e) {
                if (/connection refused/i.test(e.stderr)) return false;
                throw e;
            }
        },
        15000,
    );
}
const acl = readFileSync('deploy/redis/service-users.acl.template', 'utf8')
    .trim()
    .replaceAll('${NAMESPACE}', 'ha')
    .replace(/\$\{(API|WORKER|SCHEDULER)_SHA256\}/g, (_, role) =>
        createHash('sha256').update(users[role.toLowerCase()]).digest('hex'),
    );
const dataConfig = [
    'requirepass ' + admin,
    'masterauth ' + admin,
    'appendonly yes',
    'maxmemory 96mb',
    'maxmemory-policy noeviction',
    'repl-diskless-sync-delay 0',
    ...acl.split(/\r?\n/),
];
function mount(file) {
    // Parent directory is private. The container runs as UID 10001.
    chmodSync(path(file), 0o444);
    return ['--mount', 'type=bind,source=' + path(file) + ',target=/run/' + file + ',readonly'];
}
function service(role, image) {
    const uri =
        'rediss-sentinel://' +
        role +
        ':' +
        users[role] +
        '@snt1:26379,snt2:26379,snt3:26379?sentinelMasterId=queue';
    write(role + '.uri', uri);
    const env = {
        TASKFLOW_AUTH_MODE: 'jwt',
        TASKFLOW_NAMESPACE: 'ha',
        TASKFLOW_REDIS_CA_FILE: '/run/ca.pem',
        TASKFLOW_REDIS_REQUIRE_TLS: 'true',
        TASKFLOW_REDIS_URI_FILE: '/run/' + role + '.uri',
        TASKFLOW_SENTINEL_USER: 'lookup',
        TASKFLOW_SENTINEL_PASSWORD_FILE: '/run/discovery',
        ...(role === 'api'
            ? {
                  TASKFLOW_JWT_ISSUER: issuer,
                  TASKFLOW_JWT_AUDIENCE: 'taskflow',
                  TASKFLOW_JWT_PUBLIC_KEY: '/run/public.pem',
                  SERVER_SSL_ENABLED: 'true',
                  SERVER_SSL_CERTIFICATE: 'file:/run/api.pem',
                  SERVER_SSL_CERTIFICATE_PRIVATE_KEY: 'file:/run/api.key',
              }
            : {
                  TASKFLOW_METRICS_PORT: '8080',
                  TASKFLOW_METRICS_HOST: '0.0.0.0',
                  TASKFLOW_METRICS_TOKEN_FILE: '/run/metrics',
              }),
    };
    create(role, [
        '--memory',
        '512m',
        '--cap-drop',
        'ALL',
        '--security-opt',
        'no-new-privileges',
        '--read-only',
        '--tmpfs',
        '/tmp:mode=1777,size=32m',
        ...(role === 'worker' ? ['--tmpfs', '/reports:uid=10001,gid=10001,mode=0700,size=8m'] : []),
        '-p',
        '127.0.0.1::8080',
        ...[
            'ca.pem',
            'discovery',
            role + '.uri',
            ...(role === 'api' ? ['api.pem', 'api.key', 'public.pem'] : ['metrics']),
        ].flatMap(mount),
        ...Object.entries(env).flatMap(([k, v]) => ['--env', k + '=' + v]),
        image,
    ]);
    start(role);
    const endpoint = docker(['port', containers.get(role), '8080/tcp']);
    assert.match(endpoint, /^127\.0\.0\.1:\d+$/);
    return (role === 'api' ? 'https' : 'http') + '://' + endpoint;
}
try {
    assert.equal(typeof tls.setDefaultCACertificates, 'function', 'Use Node 24 or later');
    run(
        openssl,
        [
            'req',
            '-new',
            '-x509',
            '-newkey',
            'rsa:2048',
            '-nodes',
            '-subj',
            '/CN=TaskFlow ephemeral CA',
            '-days',
            '1',
            '-keyout',
            'ca.key',
            '-out',
            'ca.pem',
            '-addext',
            'basicConstraints=critical,CA:TRUE',
        ],
        {},
        tmp,
    );
    certificate('redis', 'DNS:primary,DNS:replica,DNS:snt1,DNS:snt2,DNS:snt3,IP:127.0.0.1');
    certificate('api', 'IP:127.0.0.1');
    tls.setDefaultCACertificates([readFileSync(path('ca.pem'), 'utf8')]);
    write('discovery', discovery);
    write('metrics', metrics);
    write('public.pem', keys.publicKey.export({ type: 'spki', format: 'pem' }));
    for (const name of ['api', 'scheduler', 'report-worker', 'redis-store']) {
        const image = docker(['build', '--quiet', '--target', name, '.']).split(/\r?\n/).at(-1);
        assert.match(image, /^sha256:[0-9a-f]{64}$/);
        images[name] = image;
    }
    network = docker(['network', 'create', '--label', 'taskflow.check=' + id, id]);
    await node('primary', [...dataConfig, 'replica-announce-ip primary']);
    primaryIp = docker([
        'inspect',
        '--format',
        '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}',
        containers.get('primary'),
    ]);
    assert.match(primaryIp, /^\d+\.\d+\.\d+\.\d+$/);
    await node('replica', [...dataConfig, 'replicaof primary 6379', 'replica-announce-ip replica']);
    await until('replication', () =>
        cli('replica', 'INFO', 'replication').includes('master_link_status:up'),
    );
    assert.match(asUser('primary', 'api', users.api, 'GET', 'outside:key'), /NOPERM/);
    assert.match(asUser('primary', 'worker', users.worker, 'CONFIG', 'GET', 'port'), /NOPERM/);
    assert.match(
        asUser('primary', 'scheduler', users.scheduler, 'XACK', 'ha:stream:default', 'taskflow', '0-0'),
        /NOPERM/,
    );
    console.log('PASS Redis TLS replication and ACL denials');
    for (const name of ['snt1', 'snt2', 'snt3']) {
        await node(
            name,
            [
                'requirepass ' + sentinelAdmin,
                'user lookup on >' +
                    discovery +
                    ' -@all +ping +hello +client|setinfo +sentinel|get-master-addr-by-name',
                'sentinel resolve-hostnames yes',
                'sentinel announce-hostnames yes',
                'sentinel monitor queue primary 6379 2',
                'sentinel auth-pass queue ' + admin,
                'sentinel down-after-milliseconds queue 2500',
                'sentinel failover-timeout queue 15000',
            ],
            true,
        );
    }
    await until('Sentinel quorum', () =>
        cli('snt1', 'SENTINEL', 'CKQUORUM', 'queue').includes('3 usable'),
    );
    await until('replica discovery', () =>
        cli('snt1', 'SENTINEL', 'replicas', 'queue').includes('replica'),
    );
    const api = service('api', images.api);
    const worker = service('worker', images['report-worker']);
    const scheduler = service('scheduler', images.scheduler);
    const call = (url, options = {}) => fetch(url, { signal: AbortSignal.timeout(6000), ...options });
    const ready = async (url) =>
        call(url + '/actuator/health').then(
            (r) => r.ok,
            () => false,
        );
    for (const url of [api, worker, scheduler]) {
        await until('service health ' + url, () => ready(url));
        const bearer = url === api ? token : metrics;
        assert.equal(
            (
                await call(url + '/actuator/prometheus', {
                    headers: { Authorization: 'Bearer ' + bearer },
                })
            ).status,
            200,
        );
    }
    const jobs = api + '/api/v1/jobs';
    const headers = { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' };
    async function submit(key, delayMs = 0) {
        const reply = await call(jobs, {
            method: 'POST',
            headers,
            body: JSON.stringify({
                taskType: 'report.generate',
                payload: { name: key, rows: 500 },
                idempotencyKey: key,
                delayMs,
            }),
        });
        assert.equal(reply.status, 202);
        return (await reply.json()).jobId;
    }
    async function check(job, status) {
        const r = await call(jobs + '/' + job, { headers });
        return r.ok && (await r.json()).status === status;
    }
    const completed = await submit('before', 500);
    await until('initial scheduled job', () => check(completed, 'SUCCEEDED'));
    console.log('PASS verified HTTPS, JWT, file secrets, scheduled job with role ACLs');
    const workers = await call(api + '/api/v1/workers', { headers });
    assert.equal(workers.status, 200);
    assert.equal((await workers.json()).length, 1);
    // Pause intake but keep every service running through the loss of the primary.
    assert.equal(cli('primary', 'SET', 'ha:paused:default', '1'), 'OK');
    const pending = await submit('pending');
    await until(
        'replicated queue',
        () => cli('replica', 'HGET', 'ha:jobs:' + pending, 'status') === 'QUEUED',
    );
    const startTime = performance.now();
    docker(['kill', '--signal', 'KILL', containers.get('primary')]);
    assert.equal(
        docker(['inspect', '--format', '{{.State.ExitCode}}', containers.get('primary')]),
        '137',
    );
    await until('replica promotion', () =>
        cli('replica', 'INFO', 'replication').includes('role:master'),
    );
    await until('API reconnect', () => ready(api));
    assert.equal(await submit('pending'), pending);
    assert.ok(await check(completed, 'SUCCEEDED'));
    assert.ok(await check(pending, 'QUEUED'));
    const after = await submit('after', 500);
    const recovery = Math.round(performance.now() - startTime);
    assert.equal(cli('replica', 'DEL', 'ha:paused:default'), '1');
    for (const url of [worker, scheduler]) await until('service reconnect', () => ready(url));
    await until('recovery of pending job', () => check(pending, 'SUCCEEDED'));
    await until('scheduler reconnected', () => check(after, 'SUCCEEDED'));
    assert.equal(cli('replica', 'XLEN', 'ha:stream:default'), '0');
    console.log(
        'PASS SIGKILL and automatic promotion, preserved replicated job and dedupe, new submission after ' +
            recovery +
            ' ms',
    );
} catch (error) {
    const redact = (s) =>
        [admin, sentinelAdmin, discovery, metrics, token, ...Object.values(users)].reduce(
            (msg, key) => msg.replaceAll(key, '[redacted]'),
            s,
        );
    console.error(redact(error.message));
    if (containers.has('snt1'))
        try {
            console.error(
                redact(
                    cli('snt1', 'SENTINEL', 'master', 'queue') +
                        '\n' +
                        cli('snt1', 'SENTINEL', 'replicas', 'queue'),
                ),
            );
        } catch {}
    if (error.stderr) console.error(redact(error.stderr.slice(-600)));
    for (const [name, cid] of containers) {
        try {
            const logs = docker(['logs', '--tail', '120', cid]);
            if (name === 'snt1') console.error(redact(logs.slice(-1300)));
            console.error(
                name,
                redact(
                    logs
                        .split(/\r?\n/)
                        .filter((l) =>
                            /exception|error|refused|failed|denied|noperm|warn|NOAUTH/i.test(l),
                        )
                        .slice(-5)
                        .join('\n')
                        .slice(-900),
                ),
            );
        } catch {}
    }
    process.exitCode = 1;
} finally {
    const failures = [];
    for (const cid of [...containers.values()].reverse()) {
        try {
            docker(['rm', '-f', '-v', cid]);
        } catch {
            failures.push(cid);
        }
    }
    if (network)
        try {
            docker(['network', 'rm', network]);
        } catch {
            failures.push(network);
        }
    for (const name of readdirSync(tmp)) {
        chmodSync(path(name), 0o600);
        unlinkSync(path(name));
    }
    rmdirSync(tmp);
    assert.deepEqual(failures, [], 'Inspect ' + id);
}
