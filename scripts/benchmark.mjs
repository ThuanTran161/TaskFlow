import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { delimiter } from 'node:path';
const docker = (...args) => execFileSync('docker', args, { encoding: 'utf8' }).trim();
const image = readFileSync('pom.xml', 'utf8').match(/<redis.image>([^<]+)/)[1];
const stress = process.argv.includes('--stress');
const jobs = Number(process.env.TASKFLOW_BENCH_JOBS ?? (stress ? 10000 : 160));
const producers = Number(process.env.TASKFLOW_BENCH_PRODUCERS ?? (stress ? 8 : 1));
if (
    !Number.isInteger(jobs) ||
    jobs < 1 ||
    jobs > (stress ? 100000 : 1000) ||
    !Number.isInteger(producers) ||
    producers < 1 ||
    producers > 64
)
    throw Error('Expected 1–64 producers and 1–1000 jobs per cell (up to 100000 in --stress mode)');
const id = docker(
    'run',
    '-d',
    '--rm',
    '-p',
    '127.0.0.1::6379',
    image,
    'redis-server',
    '--appendonly',
    'yes',
    '--maxmemory',
    stress ? '768mb' : '128mb',
    '--maxmemory-policy',
    'noeviction',
);
try {
    const target = 'taskflow-examples/target/';
    const address = docker('port', id, '6379/tcp');
    const file =
        process.argv.slice(2).find((arg) => arg !== '--stress') ??
        (stress ? 'stress.csv' : 'results.csv');
    execFileSync(
        'java',
        [
            '-Xmx192m',
            '-XX:ActiveProcessorCount=2',
            '-Djobs=' + jobs,
            '-Dproducers=' + producers,
            '-Dstress=' + stress,
            '-cp',
            target + 'classes' + delimiter + target + 'lib/*',
            'io.github.thuantran161.taskflow.examples.Benchmark',
            file,
        ],
        {
            stdio: 'inherit',
            env: {
                ...process.env,
                TASKFLOW_LOG_LEVEL: 'WARN',
                TASKFLOW_REDIS_URI: 'redis://' + address,
            },
        },
    );
} finally {
    docker('rm', '-f', id);
}
