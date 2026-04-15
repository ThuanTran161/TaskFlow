'use strict';
const el = (id) => document.getElementById(id);
let token = '',
    feed,
    watch;
const samples = [];

function draw() {
    const chart = el('chart');
    const width = Math.max(300, chart.clientWidth);
    chart.setAttribute('viewBox', '0 0 ' + width + ' 170');
    chart.replaceChildren();
    function add(tag, attrs, text) {
        const node = document.createElementNS(chart.namespaceURI, tag);
        for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
        if (text !== undefined) node.textContent = text;
        chart.append(node);
    }
    const top = Math.max(
        4,
        4 * Math.ceil(Math.max(...samples.flatMap((p) => [p.ready, p.pending])) / 4),
    );
    for (let i = 0; i <= 4; i++) {
        const y = 153 - 35 * i;
        add('line', { x1: 64, x2: width - 8, y1: y, y2: y, stroke: '#dce5ee' });
        add(
            'text',
            { x: 53, y: y + 5, fill: '#516b80', 'text-anchor': 'end', 'font-size': 14 },
            (top * i) / 4,
        );
    }
    for (const [key, color] of [
        ['ready', '#205eb8'],
        ['pending', '#007b70'],
    ]) {
        const points = samples.map((p) => [
            width - 8 - ((samples.at(-1).time - p.time) * (width - 72)) / 120000,
            153 - (p[key] * 140) / top,
        ]);
        add('polyline', { points: points.join(' '), fill: 'none', stroke: color, 'stroke-width': 3 });
        add('circle', { cx: width - 8, cy: points.at(-1)[1], r: 4, fill: color });
    }
}

window.addEventListener('resize', () => {
    if (samples.length) draw();
});
function render({ queue, observedAt, stats, workers }) {
    el('queue').textContent = queue;
    el('stamp').textContent = 'Updated ' + new Date(observedAt).toLocaleTimeString();
    el('status').className = 'live';
    el('status').textContent = 'Live';
    for (const key of ['ready', 'pending', 'scheduled', 'retry', 'dead'])
        el(key).textContent = stats[key].toLocaleString();
    el('dead').classList.toggle('alarm', stats.dead > 0);
    samples.push({ time: observedAt, ready: stats.ready, pending: stats.pending });
    while (samples.length > 120 || samples[0].time < observedAt - 120000) samples.shift();
    draw();
    el('count').textContent = workers.length
        ? workers.length + ' shown · last 60s'
        : 'No recent heartbeats';
    el('workers').replaceChildren();
    for (const w of workers) {
        const tr = el('workers').insertRow();
        for (const field of [
            w.workerId,
            w.active,
            w.capacity ? w.capacity + ' / ' + w.maxCapacity : '—',
            w.lastAdjustment ?? '—',
            w.region,
            Math.max(0, Math.floor((observedAt - w.heartbeat) / 1000)) + 's ago',
        ]) {
            const cell = tr.insertCell();
            cell.dataset.label = document.querySelectorAll('thead th')[cell.cellIndex].textContent;
            cell.textContent = field;
        }
    }
}

async function listen(path, signal, onData) {
    while (!signal.aborted) {
        const response = await fetch(path, {
            signal,
            headers: token ? { Authorization: 'Bearer ' + token } : {},
        });
        if (!response.ok)
            throw Error(
                {
                    401: 'Sign in required',
                    403: 'Missing scope',
                    404: 'Job not found',
                    429: 'Too many viewers',
                }[response.status] || 'Stream unavailable',
            );
        const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
        let data = '';
        try {
            while (true) {
                const { done, value } = await reader.read();
                if (done) break;
                const lines = (data + value).split('\n');
                data = lines.pop();
                for (const line of lines) {
                    if (line.startsWith('data:') && onData(JSON.parse(line.slice(5)))) return;
                }
            }
        } finally {
            await reader.cancel();
        }
        await new Promise((resolve) => setTimeout(resolve, 1000));
    }
}
function clear(message) {
    feed?.abort();
    watch?.abort();
    token = '';
    samples.length = 0;
    el('workers').replaceChildren();
    el('chart').replaceChildren();
    for (const key of ['ready', 'pending', 'scheduled', 'retry', 'dead', 'queue'])
        el(key).textContent = '—';
    for (const key of ['count', 'stamp', 'job']) el(key).textContent = '';
    el('status').className = '';
    el('status').textContent = message;
    el('auth').hidden = false;
    el('disconnect').hidden = true;
}
function connect() {
    feed = new AbortController();
    const { signal } = feed;
    el('auth').hidden = true;
    el('disconnect').hidden = false;
    listen('/api/v1/ops/events', signal, render).catch((error) => {
        if (!signal.aborted) clear(error.message);
    });
}
el('auth').onsubmit = (event) => {
    event.preventDefault();
    token = el('token')
        .value.trim()
        .replace(/^Bearer +/i, '');
    el('token').value = '';
    connect();
};
el('disconnect').onclick = () => clear('Disconnected');
el('track').onsubmit = (event) => {
    event.preventDefault();
    watch?.abort();
    watch = new AbortController();
    const { signal } = watch;
    el('job').textContent = 'Connecting…';
    listen('/api/v1/jobs/' + encodeURIComponent(el('id').value) + '/events', signal, (job) => {
        el('job').textContent = [
            job.taskType,
            job.status,
            'Attempt ' + job.attempt + ' of ' + job.maxAttempts,
            job.lastError,
        ]
            .filter(Boolean)
            .join(' · ');
        return Boolean(job.completedAt);
    }).catch((error) => {
        if (!signal.aborted) el('job').textContent = error.message;
    });
};
connect();
