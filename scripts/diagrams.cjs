// Run from the repository root. Plain Node generates both sets of SVGs.
// For PNG exports install @resvg/resvg-js@2.6.2 in .tools/diagrams and pass --png.
const fs = require('node:fs');
const dir = 'Docs/diagrams/';
fs.mkdirSync(dir, { recursive: true });
const ink = '#102d49',
    gray = '#425e76',
    line = '#afc4d3',
    blue = '#20589a',
    teal = '#006d63',
    gold = '#915215',
    red = '#a83834',
    white = '#ffffff',
    pale = '#edf4fc',
    mint = '#e5f5ef',
    sand = '#ffF6e6';
let vi, s;
const t = (v, e) => (vi ? v : e);
function rect(x, y, w, h, fill = white, stroke = 'none', r = 0, extra = '') {
    s +=
        '<rect x="' +
        x +
        '" y="' +
        y +
        '" width="' +
        w +
        '" height="' +
        h +
        '" rx="' +
        r +
        '" fill="' +
        fill +
        '" stroke="' +
        stroke +
        '" stroke-width="1.8" ' +
        extra +
        '/>\n';
}
function tx(x, y, text, size = 20, c = ink, wt = 400, anchor = 'start', spacing = 0) {
    s +=
        '<text x="' +
        x +
        '" y="' +
        y +
        '" text-anchor="' +
        anchor +
        '" font-size="' +
        size +
        '" fill="' +
        c +
        '" font-weight="' +
        wt +
        '" letter-spacing="' +
        spacing +
        '">' +
        text +
        '</text>\n';
}
const mid = (x, y, a, z, c, w) => tx(x, y, a, z, c, w, 'middle');
function path(d, c = line, w = 2, dash = '', fill = 'none') {
    s +=
        '<path d="' +
        d +
        '" stroke="' +
        c +
        '" stroke-width="' +
        w +
        '" fill="' +
        fill +
        '" stroke-linejoin="round" ' +
        (dash ? 'stroke-dasharray="' + dash + '"' : '') +
        '/>\n';
}
function arrow(d, x, y, dir, c = gray, dash = '') {
    path(d, c, 2.4, dash);
    s +=
        '<path transform="translate(' +
        x +
        ' ' +
        y +
        ') rotate(' +
        { r: 0, d: 90, l: 180, u: 270 }[dir] +
        ')" stroke="' +
        c +
        '" stroke-width="2" fill="' +
        (dash ? 'none' : c) +
        '" d="M-11-6L0 0l-11 6"/>\n';
}
function circle(x, y, r, c, fill = white) {
    s +=
        '<circle cx="' +
        x +
        '" cy="' +
        y +
        '" r="' +
        r +
        '" stroke="' +
        c +
        '" stroke-width="2.2" fill="' +
        fill +
        '"/>\n';
}
function start(n, title, kind, summary, footer) {
    s =
        '<?xml version="1.0" encoding="UTF-8"?>\n<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1440 940" width="1440" height="940" role="img" aria-labelledby="title desc" font-family="Segoe UI, Arial, sans-serif" xml:lang="' +
        (vi ? 'vi' : 'en') +
        '">\n<title id="title">TaskFlow · ' +
        title +
        '</title>\n<desc id="desc">' +
        summary +
        '</desc>\n';
    rect(0, 0, 1440, 940);
    rect(48, 37, 6, 63, teal);
    tx(73, 53, 'TASKFLOW     /     ' + kind, 16, teal, 700, 'start', 1.7);
    tx(72, 100, title, 39, ink, 700);
    tx(1392, 60, '0' + n + '   /   03', 23, ink, 700, 'end');
    tx(1392, 97, 'Java 21    ·    Redis Streams', 18, gray, 400, 'end');
    path('M48 128H1392', ink, 2);
    path('M48 856H1392', line, 1.5);
    tx(48, 900, footer, 20, ink);
}
function save(name) {
    const base = name + '.' + (vi ? 'vi' : 'en');
    s += '</svg>\n';
    fs.writeFileSync(dir + base + '.svg', s);
    if (process.argv.includes('--png')) {
        const { Resvg } = require('../.tools/diagrams/node_modules/@resvg/resvg-js');
        for (const width of [1080, ...(vi ? [2880] : [])]) {
            const img = new Resvg(s, {
                fitTo: { mode: 'width', value: width },
                font: { defaultFontFamily: 'Segoe UI' },
            }).render();
            fs.writeFileSync((width === 1080 ? '.tools/diagrams/' : dir) + base + '.png', img.asPng());
        }
    }
}
function component(x, y, w, h, title, subtitle, desc, color = blue, bg = pale) {
    rect(x, y, w, h, bg, color, 3);
    rect(x - 8, y + 19, 19, 11, white, color);
    rect(x - 8, y + 40, 19, 11, white, color);
    mid(x + w / 2, y + 38, title, 24, color, 700);
    mid(x + w / 2, y + 70, subtitle, 19, ink);
    if (desc) mid(x + w / 2, y + 98, desc, 19, ink);
}
function architecture() {
    start(
        1,
        t('Kiến trúc xử lý tác vụ nền', 'Background processing architecture'),
        t('KIẾN TRÚC HỆ THỐNG', 'SYSTEM ARCHITECTURE'),
        t(
            'REST và SDK ghi job vào Redis. Worker lấy việc, scheduler đưa job đến hạn trở lại hàng đợi.',
            'Producers submit via REST or SDK. Workers pull jobs from Redis and schedulers promote due jobs.',
        ),
        t(
            'RedisStore là thư viện dùng chung. Worker và scheduler tiếp tục xử lý job đã nhận khi API dừng.',
            'RedisStore is a shared library. Workers and schedulers can process accepted jobs while the API is offline.',
        ),
    );
    rect(382, 165, 1008, 527, '#f8fafc', '#9bb2c4', 3, 'stroke-dasharray="8 6"');
    rect(405, 151, 390, 31);
    tx(
        419,
        173,
        t('MẠNG NỘI BỘ   /   TASKFLOW', 'PRIVATE NETWORK   /   TASKFLOW'),
        17,
        gray,
        700,
        'start',
        1.5,
    );
    // User applications and operator console are external to the service tier.
    rect(50, 224, 213, 104, white, blue, 4);
    path('M50 249H263', blue, 1.6);
    for (const x of [65, 77, 89]) circle(x, 237, 2, blue, blue);
    mid(156, 280, t('Ứng dụng', 'Application'), 22, ink, 700);
    mid(156, 306, t('Gửi và tra cứu', 'Submit and query'), 18, gray);
    rect(50, 407, 213, 94, white, blue, 6);
    path('M50 478H263M157 501V520M118 520H196', blue, 2);
    mid(156, 438, 'Dashboard', 22, ink, 700);
    mid(156, 463, t('Theo dõi hàng đợi', 'Queue monitoring'), 18, gray);
    component(
        425,
        220,
        274,
        125,
        'REST API',
        'Spring Boot  ·  JWT',
        t('Kiểm tra quyền truy cập', 'Authorize requests'),
    );
    arrow('M263 275H414', 414, 275, 'r', blue);
    mid(321, 260, 'HTTP', 17, blue, 700);
    arrow('M520 345V450H265', 265, 450, 'l', blue, '7 5');
    mid(321, 435, 'SSE', 18, blue, 700);
    tx(536, 395, t('STOMP cho client', 'STOMP for clients'), 17, gray);
    tx(536, 419, t('có quyền ops.read', 'with ops.read'), 17, gray);
    component(
        425,
        524,
        274,
        122,
        'Java SDK',
        t('Ứng dụng tin cậy', 'Trusted application'),
        t('Kết nối trực tiếp', 'Direct Redis access'),
    );
    // Cylindrical Redis storage with a distinct logical partition per namespace.
    path('M817 251C817 196 1079 196 1079 251V609C1079 665 817 665 817 609Z', ink, 2.4, '', white);
    path('M817 251C817 306 1079 306 1079 251', ink, 2.2);
    mid(948, 259, 'Redis', 28, ink, 700);
    const data = [
        ['HASH', t('Job và khóa chống trùng', 'Jobs and dedupe keys')],
        ['STREAM', t('Ba mức ưu tiên', 'Three priority lanes')],
        ['ZSET', t('Hẹn giờ và thử lại', 'Delays and retries')],
        ['DLQ', t('Job lỗi cần xem lại', 'Jobs to inspect')],
    ];
    data.forEach(([a, b], i) => {
        const y = 332 + i * 79;
        mid(948, y, a, 17, blue, 700);
        mid(948, y + 26, b, 19, ink);
        if (i < 3) path('M845 ' + (y + 44) + 'H1051', line, 1.2);
    });
    for (const y of [289, 580]) {
        arrow('M699 ' + y + 'H814', 814, y, 'r', blue);
        mid(757, y - 13, 'Lua', 18, blue, 700);
    }
    component(
        1159,
        220,
        203,
        125,
        'Worker × N',
        t('Nhận và xử lý', 'Execute jobs'),
        t('Gia hạn lease', 'Renew leases'),
        teal,
        mint,
    );
    arrow('M1079 260H1148', 1148, 260, 'r', teal);
    arrow('M1159 320H1082', 1082, 320, 'l', teal);
    circle(1260, 552, 38, teal, mint);
    path('M1260 526V553L1279 564', teal, 3);
    mid(1260, 620, 'Scheduler', 23, teal, 700);
    mid(1260, 649, t('Cron và job đến hạn', 'Cron and due jobs'), 18, ink);
    arrow('M1222 552H1081', 1081, 552, 'l', teal);
    mid(1150, 536, t('Đến hạn', 'Promote'), 16, teal, 700);
    arrow('M1260 345V405', 1260, 405, 'd', teal);
    tx(1276, 380, 'effectKey', 17, teal, 700);
    path('M1161 407H1338L1361 430V485H1161Z M1338 407V430H1361', teal, 1.8, '', white);
    mid(1261, 445, t('Tệp CSV', 'CSV file'), 20, ink, 700);
    mid(1261, 470, t('Ví dụ báo cáo', 'Report example'), 17, gray);
    // Reference key
    tx(50, 745, t('KÝ HIỆU', 'NOTATION'), 16, gray, 700, 'start', 1.4);
    arrow('M50 790H112', 112, 790, 'r', blue);
    tx(126, 797, t('Lệnh hoặc dữ liệu', 'Request or data'), 19, ink);
    arrow('M424 790H489', 489, 790, 'r', blue, '7 5');
    tx(505, 797, t('Cập nhật tới giao diện', 'UI updates'), 19, ink);
    path('M816 790H883', gray, 2, '8 6');
    tx(898, 797, t('Ranh giới mạng', 'Network boundary'), 19, ink);
    save('architecture');
}
function state(x, y, w, title, detail, c = blue, bg = pale) {
    rect(x - w / 2, y - 44, w, 88, bg, c, 18);
    mid(x, y - 8, title, 22, c, 700);
    mid(x, y + 22, detail, 18, ink);
}
function diamond(x, y, title, detail) {
    path('M' + x + ' ' + (y - 60) + 'l84 60-84 60-84-60Z', ink, 2, '', white);
    mid(x, y - 4, title, 19, ink, 700);
    mid(x, y + 20, detail, 17, gray);
}
function flow() {
    start(
        2,
        t('Vòng đời và phục hồi job', 'Job lifecycle and recovery'),
        t('LUỒNG ĐIỀU KHIỂN', 'CONTROL FLOW'),
        t(
            'Job hẹn giờ và job thử lại quay về QUEUED khi đến hạn. Mỗi lần chạy nhận một lease mới.',
            'The scheduler returns due work to QUEUED. Each execution gets a new lease.',
        ),
        t(
            'Redis từ chối kết quả của phiên bản cũ. Handler cần dùng lại effectKey để tránh ghi trùng vào hệ thống đích.',
            'Redis rejects results from old execution versions. Reuse effectKey to prevent duplicate writes at the destination.',
        ),
    );
    circle(62, 260, 11, ink, ink);
    arrow('M74 260H131', 131, 260, 'r');
    mid(106, 232, t('Gửi job', 'Submit'), 17, gray, 600);
    diamond(218, 260, t('Có hẹn', 'Delay'), t('giờ?', 'set?'));
    arrow('M302 260H391', 391, 260, 'r');
    mid(345, 243, t('Không', 'No'), 17, gray, 600);
    state(498, 260, 208, 'QUEUED', t('Chờ worker', 'Ready for dispatch'));
    arrow('M602 260H682', 682, 260, 'r', blue);
    mid(642, 241, 'Lease', 17, blue, 600);
    state(793, 260, 216, 'RUNNING', t('Thực thi handler', 'Execute handler'), teal, mint);
    arrow('M901 260H957', 957, 260, 'r', teal);
    diamond(1044, 260, t('Kết quả', 'Handler'), t('xử lý?', 'result?'));
    arrow('M1128 260H1175', 1175, 260, 'r', teal);
    mid(1152, 241, 'OK', 16, teal, 600);
    state(1284, 260, 212, 'SUCCEEDED', t('Hoàn thành', 'Completed'), teal, mint);
    arrow('M218 320V448', 218, 448, 'd', gold);
    tx(236, 377, t('Có', 'Yes'), 18, gold, 600);
    state(218, 495, 224, 'SCHEDULED', t('Chờ thời điểm chạy', 'Wait until due'), gold, sand);
    arrow('M330 495H454V307', 454, 307, 'u', gold);
    mid(383, 478, t('Đến hạn', 'Due'), 17, gold, 600);
    arrow('M1044 320V495H915', 915, 495, 'l', gold);
    tx(1025, 389, t('Lỗi tạm thời', 'Transient error'), 18, gold, 600, 'end');
    tx(1025, 414, t('còn lượt thử', 'attempts left'), 18, gold, 400, 'end');
    state(793, 495, 238, 'RETRY_WAIT', t('Chờ theo backoff', 'Wait for backoff'), gold, sand);
    arrow('M674 495H541V307', 541, 307, 'u', gold);
    mid(602, 478, t('Đến hạn', 'Due'), 17, gold, 600);
    rect(434, 365, 129, 38, white, gray, 3);
    mid(498, 391, 'Scheduler', 18, ink, 600);
    arrow('M1086 290V350H1284V448', 1284, 448, 'd', red);
    tx(1265, 381, t('Lỗi vĩnh viễn', 'Permanent error'), 18, red, 600, 'end');
    tx(1265, 406, t('hoặc hết lượt', 'or exhausted budget'), 18, red, 400, 'end');
    state(1284, 495, 212, 'DEAD_LETTER', t('Tắt DLQ → FAILED', 'DLQ off → FAILED'), red, '#fff0ee');
    path('M48 594H1392', line, 1.5);
    tx(
        48,
        645,
        t(
            'Trường hợp worker dừng trước khi xác nhận (ACK)',
            'When a worker stops before acknowledging delivery',
        ),
        25,
        ink,
        700,
    );
    const notes = [
        [
            48,
            t('Giữ bản ghi', 'Keep the entry'),
            t('Redis giữ job chưa xác nhận', 'Unacknowledged work stays'),
            t('trong danh sách chờ.', 'in the pending entries list.'),
        ],
        [
            505,
            t('Nhận lại job', 'Reclaim work'),
            t('Worker dùng XAUTOCLAIM', 'A worker uses XAUTOCLAIM'),
            t('rồi kiểm tra lease cũ.', 'and checks the old lease.'),
        ],
        [
            960,
            t('Cấp phiên bản mới', 'Grant a new version'),
            t('Chỉ chạy lại khi lease hết hạn', 'Retry only after lease expiry'),
            t('và job còn lượt thử.', 'and with attempts remaining.'),
        ],
    ];
    notes.forEach(([x, heading, l1, l2], i) => {
        circle(x + 20, 710, 18, ink, ink);
        mid(x + 20, 717, String(i + 1), 19, white, 700);
        tx(x + 52, 718, heading, 22, ink, 700);
        tx(x + 52, 757, l1, 20, gray);
        tx(x + 52, 786, l2, 20, gray);
        if (i < 2) arrow('M' + (x + 374) + ' 710h55', x + 429, 710, 'r', gray);
    });
    save('job-lifecycle');
}
function sequence() {
    start(
        3,
        t('Tạo báo cáo CSV qua HTTP', 'Generating a CSV report over HTTP'),
        t('SƠ ĐỒ TUẦN TỰ', 'SEQUENCE DIAGRAM'),
        t(
            'API trả mã job. Worker xuất tệp rồi xác nhận với Redis. Ứng dụng tra cứu kết quả sau.',
            'The API returns the job ID. A worker publishes the file before acknowledging delivery. The client then queries status.',
        ),
        t(
            '202 chỉ xác nhận đã nhận yêu cầu. Worker có thể bắt đầu ngay khi job vào hàng đợi, trước lúc ứng dụng nhận phản hồi.',
            '202 confirms acceptance. A worker may start as soon as the job is queued, before the caller receives the HTTP response.',
        ),
    );
    const xs = [145, 428, 721, 1011, 1294];
    [
        t('Ứng dụng', 'Application'),
        'REST API',
        'Redis',
        'ReportWorker',
        t('Thư mục CSV', 'CSV directory'),
    ].forEach((a, i) => {
        const x = xs[i],
            c = i < 2 ? blue : i === 2 ? ink : teal;
        rect(x - 96, 163, 192, 54, i < 2 ? pale : i === 2 ? '#f0f3f6' : mint, c, 2);
        mid(x, 197, a, 21, c, 700);
        path('M' + x + ' 217V828', '#819bae', 1.7, '7 6');
    });
    for (const [actor, y, h] of [
        [0, 247, 137],
        [1, 257, 127],
        [2, 299, 45],
        [3, 427, 202],
        [2, 427, 44],
        [4, 513, 35],
        [2, 586, 43],
        [0, 673, 135],
        [1, 686, 122],
        [2, 727, 40],
    ]) {
        const c = actor < 2 ? blue : actor === 2 ? ink : teal;
        rect(xs[actor] - 6, y, 12, h, white, c, 0);
    }
    function msg(i, j, y, label, reply = false) {
        const dir = i < j ? 1 : -1,
            c = Math.max(i, j) > 2 ? teal : blue;
        const x = xs[j] - dir * 8;
        arrow(
            'M' + (xs[i] + dir * 6) + ' ' + y + 'H' + x,
            x,
            y,
            dir > 0 ? 'r' : 'l',
            c,
            reply ? '7 5' : '',
        );
        mid((xs[i] + xs[j]) / 2, y - 11, label, 18, c, 600);
    }
    function note(x, y, w, head, l1, l2) {
        path(
            'M' +
                x +
                ' ' +
                y +
                'h' +
                (w - 22) +
                'l22 22v90h-' +
                w +
                'Z M' +
                (x + w - 22) +
                ' ' +
                y +
                'v22h22',
            line,
            1.6,
            '',
            '#f7f9fc',
        );
        tx(x + 22, y + 31, head, 20, ink, 700);
        tx(x + 22, y + 64, l1, 19, gray);
        tx(x + 22, y + 89, l2, 19, gray);
    }
    msg(0, 1, 257, 'POST /api/v1/jobs');
    msg(1, 2, 299, t('Tạo job · QUEUED', 'Submit · QUEUED'));
    msg(2, 1, 344, 'jobId', true);
    msg(1, 0, 384, '202 Accepted · jobId', true);
    note(
        798,
        253,
        552,
        t('01    Tiếp nhận', '01    Acceptance'),
        t(
            'Redis ghi nhận job trước khi API trả về jobId.',
            'Redis stores the job before the API returns a jobId.',
        ),
        t('Ứng dụng có thể đóng kết nối HTTP.', 'The caller may close the HTTP connection.'),
    );
    msg(3, 2, 427, t('Nhận job và xin lease', 'Read and request lease'));
    msg(2, 3, 471, 'RUNNING · lease', true);
    msg(3, 4, 513, t('Ghi {effectKey}.csv', 'Write {effectKey}.csv'));
    msg(4, 3, 548, t('Tệp đã sẵn sàng', 'File published'), true);
    msg(3, 2, 586, t('Chốt kết quả', 'Commit outcome'));
    msg(2, 3, 629, 'SUCCEEDED · ACK', true);
    note(
        80,
        470,
        541,
        t('02    Xuất báo cáo', '02    Publication'),
        t(
            'Nếu chạy lại, worker so sánh nội dung tệp đã có.',
            'Redelivery checks the contents of the existing file.',
        ),
        t('Nội dung khác nhau gây lỗi vĩnh viễn.', 'A mismatch causes a permanent failure.'),
    );
    msg(0, 1, 686, 'GET /api/v1/jobs/{id}');
    msg(1, 2, 727, t('Đọc trạng thái', 'Read status'));
    msg(2, 1, 767, 'SUCCEEDED', true);
    msg(1, 0, 808, '200 OK · SUCCEEDED', true);
    note(
        798,
        689,
        552,
        t('03    Tra cứu', '03    Status lookup'),
        t(
            'API trả trạng thái. Tệp nằm ở thư mục dùng chung.',
            'The API returns status. The shared folder holds the file.',
        ),
        t('Ứng dụng cũng có thể theo dõi job qua SSE.', 'Clients can also follow a job through SSE.'),
    );
    save('report-sequence');
}
for (vi of [true, false]) {
    architecture();
    flow();
    sequence();
}
async function exportPdf() {
    const { chromium } = require('../.tools/diagrams/node_modules/playwright-core');
    const browser = await chromium.launch({
        channel: 'msedge',
        headless: true,
        args: ['--disable-background-networking'],
    });
    try {
        const page = await browser.newPage({ viewport: { width: 1440, height: 940 } });
        for (const lang of ['vi', 'en']) {
            const svg = ['architecture', 'job-lifecycle', 'report-sequence'].map((f) =>
                fs
                    .readFileSync('Docs/diagrams/' + f + '.' + lang + '.svg', 'utf8')
                    .replace(/<\?xml[^>]*>/, ''),
            );
            await page.setContent(
                '<!doctype html><meta charset="UTF-8"><title>TaskFlow — ' +
                    (lang === 'vi' ? 'Kiến trúc và vận hành' : 'Architecture and operations') +
                    '</title><style>@page{size:1440px 940px;margin:0}body{margin:0}svg{display:block;break-after:page}svg:last-child{break-after:auto}</style>' +
                    svg.join(''),
            );
            const errors = await page.evaluate(() =>
                Array.from(document.querySelectorAll('text'))
                    .filter((t) => {
                        const b = t.getBBox();
                        return b.x < 10 || b.x + b.width > 1430 || b.y < 10 || b.y + b.height > 930;
                    })
                    .map((t) => t.textContent),
            );
            if (errors.length) throw Error(JSON.stringify(errors));
            const data = await page.pdf({
                path: 'Docs/diagrams/TaskFlow.' + lang + '.pdf',
                printBackground: true,
                preferCSSPageSize: true,
            });
            const pages = Array.from(data.toString('latin1').matchAll(/\/Type\s*\/Page\b/g)).length;
            console.log(lang, pages, data.length);
            if (pages !== 3) throw Error('Page count');
        }
    } finally {
        await browser.close();
    }
}
if (process.argv.includes('--pdf'))
    exportPdf().catch((e) => {
        console.error(e);
        process.exitCode = 1;
    });
