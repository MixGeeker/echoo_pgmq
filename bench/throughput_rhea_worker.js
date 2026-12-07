'use strict';
// High-throughput asynchronous AMQP 1.0 worker (producer or consumer) over mTLS + SASL EXTERNAL.
// Enforces durable=true, commit-before-ACCEPTED, consumer rcv-settle-mode=SECOND,
// full-byte payload validation, exact BitSet ID accounting, and reservoir latency sampling.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const readline = require('node:readline');
const zlib = require('node:zlib');

function parseArgs(argv) {
    const opts = {};
    for (let i = 0; i < argv.length; i += 1) {
        const arg = argv[i];
        if (!arg.startsWith('--')) continue;
        const key = arg.slice(2);
        const val = argv[i + 1];
        if (val === undefined || val.startsWith('--')) {
            opts[key] = true;
        } else {
            opts[key] = val;
            i += 1;
        }
    }
    return opts;
}

function loadRhea(explicitNodePath) {
    const candidates = [];
    if (explicitNodePath) {
        candidates.push(path.join(explicitNodePath, 'rhea'));
        candidates.push(explicitNodePath);
    }
    if (process.env.ECHOO_NODE_PATH) {
        candidates.push(path.join(process.env.ECHOO_NODE_PATH, 'rhea'));
        candidates.push(process.env.ECHOO_NODE_PATH);
    }
    candidates.push(path.resolve(__dirname, '../tests/interop/node_modules/rhea'));
    candidates.push('/tmp/repo/tests/interop/node_modules/rhea');
    candidates.push('rhea');
    let lastErr;
    for (const candidate of candidates) {
        try {
            return require(candidate);
        } catch (err) {
            lastErr = err;
        }
    }
    throw new Error(`Unable to load rhea module (checked ${candidates.join(', ')}): ${lastErr}`);
}

function fnv1a32(str) {
    let h = 0x811c9dc5;
    for (let i = 0; i < str.length; i += 1) {
        h ^= str.charCodeAt(i);
        h = Math.imul(h, 0x01000193) >>> 0;
    }
    return h >>> 0;
}

class GrowableBitSet {
    constructor(initialBits = 4096) {
        this.bytes = new Uint8Array(Math.ceil(initialBits / 8));
        this.maxBit = -1;
        this.count = 0;
    }
    set(bit) {
        const byteIdx = bit >>> 3;
        if (byteIdx >= this.bytes.length) {
            const nextLen = Math.max(this.bytes.length * 2, byteIdx + 4096);
            const next = new Uint8Array(nextLen);
            next.set(this.bytes);
            this.bytes = next;
        }
        const mask = 1 << (bit & 7);
        const already = (this.bytes[byteIdx] & mask) !== 0;
        if (!already) {
            this.bytes[byteIdx] |= mask;
            this.count += 1;
            if (bit > this.maxBit) this.maxBit = bit;
        }
        return already;
    }
    toCompressedBase64() {
        const usedLen = this.maxBit < 0 ? 0 : ((this.maxBit >>> 3) + 1);
        return zlib.deflateSync(this.bytes.subarray(0, usedLen)).toString('base64');
    }
}

class Reservoir {
    constructor(capacity = 50000, seed = 1) {
        this.capacity = capacity;
        this.samples = [];
        this.seen = 0;
        this.sumUs = 0;
        this.minUs = Infinity;
        this.maxUs = 0;
        this.rng = (seed >>> 0) || 1;
    }
    nextRand() {
        // xorshift32
        let x = this.rng;
        x ^= x << 13;
        x ^= x >>> 17;
        x ^= x << 5;
        this.rng = x >>> 0;
        return this.rng;
    }
    add(us) {
        const v = us < 0 ? 0 : Math.round(us * 10) / 10;
        this.seen += 1;
        this.sumUs += v;
        if (v < this.minUs) this.minUs = v;
        if (v > this.maxUs) this.maxUs = v;
        if (this.samples.length < this.capacity) {
            this.samples.push(v);
        } else {
            const idx = this.nextRand() % this.seen;
            if (idx < this.capacity) {
                this.samples[idx] = v;
            }
        }
    }
    summary() {
        return {
            count: this.seen,
            sum_us: this.sumUs,
            min_us: this.seen > 0 ? this.minUs : null,
            max_us: this.seen > 0 ? this.maxUs : null,
            samples_us: this.samples,
        };
    }
}

function emit(obj, cb) {
    const line = JSON.stringify(obj) + '\n';
    if (cb) {
        process.stdout.write(line, cb);
    } else {
        process.stdout.write(line);
    }
}

const opts = parseArgs(process.argv.slice(2));
const role = opts.role;
assert(role === 'producer' || role === 'consumer', 'invalid --role');
const workerIdx = Number(opts.index);
const queue = opts.queue;
const url = new URL(opts.url);
assert.equal(url.protocol, 'amqps:', 'amqps:// URL required');
const certDir = opts['cert-dir'];
const runId = opts['run-id'];
const runMagic = fnv1a32(runId);
const payloadBytes = Number(opts['payload-bytes']);
assert(Number.isInteger(payloadBytes) && payloadBytes >= 24, 'payload-bytes must be >= 24');
const windowSize = Number(opts.window);
assert(Number.isInteger(windowSize) && windowSize >= 1, 'window must be >= 1');
const targetCount = opts['target-count'] !== undefined ? Number(opts['target-count']) : 0;
const reservoirCap = opts['reservoir-cap'] !== undefined ? Number(opts['reservoir-cap']) : 10000;

const rhea = loadRhea(opts['node-path']);

const templateBuf = Buffer.allocUnsafe(payloadBytes);
for (let i = 0; i < payloadBytes; i += 1) {
    templateBuf[i] = (i * 131 + 17) & 0xff;
}
const expectedTail = templateBuf.subarray(24);

const container = rhea.create_container();
let connection = null;
let sender = null;
let receiver = null;
let failure = null;
let expectedClose = false;
let finished = false;
let started = false;
let draining = false;
let measureStartNs = 0n;
let measureEndNs = 0n;

// Producer state
let nextSeq = 0;
let pubInFlight = 0;
let pubAttempted = 0;
let pubAccepted = 0;
let pubRejected = 0;
let pubMeasuredAccepted = 0;
let pubFirstAcceptedNs = 0n;
let pubLastAcceptedNs = 0n;
const pubInFlightMap = new Map(); // tagKey -> { seq, sendNs }
const pubAcceptedBits = new GrowableBitSet();
const pubLatReservoir = new Reservoir(reservoirCap, 10007 + workerIdx * 97);

// Consumer state
let consReceivedTotal = 0;
let consReceivedUnique = 0;
let consDuplicateReceived = 0;
let consSettledTotal = 0;
let consSettledUnique = 0;
let consMeasuredSettledUnique = 0;
let consCorruptCount = 0;
let consPendingCredit = 0;
let consFirstRecvNs = 0n;
let consLastSettledNs = 0n;
let lastReportedSettled = -1;
const creditBatch = Math.max(1, Math.min(32, Math.floor(windowSize / 4)));
const consRecvBitsByProd = new Map(); // prodIdx -> GrowableBitSet
const consSettledBitsByProd = new Map(); // prodIdx -> GrowableBitSet
const e2eRecvReservoir = new Reservoir(reservoirCap, 20011 + workerIdx * 131);
const e2eSettledReservoir = new Reservoir(reservoirCap, 30013 + workerIdx * 173);

function getBitSet(map, prodIdx) {
    let bs = map.get(prodIdx);
    if (!bs) {
        bs = new GrowableBitSet();
        map.set(prodIdx, bs);
    }
    return bs;
}

function fail(err) {
    if (failure) return;
    failure = err instanceof Error ? err : new Error(String(err));
    expectedClose = true;
    try {
        if (connection) connection.close();
    } catch (_) {}
    emit({ event: 'error', role, index: workerIdx, error: String(failure.stack || failure.message || failure) }, () => {
        process.exit(1);
    });
    setTimeout(() => process.exit(1), 500).unref();
}

for (const ev of ['connection_error', 'session_error', 'sender_error', 'receiver_error', 'protocol_error', 'error']) {
    container.on(ev, ctx => {
        const e = ctx.error || ctx.receiver?.error || ctx.sender?.error || ctx.session?.error || ctx.connection?.error || ev;
        fail(new Error(`${ev}: ${e?.description || e?.message || String(e)}`));
    });
}
container.on('disconnected', ctx => {
    if (!expectedClose) {
        fail(new Error(`unexpected disconnect: ${ctx.error?.description || ctx.error?.message || ctx.error || 'unknown'}`));
    }
});

let stopTimer = null;
let progressTimer = null;

function buildDonePayload() {
    if (role === 'producer') {
        return {
            event: 'done',
            role: 'producer',
            index: workerIdx,
            queue,
            attempted: pubAttempted,
            accepted: pubAccepted,
            rejected: pubRejected,
            measured_accepted: pubMeasuredAccepted,
            first_accepted_ns: pubFirstAcceptedNs.toString(),
            last_accepted_ns: pubLastAcceptedNs.toString(),
            accepted_bitmap_b64: pubAcceptedBits.toCompressedBase64(),
            publish_latency: pubLatReservoir.summary(),
            socket_bytes_read: connection?.socket?.bytesRead ?? 0,
            socket_bytes_written: connection?.socket?.bytesWritten ?? 0,
        };
    }
    const recvBitmaps = {};
    for (const [pIdx, bs] of consRecvBitsByProd.entries()) {
        recvBitmaps[String(pIdx)] = bs.toCompressedBase64();
    }
    const settledBitmaps = {};
    for (const [pIdx, bs] of consSettledBitsByProd.entries()) {
        settledBitmaps[String(pIdx)] = bs.toCompressedBase64();
    }
    return {
        event: 'done',
        role: 'consumer',
        index: workerIdx,
        queue,
        received_total: consReceivedTotal,
        received_unique: consReceivedUnique,
        duplicate_received: consDuplicateReceived,
        settled_total: consSettledTotal,
        settled_unique: consSettledUnique,
        measured_settled_unique: consMeasuredSettledUnique,
        corrupt_count: consCorruptCount,
        first_recv_ns: consFirstRecvNs.toString(),
        last_settled_ns: consLastSettledNs.toString(),
        received_bitmaps_b64: recvBitmaps,
        settled_bitmaps_b64: settledBitmaps,
        e2e_recv_latency: e2eRecvReservoir.summary(),
        e2e_settled_latency: e2eSettledReservoir.summary(),
        socket_bytes_read: connection?.socket?.bytesRead ?? 0,
        socket_bytes_written: connection?.socket?.bytesWritten ?? 0,
    };
}

function finishAndExit() {
    if (finished || failure) return;
    finished = true;
    if (stopTimer) clearTimeout(stopTimer);
    if (progressTimer) clearInterval(progressTimer);
    expectedClose = true;
    const payload = buildDonePayload();
    let emitted = false;
    const emitAndExit = () => {
        if (emitted) return;
        emitted = true;
        emit(payload, () => process.exit(0));
    };
    const closeTimeout = setTimeout(emitAndExit, 3000);
    closeTimeout.unref();
    if (connection && !connection.is_closed()) {
        connection.once('connection_close', () => {
            clearTimeout(closeTimeout);
            emitAndExit();
        });
        try {
            connection.close();
        } catch (_) {
            clearTimeout(closeTimeout);
            emitAndExit();
        }
    } else {
        clearTimeout(closeTimeout);
        emitAndExit();
    }
}

let pubStopping = false;

function maybeFinishProducer() {
    if (!pubStopping || pubInFlight > 0) return;
    finishAndExit();
}

function effectiveSendCredit() {
    if (!sender || !sender.sendable()) return 0;
    const out = sender.session && sender.session.outgoing;
    const pending = out ? Math.max(0, out.next_delivery_id - out.next_pending_delivery) : 0;
    return Math.max(0, sender.credit - pending);
}

function pumpSend() {
    if (role !== 'producer' || !started || pubStopping || failure) return;
    while (pubInFlight < windowSize && effectiveSendCredit() > 0) {
        const nowNs = process.hrtime.bigint();
        if (targetCount > 0) {
            if (nextSeq >= targetCount) {
                pubStopping = true;
                break;
            }
        } else if (nowNs >= measureEndNs) {
            pubStopping = true;
            break;
        }
        const seq = nextSeq;
        nextSeq += 1;
        const msgId = `${runId}:${workerIdx}:${seq}`;
        const body = Buffer.allocUnsafe(payloadBytes);
        templateBuf.copy(body);
        body.writeBigInt64LE(nowNs, 0);
        body.writeUInt32LE(runMagic, 8);
        body.writeUInt32LE(workerIdx, 12);
        body.writeBigInt64LE(BigInt(seq), 16);

        const tagBuf = Buffer.allocUnsafe(4);
        tagBuf.writeUInt32LE(seq >>> 0, 0);
        pubInFlightMap.set(seq, { seq, sendNs: nowNs });
        pubInFlight += 1;
        pubAttempted += 1;

        sender.send({
            message_id: msgId,
            body: rhea.message.data_section(body),
            durable: true,
        }, tagBuf);
    }
    if (pubStopping) {
        maybeFinishProducer();
    }
}

container.on('sendable', () => {
    if (role === 'producer') pumpSend();
});

container.on('accepted', ctx => {
    if (role !== 'producer') return;
    const tagBuf = ctx.delivery.tag;
    if (!tagBuf || tagBuf.length !== 4) {
        return fail(new Error('unexpected delivery tag in producer accepted'));
    }
    const seq = tagBuf.readUInt32LE(0);
    const rec = pubInFlightMap.get(seq);
    if (!rec) {
        return fail(new Error(`unknown accepted delivery seq=${seq}`));
    }
    pubInFlightMap.delete(seq);
    pubInFlight -= 1;
    pubAccepted += 1;
    pubAcceptedBits.set(seq);

    const nowNs = process.hrtime.bigint();
    if (pubFirstAcceptedNs === 0n) pubFirstAcceptedNs = nowNs;
    pubLastAcceptedNs = nowNs;

    if (targetCount > 0 || (nowNs >= measureStartNs && nowNs < measureEndNs)) {
        pubMeasuredAccepted += 1;
    }
    if (targetCount > 0 || (rec.sendNs >= measureStartNs && rec.sendNs < measureEndNs)) {
        pubLatReservoir.add(Number(nowNs - rec.sendNs) / 1000);
    }

    if (pubStopping) {
        maybeFinishProducer();
    } else {
        pumpSend();
    }
});

container.on('rejected', ctx => {
    if (role === 'producer') {
        pubRejected += 1;
        fail(new Error(`publish rejected: ${ctx.delivery?.remote_state?.error?.description || 'rejected'}`));
    }
});

container.on('released', () => {
    if (role === 'producer') {
        fail(new Error('publish released unexpectedly'));
    }
});

container.on('modified', () => {
    if (role === 'producer') {
        fail(new Error('publish modified unexpectedly'));
    }
});

container.on('message', ctx => {
    if (role !== 'consumer' || failure) return;
    const recvNs = process.hrtime.bigint();
    if (consFirstRecvNs === 0n) consFirstRecvNs = recvNs;
    if (ctx.delivery.remote_settled) {
        return fail(new Error('server delivered pre-settled message'));
    }
    const msgId = String(ctx.message.message_id || '');
    const parts = msgId.split(':');
    if (parts.length !== 3 || parts[0] !== runId) {
        consCorruptCount += 1;
        return fail(new Error(`unexpected message_id=${msgId}, expected runId=${runId}`));
    }
    const prodIdx = Number(parts[1]);
    const seq = Number(parts[2]);
    if (!Number.isInteger(prodIdx) || prodIdx < 0 || !Number.isInteger(seq) || seq < 0) {
        consCorruptCount += 1;
        return fail(new Error(`malformed message_id=${msgId}`));
    }
    const body = ctx.message.body?.content;
    if (!Buffer.isBuffer(body) || body.length !== payloadBytes) {
        consCorruptCount += 1;
        return fail(new Error(`payload length mismatch for ${msgId}: got ${body?.length}, expected ${payloadBytes}`));
    }
    const sendNs = body.readBigInt64LE(0);
    const magic = body.readUInt32LE(8);
    const bodyProd = body.readUInt32LE(12);
    const bodySeq = Number(body.readBigInt64LE(16));
    if (magic !== runMagic || bodyProd !== prodIdx || bodySeq !== seq ||
        Buffer.compare(body.subarray(24), expectedTail) !== 0) {
        consCorruptCount += 1;
        return fail(new Error(`payload corruption detected for ${msgId}`));
    }

    consReceivedTotal += 1;
    const recvBs = getBitSet(consRecvBitsByProd, prodIdx);
    const dup = recvBs.set(seq);
    if (dup) {
        consDuplicateReceived += 1;
    } else {
        consReceivedUnique += 1;
        if (targetCount > 0 || (sendNs >= measureStartNs && sendNs < measureEndNs)) {
            e2eRecvReservoir.add(Number(recvNs - sendNs) / 1000);
        }
    }

    ctx.delivery.context = { prodIdx, seq, sendNs };
    ctx.delivery.accept();
});

container.on('settled', ctx => {
    if (role !== 'consumer' || !ctx.receiver || failure) return;
    const settledNs = process.hrtime.bigint();
    const meta = ctx.delivery.context;
    if (!meta) {
        return fail(new Error('consumer settled delivery missing context'));
    }
    if (!ctx.delivery.remote_settled || ctx.delivery.remote_state?.constructor?.composite_type !== 'accepted') {
        return fail(new Error('consumer settlement did not carry remote accepted state'));
    }
    // Complete AMQP 1.0 rcv-settle-mode=SECOND handshake locally so rhea frees
    // the delivery from its 2048-slot session incoming buffer.
    ctx.delivery.update(true);
    consSettledTotal += 1;
    consLastSettledNs = settledNs;
    const settledBs = getBitSet(consSettledBitsByProd, meta.prodIdx);
    const already = settledBs.set(meta.seq);
    if (!already) {
        consSettledUnique += 1;
        if (targetCount > 0 || (settledNs >= measureStartNs && settledNs < measureEndNs)) {
            consMeasuredSettledUnique += 1;
        }
        if (targetCount > 0 || (meta.sendNs >= measureStartNs && meta.sendNs < measureEndNs)) {
            e2eSettledReservoir.add(Number(settledNs - meta.sendNs) / 1000);
        }
    }
    consPendingCredit += 1;
    if (consPendingCredit >= creditBatch || draining) {
        receiver.add_credit(consPendingCredit);
        consPendingCredit = 0;
    }
});

function reportConsumerProgress(force = false) {
    if (role !== 'consumer' || finished || failure) return;
    if (force || consSettledUnique !== lastReportedSettled) {
        lastReportedSettled = consSettledUnique;
        emit({
            event: 'progress',
            role: 'consumer',
            index: workerIdx,
            settled_unique: consSettledUnique,
            received_unique: consReceivedUnique,
            last_settled_ns: consLastSettledNs.toString(),
        });
    }
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', line => {
    const trimmed = line.trim();
    if (!trimmed) return;
    let msg;
    try {
        msg = JSON.parse(trimmed);
    } catch (err) {
        return fail(new Error(`invalid control JSON: ${err}`));
    }
    if (msg.cmd === 'start') {
        measureStartNs = BigInt(msg.measure_start_ns || '0');
        measureEndNs = BigInt(msg.measure_end_ns || '0');
        started = true;
        if (role === 'producer') {
            if (targetCount === 0) {
                const remainMs = Math.max(1, Number((measureEndNs - process.hrtime.bigint()) / 1000000n) + 5);
                stopTimer = setTimeout(() => {
                    pubStopping = true;
                    maybeFinishProducer();
                }, remainMs);
            }
            pumpSend();
        } else {
            receiver.add_credit(windowSize);
            progressTimer = setInterval(() => reportConsumerProgress(false), 25);
            progressTimer.unref();
        }
    } else if (msg.cmd === 'drain') {
        draining = true;
        if (role === 'consumer' && receiver && consPendingCredit > 0) {
            receiver.add_credit(consPendingCredit);
            consPendingCredit = 0;
        }
        reportConsumerProgress(true);
    } else if (msg.cmd === 'stop') {
        finishAndExit();
    }
});

// Connect with mandatory mTLS + SNI + SASL EXTERNAL
const connectOptions = {
    transport: 'tls',
    host: url.hostname,
    port: Number(url.port),
    servername: url.hostname,
    rejectUnauthorized: true,
    minVersion: 'TLSv1.2',
    ca: fs.readFileSync(path.join(certDir, 'ca.pem')),
    cert: fs.readFileSync(path.join(certDir, 'client.pem')),
    key: fs.readFileSync(path.join(certDir, 'client.key')),
    enable_sasl_external: true,
    reconnect: false,
};

connection = container.connect(connectOptions);
connection.once('connection_open', () => {
    try {
        assert.equal(connection.socket.authorized, true, 'TLS certificate must be authorized');
        assert.equal(connection.socket.servername, url.hostname, 'TLS SNI must match hostname');
        const proto = connection.socket.getProtocol();
        assert(['TLSv1.2', 'TLSv1.3'].includes(proto), `unexpected TLS protocol: ${proto}`);
        const saslMech = connection.sasl_transport?.mechanism_name || 'direct';
        assert.equal(saslMech, 'EXTERNAL', `expected SASL EXTERNAL, got ${saslMech}`);
        if (typeof connection.socket.setNoDelay === 'function') {
            connection.socket.setNoDelay(true);
        }
        if (role === 'producer') {
            sender = connection.open_sender(queue);
            sender.once('sender_open', () => {
                emit({
                    event: 'ready',
                    role: 'producer',
                    index: workerIdx,
                    queue,
                    tls_protocol: proto,
                    sasl: saslMech,
                    now_ns: process.hrtime.bigint().toString(),
                });
            });
        } else {
            receiver = connection.open_receiver({
                source: { address: queue },
                credit_window: 0,
                autoaccept: false,
                autosettle: false,
                rcv_settle_mode: 1,
            });
            receiver.once('receiver_open', () => {
                if (receiver.remote.attach.rcv_settle_mode !== 1) {
                    return fail(new Error(`receiver settlement mode SECOND (1) required, got ${receiver.remote.attach.rcv_settle_mode}`));
                }
                emit({
                    event: 'ready',
                    role: 'consumer',
                    index: workerIdx,
                    queue,
                    tls_protocol: proto,
                    sasl: saslMech,
                    rcv_settle_mode: receiver.remote.attach.rcv_settle_mode,
                    now_ns: process.hrtime.bigint().toString(),
                });
            });
        }
    } catch (err) {
        fail(err);
    }
});
