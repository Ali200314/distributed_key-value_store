import http from 'k6/http';
import { Trend } from 'k6/metrics';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8070';
const KEY = __ENV.KEY || 'hello';
const RATE = Number(__ENV.RATE) || 50000;
const DURATION = __ENV.DURATION || '30s';
const COOLDOWN = 100;
const PRE_ALLOCATED_VUS = Number(__ENV.VUS) || 300;
const MAX_VUS = Number(__ENV.MAX_VUS) || 300;

export const strongLatency = new Trend('strong_latency', true);
export const eventualLatency = new Trend('eventual_latency', true);

const durationSeconds = Number(DURATION.replace('s', ''));

export const options = {
    scenarios: {
        strong: {
            executor: 'constant-arrival-rate',
            rate: RATE,
            timeUnit: '1s',
            duration: DURATION,
            preAllocatedVUs: PRE_ALLOCATED_VUS,
            maxVUs: MAX_VUS,
            exec: 'readStrong',
            startTime: '0s',
        },
        eventual: {
            executor: 'constant-arrival-rate',
            rate: RATE,
            timeUnit: '1s',
            duration: DURATION,
            preAllocatedVUs: PRE_ALLOCATED_VUS,
            maxVUs: MAX_VUS,
            exec: 'readEventual',
            startTime: `${durationSeconds + COOLDOWN}s`,
        },
    },
};

export function setup() {
    const res = http.put(`${BASE_URL}/values/${KEY}`, JSON.stringify({ value: 'nfr3' }), {
        headers: { 'Content-Type': 'application/json' },
    });
    check(res, { 'setup PUT succeeded': (r) => r.status === 204 || r.status === 200 });
}

export function readStrong() {
    const res = http.get(`${BASE_URL}/values/${KEY}?consistency=strong`);
    strongLatency.add(res.timings.duration);
    check(res, { 'strong read OK': (r) => r.status === 200 });
}

export function readEventual() {
    const res = http.get(`${BASE_URL}/values/${KEY}?consistency=eventual`);
    eventualLatency.add(res.timings.duration);
    check(res, { 'eventual read OK': (r) => r.status === 200 });
}

export function handleSummary(data) {
    const strongP99 = data.metrics.strong_latency.values['p(99)'];
    const eventualP99 = data.metrics.eventual_latency.values['p(99)'];
    const delta = strongP99 - eventualP99;

    const result = {
        strong_p99_ms: strongP99,
        eventual_p99_ms: eventualP99,
        delta_ms: delta,
        precondition_strong_ge_80ms: strongP99 >= 80,
        nfr3_pass: strongP99 >= 80 && delta >= 20,
    };

    console.log(
        `\nNFR3 result\n` +
        `  strong p99:   ${strongP99.toFixed(1)} ms\n` +
        `  eventual p99: ${eventualP99.toFixed(1)} ms\n` +
        `  delta:        ${delta.toFixed(1)} ms\n` +
        `  precondition (strong >= 80ms): ${result.precondition_strong_ge_80ms}\n` +
        `  NFR3 PASS: ${result.nfr3_pass}\n`
    );

    return {
        stdout: JSON.stringify(result, null, 2),
        'nfr3-result.json': JSON.stringify(result, null, 2),
    };
}