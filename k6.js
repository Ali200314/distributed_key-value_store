
import http from 'k6/http';
import { Trend } from 'k6/metrics';
import { check } from 'k6';

const strongLatency = new Trend('strong_latency', true);
const eventualLatency = new Trend('eventual_latency', true);

export const options = {
    scenarios: {
        strong: {
            executor: 'constant-arrival-rate',
            rate: 100000,
            timeUnit: '1s',
            duration: '30s',
            preAllocatedVUs: 1000,
            maxVUs: 1000,
            exec: 'readStrong',
            startTime: '0s',
        },
        eventual: {
            executor: 'constant-arrival-rate',
            rate: 100000,
            timeUnit: '1s',
            duration: '30s',
            preAllocatedVUs: 1000,
            maxVUs: 1000,
            exec: 'readEventual',
            startTime: '130s',
        },
    },
};

export function readStrong() {
    const res = http.get('http://127.0.0.1:8070/values/hello?consistency=strong');
    strongLatency.add(res.timings.duration);
    check(res, { 'strong read OK': (r) => r.status === 200 });
}

export function readEventual() {
    const res = http.get('http://127.0.0.1:8070/values/hello?consistency=eventual');
    eventualLatency.add(res.timings.duration);
    check(res, { 'eventual read OK': (r) => r.status === 200 });
}

export function handleSummary(data) {
    const strongP99 = data.metrics.strong_latency.values['p(99)'];
    const eventualP99 = data.metrics.eventual_latency.values['p(99)'];
    const delta = strongP99 - eventualP99;
    const improvementPercent = (delta / strongP99) * 100;

    const result = {
        strong_p99_ms: strongP99,
        eventual_p99_ms: eventualP99,
        delta_ms: delta,
        improvement_percent: improvementPercent,
        precondition_strong_ge_80ms: strongP99 >= 80,
        nfr3_pass: strongP99 >= 80 && improvementPercent >= 10,
    };

    console.log(`Strong p99: ${strongP99.toFixed(2)} ms`);
    console.log(`Eventual p99: ${eventualP99.toFixed(2)} ms`);

    return {
        stdout: JSON.stringify(result, null, 2),
        'nfr3-result.json': JSON.stringify(result, null, 2),
    };
}
