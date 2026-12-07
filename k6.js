import http from 'k6/http';

export const options = {
    scenarios: {
        constant_load: {
            executor: 'constant-arrival-rate',
            rate: 500,
            timeUnit: '1s',
            duration: '10s',
            preAllocatedVUs: 300,
            maxVUs: 1000,
        },
    },
};

export default function () {
    http.get('http://127.0.0.1:8070/values/hello');
}