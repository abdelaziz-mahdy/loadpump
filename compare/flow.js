// flow.jsonl for k6.
import http from 'k6/http';
import { check } from 'k6';

const host = 'http://lp-server:8000';
const json = { 'Content-Type': 'application/json' };
let auth;

export default function () {
  if (!auth) {
    const r = http.post(`${host}/login`, JSON.stringify({ name: `user${__VU}` }), { headers: json });
    auth = { Authorization: `Bearer ${r.json('token')}` };
  }
  const made = http.post(`${host}/items`, JSON.stringify({ title: `turn ${__ITER}` }), { headers: { ...json, ...auth } });
  check(made, { created: (r) => r.status === 201 });
  const got = http.get(`${host}/items/${made.json('id')}`, { headers: auth });
  check(got, { read: (r) => r.status === 200 });
}
