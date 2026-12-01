import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';

const [url, runArg = '5', articleArg = '1'] = process.argv.slice(2);
const runs = Number(runArg);
const articleCount = Number(articleArg);
if (!url || !Number.isInteger(runs) || runs < 1 || runs > 20 ||
    !Number.isInteger(articleCount) || articleCount < 1 || articleCount > 100) {
  console.error('Usage: node scripts/benchmark_v1_two_vm.mjs <API URL> [runs:1-20] [articles per file:1-100]');
  process.exit(2);
}

const base = new URL(url);
const runId = `bench-two-vm-${randomUUID()}`;
const pollMs = 1000;
const visibilityTimeoutMs = 120_000;

async function request(path, expected, options = {}) {
  const response = await fetch(new URL(path, base), {
    signal: AbortSignal.timeout(15_000),
    ...options,
  });
  if (response.status !== expected) {
    throw new Error(`${path}: HTTP ${response.status}, expected ${expected}`);
  }
  return response;
}

function summary(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const mean = values.reduce((total, value) => total + value, 0) / values.length;
  const middle = Math.floor(sorted.length / 2);
  const median = sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
  const squaredDifferences = values.reduce((total, value) => total + (value - mean) ** 2, 0);
  return {
    min: sorted[0], median, mean, max: sorted.at(-1),
    sampleStdDev: values.length > 1 ? Math.sqrt(squaredDifferences / (values.length - 1)) : null,
  };
}

await (await request('/health', 200)).json();
await (await request('/articles?limit=1', 200)).json();
const results = [];
for (let run = 1; run <= runs; run++) {
  const articles = Array.from({ length: articleCount }, (_, index) => ({
    article_id: `${runId}-${run}-${index + 1}`,
    title: `Two-VM benchmark ${run}/${index + 1}`,
    source: 'benchmark',
    category: 'test',
  }));
  const body = new FormData();
  body.append('files', new Blob([JSON.stringify(articles)], { type: 'application/json' }), `${runId}-${run}.json`);
  const sentAt = new Date().toISOString();
  const started = performance.now();
  const acceptedResponse = await request('/upload-files', 202, { method: 'POST', body });
  const acceptedBody = await acceptedResponse.json();
  const accepted = performance.now();
  const acceptedAt = new Date().toISOString();
  const s3Key = acceptedBody.files[0].s3_key;
  const query = new URLSearchParams(articles.map(article => ['article_id', article.article_id]));
  const deadline = accepted + visibilityTimeoutMs;
  let visible;
  while (performance.now() < deadline) {
    const remaining = Math.ceil(deadline - performance.now());
    if (remaining <= 0) break;
    const response = await request(`/api/dashboard/visible?${query}`, 200, {
      signal: AbortSignal.timeout(Math.min(15_000, remaining)),
    });
    const rows = (await response.json()).articles;
    const byId = new Map(rows.map(row => [row.article_id, row]));
    if (rows.length === articleCount && articles.every(article => {
      const actual = byId.get(article.article_id);
      return actual && actual.title === article.title && actual.source === article.source && actual.category === article.category;
    })) {
      visible = performance.now();
      break;
    }
    await sleep(Math.max(0, Math.min(pollMs, deadline - performance.now())));
  }
  if (visible === undefined) throw new Error(`Run ${run}: expected articles not visible after ${visibilityTimeoutMs} ms; s3_key=${s3Key}`);

  const result = {
    runId, run, articleCount, sentAt, acceptedAt, visibleAt: new Date().toISOString(),
    s3Key, uploadMs: accepted - started, acceptedToVisibleMs: visible - accepted,
    endToEndMs: visible - started, serverTiming: acceptedResponse.headers.get('Server-Timing'),
  };
  results.push(result);
  console.log(JSON.stringify(result));
}

console.log(JSON.stringify({
  runId, completedRuns: results.length, articlesPerFile: articleCount, pollMs,
  uploadMs: summary(results.map(row => row.uploadMs)),
  acceptedToVisibleMs: summary(results.map(row => row.acceptedToVisibleMs)),
  endToEndMs: summary(results.map(row => row.endToEndMs)),
}));
