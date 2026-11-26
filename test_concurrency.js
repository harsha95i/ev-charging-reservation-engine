const TARGET_URL = process.env.TARGET_URL || 'http://localhost:3000';
const CONCURRENT_REQUESTS = 50;
const TARGET_BAY = 'BAY-01';

async function runConcurrencyTest() {
  console.log(`\n=============================================================`);
  console.log(` HIGH-CONCURRENCY RACE CONDITION BENCHMARK`);
  console.log(` Target: ${TARGET_URL}/api/reserve | Bay: ${TARGET_BAY}`);
  console.log(` Simultaneous Burst Size: ${CONCURRENT_REQUESTS} requests`);
  console.log(`=============================================================\n`);

  await fetch(`${TARGET_URL}/api/reset`, { method: 'POST' });

  const requests = Array.from({ length: CONCURRENT_REQUESTS }, (_, idx) => {
    const vehicleId = `BURST-EV-${String(idx + 1).padStart(2, '0')}`;
    return fetch(`${TARGET_URL}/api/reserve`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ bayId: TARGET_BAY, vehicleId, ttlSeconds: 15 })
    }).then(async (res) => ({
      status: res.status,
      body: await res.json()
    }));
  });

  const t0 = performance.now();
  const results = await Promise.all(requests);
  const totalTimeMs = (performance.now() - t0).toFixed(2);

  const winners = results.filter(r => r.status === 200);
  const rejected = results.filter(r => r.status === 409);
  const errors = results.filter(r => r.status !== 200 && r.status !== 409);

  console.log(`Total Burst Execution Time : ${totalTimeMs} ms`);
  console.log(`Locks Granted (HTTP 200)   : ${winners.length}`);
  console.log(`Conflicts Rejected (409)   : ${rejected.length}`);
  console.log(`System Errors              : ${errors.length}`);
  console.log(`Double-Booking Rate        : ${winners.length === 1 ? '0.0% (PASS - STRICT LINEARIZABILITY)' : 'FAIL'}`);

  if (winners.length === 1) {
    console.log(`\nWinning Vehicle            : ${winners[0].body.vehicleId}`);
    console.log(`Redis Lock Acquisition     : ${winners[0].body.latencyMs} ms`);
    console.log(`TTL Auto-Recycle Window    : ${winners[0].body.ttlSeconds} seconds\n`);
  }
}

runConcurrencyTest().catch(console.error);
