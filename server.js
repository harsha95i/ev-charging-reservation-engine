const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const Redis = require('ioredis');
const cors = require('cors');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const REDIS_URL = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
const redis = new Redis(REDIS_URL, {
  protocol: 2,
  maxRetriesPerRequest: 3,
  tls: REDIS_URL.startsWith('rediss://') ? {} : undefined
});

redis.on('connect', () => console.log(`[Redis] Connected to ${REDIS_URL.split('@').pop()}`));
redis.on('error', (err) => console.error('[Redis Error]', err.message));

const ACQUIRE_LOCK_LUA = `
  if redis.call("EXISTS", KEYS[1]) == 0 then
    redis.call("SET", KEYS[1], ARGV[1], "EX", tonumber(ARGV[2]))
    return 1
  else
    return 0
  end
`;

const RELEASE_LOCK_LUA = `
  if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
  else
    return 0
  end
`;

const bays = [
  { id: 'BAY-01', powerKw: 150, connector: 'CCS2', status: 'AVAILABLE', vehicleId: null, ttlRemaining: 0 },
  { id: 'BAY-02', powerKw: 150, connector: 'CCS2', status: 'AVAILABLE', vehicleId: null, ttlRemaining: 0 },
  { id: 'BAY-03', powerKw: 60,  connector: 'CHAdeMO', status: 'AVAILABLE', vehicleId: null, ttlRemaining: 0 },
  { id: 'BAY-04', powerKw: 60,  connector: 'Type-2', status: 'AVAILABLE', vehicleId: null, ttlRemaining: 0 }
];

let dynamicQueue = [
  { vehicleId: 'EV-AP37-101', soc: 14, waitMinutes: 12, etaDelay: 0, connector: 'CCS2' },
  { vehicleId: 'EV-TS09-408', soc: 42, waitMinutes: 18, etaDelay: 5, connector: 'CCS2' },
  { vehicleId: 'EV-AP16-772', soc: 28, waitMinutes: 6,  etaDelay: 0, connector: 'CHAdeMO' }
];

let metrics = {
  totalRequests: 0,
  locksGranted: 0,
  conflictsRejected: 0,
  lastBurstLatencyMs: 0
};

function computePriorityScore(v) {
  return Number(((100 - v.soc) * 1.5 + (v.waitMinutes * 2.0) - (v.etaDelay * 1.2)).toFixed(2));
}

function getRankedQueue() {
  return dynamicQueue
    .map(v => ({ ...v, priorityScore: computePriorityScore(v) }))
    .sort((a, b) => b.priorityScore - a.priorityScore);
}

app.post('/api/reserve', async (req, res) => {
  const start = performance.now();
  const { bayId = 'BAY-01', vehicleId = `EV-${Math.floor(Math.random() * 9000 + 1000)}`, ttlSeconds = 15 } = req.body;
  const lockKey = `lock:charger:${bayId}`;

  metrics.totalRequests++;

  try {
    const acquired = await redis.eval(ACQUIRE_LOCK_LUA, 1, lockKey, vehicleId, ttlSeconds);
    const latencyMs = Number((performance.now() - start).toFixed(2));
    metrics.lastBurstLatencyMs = latencyMs;

    if (acquired === 1) {
      metrics.locksGranted++;
      const bay = bays.find(b => b.id === bayId);
      if (bay) {
        bay.status = 'RESERVED';
        bay.vehicleId = vehicleId;
        bay.ttlRemaining = ttlSeconds;
      }
      io.emit('state_update', { bays, queue: getRankedQueue(), metrics });
      return res.status(200).json({
        success: true,
        message: 'Atomic lock acquired',
        bayId,
        vehicleId,
        ttlSeconds,
        latencyMs
      });
    } else {
      metrics.conflictsRejected++;
      return res.status(409).json({
        success: false,
        message: 'Slot already locked (0% double-booking enforced)',
        bayId,
        latencyMs
      });
    }
  } catch (err) {
    return res.status(500).json({ success: false, error: err.message });
  }
});

app.post('/api/release', async (req, res) => {
  const { bayId, vehicleId } = req.body;
  const lockKey = `lock:charger:${bayId}`;

  const released = await redis.eval(RELEASE_LOCK_LUA, 1, lockKey, vehicleId);
  const bay = bays.find(b => b.id === bayId);
  if (bay && (released === 1 || !vehicleId)) {
    await redis.del(lockKey);
    bay.status = 'AVAILABLE';
    bay.vehicleId = null;
    bay.ttlRemaining = 0;
  }
  io.emit('state_update', { bays, queue: getRankedQueue(), metrics });
  res.json({ success: true, released });
});

app.post('/api/queue', (req, res) => {
  const { vehicleId, soc, waitMinutes, etaDelay, connector = 'CCS2' } = req.body;
  dynamicQueue.push({
    vehicleId: vehicleId || `EV-${Math.floor(Math.random() * 900 + 100)}`,
    soc: Number(soc ?? 25),
    waitMinutes: Number(waitMinutes ?? 5),
    etaDelay: Number(etaDelay ?? 0),
    connector
  });
  io.emit('state_update', { bays, queue: getRankedQueue(), metrics });
  res.status(201).json({ success: true, queue: getRankedQueue() });
});

app.post('/api/reset', async (req, res) => {
  for (const bay of bays) {
    await redis.del(`lock:charger:${bay.id}`);
    bay.status = 'AVAILABLE';
    bay.vehicleId = null;
    bay.ttlRemaining = 0;
  }
  metrics = { totalRequests: 0, locksGranted: 0, conflictsRejected: 0, lastBurstLatencyMs: 0 };
  io.emit('state_update', { bays, queue: getRankedQueue(), metrics });
  res.json({ success: true, message: 'All Redis locks and metrics cleared' });
});

setInterval(async () => {
  let changed = false;
  for (const bay of bays) {
    if (bay.status === 'RESERVED') {
      const ttl = await redis.ttl(`lock:charger:${bay.id}`);
      if (ttl <= 0) {
        bay.status = 'AVAILABLE';
        bay.vehicleId = null;
        bay.ttlRemaining = 0;
        changed = true;
      } else if (bay.ttlRemaining !== ttl) {
        bay.ttlRemaining = ttl;
        changed = true;
      }
    }
  }
  if (changed) {
    io.emit('state_update', { bays, queue: getRankedQueue(), metrics });
  }
}, 1000);

io.on('connection', (socket) => {
  socket.emit('state_update', { bays, queue: getRankedQueue(), metrics });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`[Server] EV Charging Engine live on http://localhost:${PORT}`);
});
