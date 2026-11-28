const express = require('express');
const multer = require('multer');
const fs = require('fs');
const path = require('path');
const login = require('@dongdev/fca-unofficial');

const app = express();
const PORT = process.env.PORT || 5000;

// ---------------- Multer Setup ----------------
const uploadDir = path.join(__dirname, 'uploads');
if (!fs.existsSync(uploadDir)) fs.mkdirSync(uploadDir, { recursive: true });

const storage = multer.diskStorage({
  destination: (req, file, cb) => cb(null, uploadDir),
  filename: (req, file, cb) =>
    cb(null, Date.now() + '-' + file.originalname.replace(/\s+/g, '_'))
});
const upload = multer({ storage });

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ---------------- Global State ----------------
let state = {
  isRunning: false,
  status: 'IDLE',
  logs: [],
  totalSent: 0,
  totalFailed: 0,
  stopRequested: false
};

function addLog(msg, type = 'info') {
  const time = new Date().toLocaleTimeString();
  const icons = { success: '✅', error: '❌', warn: '⚠️', info: 'ℹ️' };
  const line = `[${time}] ${icons[type] || ''} ${msg}`;
  state.logs.push({ line, type });
  if (state.logs.length > 200) state.logs.shift();
  console.log(line);
}

function sleep(ms) {
  return new Promise(r => setTimeout(r, ms));
}

// ---------------- Cookie Parsing ----------------
function parseCookiePool(rawPool) {
  if (!rawPool || !rawPool.trim()) return [];
  const parts = rawPool.split('---').map(p => p.trim()).filter(Boolean);
  const parsed = [];
  for (const part of parts) {
    try {
      // Try JSON AppState
      const json = JSON.parse(part);
      if (Array.isArray(json) && json.length > 0) {
        parsed.push({ type: 'appstate', value: json });
        continue;
      }
    } catch (_) {
      // Not JSON
    }
    // Try string cookie
    if (/c_user=/.test(part) && /xs=/.test(part)) {
      parsed.push({ type: 'string', value: part });
    } else {
      addLog(`Skipped invalid cookie block (missing c_user/xs)`, 'warn');
    }
  }
  return parsed;
}

// Convert string cookie -> appState array (best effort)
function stringCookieToAppState(cookieStr) {
  const pairs = cookieStr.split(';').map(s => s.trim()).filter(Boolean);
  const arr = [];
  for (const pair of pairs) {
    const idx = pair.indexOf('=');
    if (idx === -1) continue;
    const key = pair.slice(0, idx).trim();
    const value = pair.slice(idx + 1).trim();
    arr.push({
      key,
      value,
      domain: 'facebook.com',
      path: '/',
      hostOnly: false,
      creation: new Date().toISOString(),
      lastAccessed: new Date().toISOString()
    });
  }
  return arr;
}

// ---------------- Login with timeout ----------------
function loginWithTimeout(appState, timeoutMs = 10000) {
  return new Promise((resolve, reject) => {
    let done = false;
    const timer = setTimeout(() => {
      if (!done) {
        done = true;
        reject(new Error('Login timeout (10s) - IP blocked or cookie dead'));
      }
    }, timeoutMs);

    login({ appState, forceLogin: true }, (err, api) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      if (err) return reject(err);
      resolve(api);
    });
  });
}

// ---------------- Send one message with retry ----------------
async function sendOne(api, threadID, text) {
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      await new Promise((resolve, reject) => {
        api.sendMessage(text, threadID, (err, info) => {
          if (err) return reject(err);
          resolve(info);
        });
      });
      return { ok: true };
    } catch (err) {
      const msg = (err && err.message) || String(err);
      if (attempt < 2 && /MQTT|temporary|timeout|ECONN/i.test(msg)) {
        addLog(`Retry (attempt ${attempt + 1}) after error: ${msg}`, 'warn');
        await sleep(1500);
        continue;
      }
      return { ok: false, error: msg };
    }
  }
  return { ok: false, error: 'Unknown' };
}

// ---------------- Main sending loop ----------------
async function runBulkSend({ cookies, threadID, delaySec, senderName, messageLines }) {
  let cookieIndex = 0;
  let lineIndex = 0;
  let api = null;

  while (cookieIndex < cookies.length && lineIndex < messageLines.length) {
    if (state.stopRequested) {
      addLog('Stop requested by user.', 'warn');
      break;
    }

    // Login if no api or needs switch
    if (!api) {
      const cookie = cookies[cookieIndex];
      addLog(`Attempting login with Cookie #${cookieIndex + 1}...`, 'info');
      try {
        const appState =
          cookie.type === 'appstate'
            ? cookie.value
            : stringCookieToAppState(cookie.value);
        api = await loginWithTimeout(appState);
        addLog(`Login success with Cookie #${cookieIndex + 1}`, 'success');
      } catch (err) {
        addLog(`Cookie #${cookieIndex + 1} failed: ${err.message}`, 'error');
        api = null;
        cookieIndex++;
        continue;
      }
    }

    // Send remaining lines with this cookie
    while (lineIndex < messageLines.length) {
      if (state.stopRequested) break;

      const rawMsg = messageLines[lineIndex];
      if (!rawMsg || !rawMsg.trim()) {
        lineIndex++;
        continue;
      }

      const text = `${senderName}\n${rawMsg}`;
      const result = await sendOne(api, threadID, text);

      if (result.ok) {
        state.totalSent++;
        addLog(`Sent message #${lineIndex + 1}/${messageLines.length}`, 'success');
        lineIndex++;
        if (delaySec > 0 && lineIndex < messageLines.length) {
          await sleep(delaySec * 1000);
        }
      } else {
        state.totalFailed++;
        addLog(`Failed message #${lineIndex + 1}: ${result.error}`, 'error');
        // Cookie might be dead — try next cookie
        addLog('Switching to next cookie and resuming...', 'warn');
        api = null;
        cookieIndex++;
        break; // break inner loop, outer loop will retry login
      }
    }
  }

  if (lineIndex >= messageLines.length) {
    addLog('All messages processed successfully.', 'success');
  }

  state.isRunning = false;
  state.status = 'IDLE';
  state.stopRequested = false;
  addLog(`Process finished. Sent: ${state.totalSent}, Failed: ${state.totalFailed}`, 'info');
}

// ---------------- API: Start ----------------
app.post('/api/start', upload.single('message_file'), async (req, res) => {
  try {
    if (state.isRunning) {
      return res.status(400).json({ error: 'Server already running' });
    }

    const { cookie_pool, thread_id, time_delay, sender_name } = req.body;

    if (!cookie_pool || !thread_id || !req.file) {
      return res.status(400).json({ error: 'Missing required fields (cookie_pool, thread_id, message_file)' });
    }

    const cookies = parseCookiePool(cookie_pool);
    if (cookies.length === 0) {
      return res.status(400).json({ error: 'No valid cookies found in pool' });
    }

    const delaySec = Math.max(1, parseInt(time_delay) || 2);
    const name = (sender_name || 'Talha Bhatti Greatest Of All Time FB Ka King AlMashor SYCO Sarkaar').trim();

    const fileContent = fs.readFileSync(req.file.path, 'utf-8');
    const messageLines = fileContent
      .split(/\r?\n/)
      .map(l => l.trim())
      .filter(l => l.length > 0);

    if (messageLines.length === 0) {
      return res.status(400).json({ error: 'Message file is empty' });
    }

    // Reset state
    state.isRunning = true;
    state.status = 'RUNNING';
    state.stopRequested = false;
    state.totalSent = 0;
    state.totalFailed = 0;
    state.logs = [];

    addLog(`Starting bulk send | Thread: ${thread_id} | Messages: ${messageLines.length} | Cookies: ${cookies.length} | Delay: ${delaySec}s`, 'info');
    addLog(`Sender Name: ${name}`, 'info');

    res.json({ success: true, message: 'Server started' });

    // Fire and forget
    runBulkSend({
      cookies,
      threadID: thread_id,
      delaySec,
      senderName: name,
      messageLines
    }).catch(err => {
      addLog(`Fatal error: ${err.message}`, 'error');
      state.isRunning = false;
      state.status = 'IDLE';
    });

  } catch (err) {
    addLog(`Start error: ${err.message}`, 'error');
    res.status(500).json({ error: err.message });
  }
});

// ---------------- API: Stop ----------------
app.post('/api/stop', (req, res) => {
  if (!state.isRunning) {
    return res.status(400).json({ error: 'Server not running' });
  }
  state.stopRequested = true;
  addLog('Stop signal sent...', 'warn');
  res.json({ success: true, message: 'Stopping...' });
});

// ---------------- API: Status ----------------
app.get('/api/status', (req, res) => {
  res.json({
    isRunning: state.isRunning,
    status: state.status,
    logs: state.logs,
    totalSent: state.totalSent,
    totalFailed: state.totalFailed
  });
});

app.listen(PORT, () => {
  console.log(`🚀 Server running on port ${PORT}`);
});
