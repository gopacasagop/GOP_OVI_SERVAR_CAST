/**
 * GOP OVI SERVAR CAST v5.2
 * Server Profesional de Streaming Audio (Compatibil Icecast2 / BUTT SOURCE & HTTP Live Stream)
 * Creat pentru DJ GOP Ovidiu Studio Profesional
 * 100% Autonom - Fara dependente externe (doar Node.js nativ)
 */

const http = require('http');
const net = require('net');
const url = require('url');
const fs = require('fs');
const path = require('path');
const { spawn } = require('child_process');

const APP_DIR = process.pkg ? path.dirname(process.execPath) : __dirname;
const CONFIG_FILE = path.join(APP_DIR, 'gop_ovi_serval_config.json');
const STATUS_FILE = path.join(APP_DIR, 'gop_ovi_tray_status.json');

const DEFAULT_CONFIG = {
  serverName: 'GOP OVI SERVAR CAST',
  port: 8000,
  mountpoint: '/live',
  sourcePassword: 'gopovi2026',
  adminPassword: 'admin2026',
  maxListeners: 500,
  stationGenre: 'Various / Live Mix',
  stationUrl: 'http://localhost:8000',
  bitrate: '192',
  sampleRate: '44100',
  channels: '2',
  audioFormat: 'MP3',
  lowLatencyBurstKb: 64,
  showTrayIcon: true
};

let config = { ...DEFAULT_CONFIG };
try {
  if (fs.existsSync(CONFIG_FILE)) {
    config = { ...DEFAULT_CONFIG, ...JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8')) };
  } else {
    fs.writeFileSync(CONFIG_FILE, JSON.stringify(DEFAULT_CONFIG, null, 2), 'utf8');
  }
} catch (e) {
  console.error('[AVERTISMENT CONFIG]', e.message);
}

function normalizeAudioQuality() {
  const maxNum = Number(config.maxListeners);
  if (!Number.isFinite(maxNum) || maxNum < 1) config.maxListeners = 500;
  else config.maxListeners = Math.min(500, Math.floor(maxNum));

  const br = Number(config.bitrate);
  config.bitrate = Number.isFinite(br) && br >= 32 && br <= 512 ? String(Math.floor(br)) : '192';

  const sr = Number(config.sampleRate);
  config.sampleRate = [22050, 24000, 32000, 44100, 48000, 96000].includes(sr) ? String(sr) : '44100';

  config.channels = String(config.channels) === '1' ? '1' : '2';

  const fmt = String(config.audioFormat || 'MP3').toUpperCase();
  config.audioFormat = ['MP3', 'AAC', 'OGG', 'OPUS', 'FLAC'].includes(fmt) ? fmt : 'MP3';

  const burstKb = Number(config.lowLatencyBurstKb);
  config.lowLatencyBurstKb = Number.isFinite(burstKb) && burstKb >= 16 && burstKb <= 512 ? Math.floor(burstKb) : 64;

  config.showTrayIcon = config.showTrayIcon !== false;
}

normalizeAudioQuality();

let activeSourceSocket = null;
let listeners = new Set();
let currentSong = 'DJ GOP Ovidiu Studio - Live On Air';
let contentType = 'audio/mpeg';
let bytesReceived = 0;
let bytesSent = 0;
let lastWindowReceived = 0;
let lastWindowSent = 0;
let incomingKbps = 0;
let outgoingMbps = 0;
let sourceBitrateDetected = null;
let startedAt = Date.now();
let logs = [];
let serverListening = false;
let trayProcess = null;

let burstBuffer = Buffer.alloc(0);

function addLog(msg) {
  const line = `[${new Date().toLocaleTimeString('ro-RO')}] ${msg}`;
  logs.unshift(line);
  if (logs.length > 100) logs.length = 100;
  console.log(line);
}

function appendBurst(chunk) {
  if (!chunk || !chunk.length) return;
  const maxBytes = config.lowLatencyBurstKb * 1024;
  burstBuffer = Buffer.concat([burstBuffer, chunk]);
  if (burstBuffer.length > maxBytes) {
    burstBuffer = burstBuffer.subarray(burstBuffer.length - maxBytes);
  }
}

function broadcastAudioChunk(chunk) {
  if (!chunk || !chunk.length) return;
  bytesReceived += chunk.length;
  appendBurst(chunk);
  for (const clientRes of listeners) {
    if (!clientRes.writableEnded && !clientRes.destroyed) {
      try {
        const ok = clientRes.write(chunk);
        bytesSent += chunk.length;
        if (!ok && clientRes.socket && clientRes.socket.bufferSize > 1024 * 1024) {
          listeners.delete(clientRes);
          clientRes.end();
        }
      } catch (_) {
        listeners.delete(clientRes);
      }
    } else {
      listeners.delete(clientRes);
    }
  }
}

function checkBasicAuthHeader(authHeader, expectedPass) {
  if (!authHeader || !authHeader.startsWith('Basic ')) return false;
  const decoded = Buffer.from(authHeader.slice(6).trim(), 'base64').toString('utf8');
  const idx = decoded.indexOf(':');
  const pass = idx !== -1 ? decoded.slice(idx + 1) : decoded;
  return pass === expectedPass;
}

function parseHeaderQuality(headers) {
  const iceBr = headers['ice-bitrate'] || headers['icy-br'];
  if (iceBr) {
    const cleanBr = String(iceBr).replace(/[^0-9.]/g, '');
    if (cleanBr) {
      sourceBitrateDetected = cleanBr;
      config.bitrate = cleanBr;
    }
  }
  const iceInfo = String(headers['ice-audio-info'] || '');
  const srMatch = iceInfo.match(/samplerate=(\d+)/i);
  if (srMatch) config.sampleRate = srMatch[1];
  const chMatch = iceInfo.match(/channels=(\d+)/i);
  if (chMatch) config.channels = chMatch[1];
  const brMatch = iceInfo.match(/bitrate=(\d+)/i);
  if (brMatch) {
    sourceBitrateDetected = brMatch[1];
    config.bitrate = brMatch[1];
  }
}

function resolveHtmlPath() {
  const nearExe = path.join(APP_DIR, 'GOP_OVI_SERVAR_CAST.html');
  if (fs.existsSync(nearExe)) return nearExe;
  const nearScript = path.join(__dirname, 'GOP_OVI_SERVAR_CAST.html');
  if (fs.existsSync(nearScript)) return nearScript;
  return null;
}

function getTrayStateLabel() {
  if (!serverListening) return 'OFFLINE';
  if (activeSourceSocket) return `LIVE ON AIR (${listeners.size}/${config.maxListeners})`;
  return `ONLINE - ASTEAPTA SURSA (${listeners.size}/${config.maxListeners})`;
}

function writeTrayStatusFile() {
  try {
    const payload = {
      state: getTrayStateLabel(),
      online: serverListening,
      live: !!activeSourceSocket,
      port: config.port,
      listeners: listeners.size,
      maxListeners: config.maxListeners,
      quality: `${config.audioFormat} ${config.bitrate}kbps ${config.sampleRate}Hz`,
      song: currentSong,
      panelUrl: `http://localhost:${config.port}/`
    };
    fs.writeFileSync(STATUS_FILE, JSON.stringify(payload), 'utf8');
  } catch (_) {}
}

function startWindowsTrayIcon() {
  if (process.platform !== 'win32' || !config.showTrayIcon || trayProcess) return;
  writeTrayStatusFile();

  const safeStatusPath = STATUS_FILE.replace(/'/g, "''");
  const safePanelUrl = `http://localhost:${config.port}/`.replace(/'/g, "''");

  const psScript = `
Add-Type -AssemblyName System.Windows.Forms
Add-Type -AssemblyName System.Drawing
[System.Windows.Forms.Application]::EnableVisualStyles()

$statusFile = '${safeStatusPath}'
$panelUrl = '${safePanelUrl}'

function New-StatusIcon([System.Drawing.Color]$bgColor, [string]$letter) {
  $bmp = New-Object System.Drawing.Bitmap 16, 16
  $g = [System.Drawing.Graphics]::FromImage($bmp)
  $g.SmoothingMode = [System.Drawing.Drawing2D.SmoothingMode]::AntiAlias
  $g.Clear([System.Drawing.Color]::Transparent)
  $brush = New-Object System.Drawing.SolidBrush $bgColor
  $g.FillEllipse($brush, 0, 0, 15, 15)
  $pen = New-Object System.Drawing.Pen ([System.Drawing.Color]::White), 1.2
  $g.DrawEllipse($pen, 0, 0, 15, 15)
  $font = New-Object System.Drawing.Font("Segoe UI", 8, [System.Drawing.FontStyle]::Bold)
  $txtBrush = New-Object System.Drawing.SolidBrush ([System.Drawing.Color]::White)
  $sf = New-Object System.Drawing.StringFormat
  $sf.Alignment = [System.Drawing.StringAlignment]::Center
  $sf.LineAlignment = [System.Drawing.StringAlignment]::Center
  $g.DrawString($letter, $font, $txtBrush, [System.Drawing.RectangleF]::new(0, 0, 16, 16), $sf)
  $hIcon = $bmp.GetHicon()
  $icon = [System.Drawing.Icon]::FromHandle($hIcon)
  $g.Dispose()
  $bmp.Dispose()
  return $icon
}

$iconLive = New-StatusIcon ([System.Drawing.Color]::FromArgb(225, 29, 72)) "L"
$iconOnline = New-StatusIcon ([System.Drawing.Color]::FromArgb(16, 185, 129)) "G"
$iconOffline = New-StatusIcon ([System.Drawing.Color]::FromArgb(217, 119, 6)) "!"

$notify = New-Object System.Windows.Forms.NotifyIcon
$notify.Icon = $iconOnline
$notify.Text = "GOP OVI SERVAR CAST - ONLINE"
$notify.Visible = $true

$menu = New-Object System.Windows.Forms.ContextMenuStrip
$itemStatus = $menu.Items.Add("Stare: ONLINE")
$itemStatus.Enabled = $false
$itemSong = $menu.Items.Add("Piesa: -")
$itemSong.Enabled = $false
[void]$menu.Items.Add("-")
$itemOpen = $menu.Items.Add("Deschide Panou Control (Browser)")
$itemExit = $menu.Items.Add("Inchide GOP OVI SERVAR CAST")

$itemOpen.Add_Click({
  Start-Process $panelUrl | Out-Null
})

$itemExit.Add_Click({
  $notify.Visible = $false
  $notify.Dispose()
  [System.Windows.Forms.Application]::Exit()
  Stop-Process -Id $PID -Force
})

$notify.Add_DoubleClick({
  Start-Process $panelUrl | Out-Null
})

$notify.ContextMenuStrip = $menu

$timer = New-Object System.Windows.Forms.Timer
$timer.Interval = 2000
$timer.Add_Tick({
  try {
    if (Test-Path $statusFile) {
      $raw = Get-Content -Path $statusFile -Raw -ErrorAction Stop
      $st = $raw | ConvertFrom-Json
      $stateTxt = if ($st.state) { [string]$st.state } else { "ONLINE" }
      $songTxt = if ($st.song) { [string]$st.song } else { "-" }
      if ($songTxt.Length -gt 48) { $songTxt = $songTxt.Substring(0, 48) + "..." }

      if (-not $st.online) {
        $notify.Icon = $iconOffline
      } elseif ($st.live) {
        $notify.Icon = $iconLive
      } else {
        $notify.Icon = $iconOnline
      }

      $tip = "GOP OVI SERVAR CAST: $stateTxt"
      if ($tip.Length -gt 125) { $tip = $tip.Substring(0, 125) }
      $notify.Text = $tip
      $itemStatus.Text = "Stare: $stateTxt"
      $itemSong.Text = "Piesa: $songTxt"
    }
  } catch {}
})
$timer.Start()

[System.Windows.Forms.Application]::Run()
`;

  try {
    trayProcess = spawn(
      'powershell.exe',
      ['-NoProfile', '-ExecutionPolicy', 'Bypass', '-WindowStyle', 'Hidden', '-Command', psScript],
      {
        windowsHide: true,
        stdio: 'ignore',
        detached: false
      }
    );
    trayProcess.on('exit', () => {
      trayProcess = null;
    });
  } catch (err) {
    addLog(`Avertisment iconita taskbar: ${err.message}`);
  }
}

function cleanupAndExit() {
  writeTrayStatusFile();
  try {
    if (trayProcess && !trayProcess.killed) {
      trayProcess.kill();
    }
  } catch (_) {}
  try {
    if (fs.existsSync(STATUS_FILE)) fs.unlinkSync(STATUS_FILE);
  } catch (_) {}
  process.exit(0);
}

process.on('SIGINT', cleanupAndExit);
process.on('SIGTERM', cleanupAndExit);
process.on('exit', () => {
  try {
    if (trayProcess && !trayProcess.killed) trayProcess.kill();
  } catch (_) {}
});

setInterval(() => {
  const deltaIn = Math.max(0, bytesReceived - lastWindowReceived);
  const deltaOut = Math.max(0, bytesSent - lastWindowSent);
  lastWindowReceived = bytesReceived;
  lastWindowSent = bytesSent;
  incomingKbps = Number(((deltaIn * 8) / 1024).toFixed(1));
  outgoingMbps = Number(((deltaOut * 8) / (1024 * 1024)).toFixed(2));
  writeTrayStatusFile();
}, 1000);

// Server HTTP intern (pentru panoul web, API si ascultatorii GET /live)
const httpServer = http.createServer((req, res) => {
  const parsed = url.parse(req.url, true);
  const pathname = parsed.pathname;

  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PUT, SOURCE, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization, Ice-Name, Ice-Genre, Ice-Bitrate, Ice-Public, Ice-Description, Ice-Audio-Info');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    return res.end();
  }

  // Fallback PUT/POST cu Transfer-Encoding chunked (Icecast 2.4+ non-legacy)
  if ((req.method === 'PUT' || req.method === 'POST') && pathname === config.mountpoint) {
    if (!checkBasicAuthHeader(req.headers['authorization'], config.sourcePassword)) {
      addLog(`Conexiune sursa respinsa (parola gresita) de la ${req.socket.remoteAddress}`);
      res.writeHead(401, { 'WWW-Authenticate': 'Basic realm="GOP OVI SERVAR CAST"' });
      return res.end('Parola sursa incorecta');
    }

    if (activeSourceSocket && activeSourceSocket !== req.socket) {
      try { activeSourceSocket.destroy(); } catch (_) {}
    }

    activeSourceSocket = req.socket;
    req.setTimeout(0);
    res.setTimeout(0);
    req.socket.setTimeout(0);
    req.socket.setKeepAlive(true, 10000);
    req.socket.setNoDelay(true);

    contentType = req.headers['content-type'] || 'audio/mpeg';
    if (contentType.includes('aac')) config.audioFormat = 'AAC';
    else if (contentType.includes('ogg')) config.audioFormat = 'OGG';
    else if (contentType.includes('flac')) config.audioFormat = 'FLAC';
    else config.audioFormat = 'MP3';

    if (req.headers['ice-name']) config.serverName = req.headers['ice-name'];
    if (req.headers['ice-genre']) config.stationGenre = req.headers['ice-genre'];
    parseHeaderQuality(req.headers);
    normalizeAudioQuality();
    writeTrayStatusFile();

    addLog(`SURSA LIVE CONECTATA (HTTP PUT) pe ${config.mountpoint} [${config.audioFormat} | ${config.bitrate} kbps | ${config.sampleRate} Hz | ${config.channels === '1' ? 'Mono' : 'Stereo'}]`);

    req.on('data', (chunk) => broadcastAudioChunk(chunk));

    const finishPut = (reason) => {
      if (activeSourceSocket === req.socket) {
        activeSourceSocket = null;
        sourceBitrateDetected = null;
        writeTrayStatusFile();
        addLog(`Sursa audio s-a deconectat (${reason}).`);
      }
      if (!res.writableEnded) {
        res.writeHead(200);
        res.end('OK');
      }
    };

    req.on('end', () => finishPut('stream incheiat'));
    req.on('close', () => finishPut('socket inchis'));
    req.on('error', (err) => finishPut(`eroare: ${err.message}`));
    return;
  }

  // 2. ASCULTATORI LIVE
  if (req.method === 'GET' && pathname === config.mountpoint) {
    if (listeners.size >= config.maxListeners) {
      res.writeHead(503, { 'Content-Type': 'text/plain; charset=utf-8' });
      return res.end(`Serverul GOP OVI SERVAR CAST a atins limita maxima de ${config.maxListeners} ascultatori.`);
    }

    const headers = {
      'Content-Type': contentType,
      'Cache-Control': 'no-cache, no-store',
      'Connection': 'close',
      'Server': 'GOP OVI SERVAR CAST 5.2',
      'icy-name': config.serverName,
      'icy-genre': config.stationGenre,
      'icy-url': config.stationUrl,
      'icy-br': String(config.bitrate),
      'icy-sr': String(config.sampleRate),
      'icy-pub': '1'
    };

    res.writeHead(200, headers);
    if (burstBuffer.length > 0) {
      res.write(burstBuffer);
    }

    listeners.add(res);
    writeTrayStatusFile();
    addLog(`Ascultator conectat (${req.socket.remoteAddress}) | Total online: ${listeners.size}/${config.maxListeners}`);

    req.on('close', () => {
      listeners.delete(res);
      writeTrayStatusFile();
      addLog(`Ascultator deconectat | Total online: ${listeners.size}/${config.maxListeners}`);
    });
    return;
  }

  // 3. ACTUALIZARE TITLU PIESA
  if (pathname === '/admin/metadata' || pathname === '/api/metadata') {
    const song = parsed.query.song || parsed.query.title;
    if (song) {
      currentSong = String(song).trim();
      writeTrayStatusFile();
      addLog(`Now Playing actualizat: ${currentSong}`);
    }
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    return res.end(JSON.stringify({ ok: true, song: currentSong }));
  }

  // 4. API STATUS & CALITATE SUNET
  if (pathname === '/api/status') {
    const estBandwidthMbps = Number(((listeners.size * Number(config.bitrate || 192)) / 1024).toFixed(2));
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    return res.end(JSON.stringify({
      serverName: config.serverName,
      port: config.port,
      mountpoint: config.mountpoint,
      sourceConnected: !!activeSourceSocket,
      listenersCount: listeners.size,
      maxListeners: config.maxListeners,
      trayStatus: getTrayStateLabel(),
      currentSong,
      audioQuality: {
        audioFormat: config.audioFormat,
        bitrate: config.bitrate,
        sampleRate: config.sampleRate,
        channels: config.channels,
        sourceBitrateDetected,
        lowLatencyBurstKb: config.lowLatencyBurstKb,
        incomingKbps,
        outgoingMbps,
        estBandwidthMbps
      },
      contentType,
      bytesReceived,
      bytesSent,
      uptimeSec: Math.floor((Date.now() - startedAt) / 1000),
      logs
    }));
  }

  if (req.method === 'POST' && pathname === '/api/config') {
    let body = '';
    req.on('data', chunk => { body += chunk; });
    req.on('end', () => {
      try {
        const upd = JSON.parse(body);
        if (upd.serverName) config.serverName = String(upd.serverName);
        if (upd.port) config.port = Number(upd.port) || 8000;
        if (upd.mountpoint) config.mountpoint = upd.mountpoint.startsWith('/') ? upd.mountpoint : '/' + upd.mountpoint;
        if (upd.sourcePassword) config.sourcePassword = String(upd.sourcePassword);
        if (upd.adminPassword) config.adminPassword = String(upd.adminPassword);
        if (upd.maxListeners !== undefined) config.maxListeners = Number(upd.maxListeners);
        if (upd.bitrate !== undefined) config.bitrate = String(upd.bitrate);
        if (upd.sampleRate !== undefined) config.sampleRate = String(upd.sampleRate);
        if (upd.channels !== undefined) config.channels = String(upd.channels);
        if (upd.audioFormat !== undefined) config.audioFormat = String(upd.audioFormat);
        if (upd.lowLatencyBurstKb !== undefined) config.lowLatencyBurstKb = Number(upd.lowLatencyBurstKb);
        if (upd.showTrayIcon !== undefined) config.showTrayIcon = Boolean(upd.showTrayIcon);
        normalizeAudioQuality();
        try {
          fs.writeFileSync(CONFIG_FILE, JSON.stringify(config, null, 2), 'utf8');
        } catch (errWrite) {
          addLog(`Avertisment salvare fisier config: ${errWrite.message}`);
        }
        writeTrayStatusFile();
        addLog(`Configuratia a fost salvata (Max ascultatori: ${config.maxListeners}, Calitate: ${config.audioFormat} ${config.bitrate} kbps / ${config.sampleRate} Hz).`);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, config }));
      } catch (e) {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: e.message }));
      }
    });
    return;
  }

  // 5. INTERFATA WEB / PANOU DE CONTROL GOP OVI SERVAR CAST
  if (pathname === '/' || pathname === '/index.html') {
    const htmlPath = resolveHtmlPath();
    if (htmlPath) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      return fs.createReadStream(htmlPath).pipe(res);
    }
  }

  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('404 - Resursa nu exista pe GOP OVI SERVAR CAST');
});

// Router TCP brut care intercepteaza cererile Icecast SOURCE inainte de parserul HTTP Node.js
const server = net.createServer((socket) => {
  socket.setTimeout(0);
  socket.setKeepAlive(true, 10000);
  socket.setNoDelay(true);

  let headerBuffer = Buffer.alloc(0);

  const onInitialData = (chunk) => {
    headerBuffer = Buffer.concat([headerBuffer, chunk]);
    const headerEnd = headerBuffer.indexOf('\r\n\r\n');

    if (headerEnd === -1) {
      if (headerBuffer.length > 16384) {
        socket.destroy();
      }
      return;
    }

    socket.removeListener('data', onInitialData);

    const rawHeaders = headerBuffer.slice(0, headerEnd).toString('utf8');
    const leftoverAudio = headerBuffer.slice(headerEnd + 4);
    const lines = rawHeaders.split('\r\n');
    const requestLine = lines[0] || '';
    const parts = requestLine.split(' ');
    const method = (parts[0] || '').toUpperCase();
    const reqPath = (parts[1] || '').split('?')[0];

    // Daca este cerere Icecast SOURCE (folosita de BUTT), o gestionam direct pe socket TCP
    if (method === 'SOURCE' && reqPath === config.mountpoint) {
      const headers = {};
      for (let i = 1; i < lines.length; i++) {
        const sep = lines[i].indexOf(':');
        if (sep !== -1) {
          const key = lines[i].slice(0, sep).trim().toLowerCase();
          const val = lines[i].slice(sep + 1).trim();
          headers[key] = val;
        }
      }

      if (!checkBasicAuthHeader(headers['authorization'], config.sourcePassword)) {
        addLog(`Conexiune SOURCE respinsa (parola gresita) de la ${socket.remoteAddress}`);
        socket.write('HTTP/1.0 401 Unauthorized\r\nWWW-Authenticate: Basic realm="GOP OVI SERVAR CAST"\r\n\r\n');
        return socket.end();
      }

      if (activeSourceSocket && activeSourceSocket !== socket) {
        try { activeSourceSocket.destroy(); } catch (_) {}
      }

      activeSourceSocket = socket;
      contentType = headers['content-type'] || 'audio/mpeg';
      if (contentType.includes('aac')) config.audioFormat = 'AAC';
      else if (contentType.includes('ogg')) config.audioFormat = 'OGG';
      else if (contentType.includes('flac')) config.audioFormat = 'FLAC';
      else config.audioFormat = 'MP3';

      if (headers['ice-name']) config.serverName = headers['ice-name'];
      if (headers['ice-genre']) config.stationGenre = headers['ice-genre'];
      parseHeaderQuality(headers);
      normalizeAudioQuality();
      writeTrayStatusFile();

      addLog(`SURSA LIVE CONECTATA pe ${config.mountpoint} [${config.audioFormat} | ${config.bitrate} kbps | ${config.sampleRate} Hz | ${config.channels === '1' ? 'Mono' : 'Stereo'}]`);

      // Raspuns Icecast SOURCE/1.0 standard
      socket.write('HTTP/1.0 200 OK\r\nServer: GOP OVI SERVAR CAST 5.2\r\n\r\n');

      if (leftoverAudio.length > 0) {
        broadcastAudioChunk(leftoverAudio);
      }

      let cleaned = false;
      const finishTcpSource = (reason) => {
        if (cleaned) return;
        cleaned = true;
        if (activeSourceSocket === socket) {
          activeSourceSocket = null;
          sourceBitrateDetected = null;
          writeTrayStatusFile();
          addLog(`Sursa audio s-a deconectat (${reason}).`);
        }
      };

      socket.on('data', (audioChunk) => broadcastAudioChunk(audioChunk));
      socket.on('end', () => finishTcpSource('stream incheiat de sursa'));
      socket.on('close', () => finishTcpSource('conexiune inchisa'));
      socket.on('error', (err) => finishTcpSource(`eroare: ${err.message}`));
      return;
    }

    // Orice alta cerere (GET /live, browser, API, PUT) o trimitem catre serverul HTTP
    httpServer.emit('connection', socket);
    socket.emit('data', headerBuffer);
  };

  socket.on('data', onInitialData);
  socket.on('error', () => {});
});

server.on('error', (err) => {
  serverListening = false;
  writeTrayStatusFile();
  addLog(`EROARE SERVER pe portul ${config.port}: ${err.message}`);
});

server.listen(config.port, '0.0.0.0', () => {
  serverListening = true;
  writeTrayStatusFile();
  startWindowsTrayIcon();
  addLog(`================================================================`);
  addLog(`  ${config.serverName} v5.2 PORNIT PE PORTUL ${config.port}`);
  addLog(`  Iconita System Tray langa ceas: ${config.showTrayIcon ? 'ACTIVA' : 'DEZACTIVATA'}`);
  addLog(`  Folder config: ${CONFIG_FILE}`);
  addLog(`  Limita Ascultatori: ${config.maxListeners} | Calitate: ${config.audioFormat} ${config.bitrate} kbps / ${config.sampleRate} Hz`);
  addLog(`  Stream Ascultatori: http://localhost:${config.port}${config.mountpoint}`);
  addLog(`  Panou Control Web:   http://localhost:${config.port}/`);
  addLog(`================================================================`);
});
