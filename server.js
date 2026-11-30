const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const url = require('url');

const PORT = process.env.PORT || 3000;
const APK_TMP_DIR = path.join(os.tmpdir(), 'ph-viewer-apks');
fs.mkdirSync(APK_TMP_DIR, { recursive: true });

// --- LIMPIEZA AUTOMÁTICA DE APKS HUÉRFANOS O VIEJOS EN /tmp ---
const APK_MAX_AGE_MS = 30 * 60 * 1000;      // 30 minutos
const APK_CLEANUP_INTERVAL = 10 * 60 * 1000; // Revisa cada 10 minutos

function cleanupOldApks() {
  fs.readdir(APK_TMP_DIR, (err, files) => {
    if (err) return;
    const now = Date.now();

    files.forEach((file) => {
      const fullPath = path.join(APK_TMP_DIR, file);
      fs.stat(fullPath, (statErr, stats) => {
        if (statErr) return;
        if (now - stats.mtimeMs > APK_MAX_AGE_MS) {
          fs.unlink(fullPath, (unlinkErr) => {
            if (!unlinkErr) {
              console.log(`[APK] Limpiado archivo temporal viejo: ${file}`);
            }
          });
        }
      });
    });
  });
}

// Limpia al arrancar (por si quedaron restos de un reinicio) y luego cada 10 min
cleanupOldApks();
const apkCleanupTimer = setInterval(cleanupOldApks, APK_CLEANUP_INTERVAL);

const devices = new Map();
const deviceVersions = new Map();
const viewers = new Map();
const lobbies = new Set();
const pendingHttp = new Map();

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, productName');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  const parsedUrl = new URL(req.url, `http://${req.headers.host}`);
  const pathname = parsedUrl.pathname;

  // 1. Subida de APK por bloques (evita límite de 100 MB de Cloudflare y no usa Base64)
  const uploadMatch = pathname.match(/^\/apk-upload\/([^/]+)$/);
  if (uploadMatch && req.method === 'POST') {
    
    const deviceId = decodeURIComponent(uploadMatch[1]);
    const uploadId = (parsedUrl.searchParams.get('uploadId') || '').replace(/[^a-zA-Z0-9_-]/g, '');
    const chunkIndex = parseInt(parsedUrl.searchParams.get('chunkIndex') || '0', 10);
    const totalChunks = parseInt(parsedUrl.searchParams.get('totalChunks') || '1', 10);

    const deviceWs = devices.get(deviceId);
    if (!deviceWs || deviceWs.readyState !== 1) {
      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Dispositivo no conectado' }));
      return;
    }

    if (chunkIndex === 0) {
      deviceWs.send(JSON.stringify({ type: 'apk_updating' }));
    }

    const filePath = path.join(APK_TMP_DIR, `${uploadId}.apk`);
    const writeStream = fs.createWriteStream(filePath, { flags: chunkIndex === 0 ? 'w' : 'a' });

    req.pipe(writeStream);

    writeStream.on('finish', () => {
      if (chunkIndex === totalChunks - 1) {
        const proto = req.headers['x-forwarded-proto'] || 'http';
        const downloadUrl = `${proto}://${req.headers.host}/apk-download/${uploadId}`;

        console.log(`[APK] Subida completa (${uploadId}). Enviando URL a ${deviceId}: ${downloadUrl}`);
        deviceWs.send(JSON.stringify({ type: 'update_apk_url', url: downloadUrl }));

        // Borrar archivo temporal a los 15 minutos
        setTimeout(() => fs.unlink(filePath, () => {}), 15 * 60 * 1000);
      }

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, chunkIndex }));
    });

    writeStream.on('error', (err) => {
      console.error('[APK] Error guardando bloque:', err);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Error guardando archivo' }));
    });
    return;
  }

  // 2. Descarga directa del APK por streaming para Android
  const downloadMatch = pathname.match(/^\/apk-download\/([a-zA-Z0-9_-]+)$/);
  if (downloadMatch && req.method === 'GET') {
    const filePath = path.join(APK_TMP_DIR, `${downloadMatch[1]}.apk`);
    if (!fs.existsSync(filePath)) {
      res.writeHead(404);
      res.end('APK no encontrado');
      return;
    }
    const stat = fs.statSync(filePath);
    res.writeHead(200, {
      'Content-Type': 'application/vnd.android.package-archive',
      'Content-Length': stat.size
    });
    fs.createReadStream(filePath).pipe(res);
    return;
  }


  // 2b. Subida de archivos grandes por bloques (mismo sistema que APK)
  const fileUploadMatch = pathname.match(/^\/file-upload\/([^/]+)$/);
  if (fileUploadMatch && req.method === 'POST') {
    const deviceId = decodeURIComponent(fileUploadMatch[1]);
    const uploadId = (parsedUrl.searchParams.get('uploadId') || '').replace(/[^a-zA-Z0-9_-]/g, '');
    const chunkIndex = parseInt(parsedUrl.searchParams.get('chunkIndex') || '0', 10);
    const totalChunks = parseInt(parsedUrl.searchParams.get('totalChunks') || '1', 10);
    const rawName = parsedUrl.searchParams.get('fileName') || 'archivo';
    const safeFileName = path.basename(rawName).replace(/[<>:"/\\|?*]/g, '_');

    const deviceWs = devices.get(deviceId);
    if (!deviceWs || deviceWs.readyState !== 1) {
      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Dispositivo no conectado' }));
      return;
    }

    const filePath = path.join(APK_TMP_DIR, `file_${uploadId}.tmp`);
    const writeStream = fs.createWriteStream(filePath, { flags: chunkIndex === 0 ? 'w' : 'a' });

    req.pipe(writeStream);

    writeStream.on('finish', () => {
      if (chunkIndex === totalChunks - 1) {
        const proto = req.headers['x-forwarded-proto'] || 'http';
        const downloadUrl = `${proto}://${req.headers.host}/file-download/${uploadId}`;

        console.log(`[FILE] Subida completa (${safeFileName}). Enviando URL a ${deviceId}`);
        deviceWs.send(JSON.stringify({
          type: 'download_file_url',
          url: downloadUrl,
          fileName: safeFileName
        }));

        // Borrar archivo temporal a los 15 minutos
        setTimeout(() => fs.unlink(filePath, () => {}), 15 * 60 * 1000);
      }

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, chunkIndex }));
    });

    writeStream.on('error', (err) => {
      console.error('[FILE] Error guardando bloque:', err);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Error guardando archivo' }));
    });
    return;
  }

  // 2c. Descarga directa del archivo por streaming para Android
  const fileDownloadMatch = pathname.match(/^\/file-download\/([a-zA-Z0-9_-]+)$/);
  if (fileDownloadMatch && req.method === 'GET') {
    const filePath = path.join(APK_TMP_DIR, `file_${fileDownloadMatch[1]}.tmp`);
    if (!fs.existsSync(filePath)) {
      res.writeHead(404);
      res.end('Archivo no encontrado');
      return;
    }
    const stat = fs.statSync(filePath);
    res.writeHead(200, {
      'Content-Type': 'application/octet-stream',
      'Content-Length': stat.size
    });
    fs.createReadStream(filePath).pipe(res);
    return;
  }
  
  // 3. Proxy HTTP liviano (/api/<DEVICE_ID>/...) para getArchivos, descargarArchivo, etc.
  const match = req.url.match(/^\/api\/([^/]+)(\/.*)?$/);
  if (!match) {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('Servidor puente WebRTC + Proxy HTTP activo');
    return;
  }

  const deviceId = decodeURIComponent(match[1]);
  const targetPath = match[2] || '/';
  const deviceWs = devices.get(deviceId);

  if (!deviceWs || deviceWs.readyState !== 1) {
    res.writeHead(404, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: `Dispositivo ${deviceId} no conectado` }));
    return;
  }

  const chunks = [];
  req.on('data', (chunk) => chunks.push(chunk));
  req.on('end', () => {
    const bodyBuffer = Buffer.concat(chunks);
    const requestId = crypto.randomUUID();

    const timer = setTimeout(() => {
      if (pendingHttp.has(requestId)) {
        pendingHttp.delete(requestId);
        res.writeHead(504, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'Timeout esperando respuesta de Android' }));
      }
    }, 30000);

    pendingHttp.set(requestId, { res, timer });

    deviceWs.send(JSON.stringify({
      type: 'http_request',
      requestId,
      method: req.method,
      path: targetPath,
      contentType: req.headers['content-type'] || '',
      bodyBase64: bodyBuffer.toString('base64')
    }));
  });
});

// --- SERVIDOR WEBSOCKET (SOBRE EL MISMO PUERTO) ---
const wss = new WebSocketServer({
  server,
  maxPayload: 50 * 1024 * 1024 // Permite respuestas de archivos hasta 50 MB
});

let broadcastTimer = null;

function buildDeviceListPayload() {
  return JSON.stringify({
    type: 'device_list',
    devices: Array.from(devices.keys()),
    versions: Object.fromEntries(deviceVersions)
  });
}

function broadcastDeviceList() {
  if (broadcastTimer) return;

  broadcastTimer = setTimeout(() => {
    broadcastTimer = null;
    if (lobbies.size === 0) return;

    const payload = buildDeviceListPayload();
    for (const client of lobbies) {
      if (client.readyState === 1) client.send(payload);
    }
  }, 500);
}

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.on('pong', () => {
    ws.isAlive = true;
  });

  const { query } = url.parse(req.url, true);
  const { id, role } = query;

  if (role === 'lobby') {
    lobbies.add(ws);
    ws.send(buildDeviceListPayload());
    ws.on('close', () => lobbies.delete(ws));
    return;
  }

  if (!id || !role) {
    ws.close(1008, 'Falta id o role en la URL');
    return;
  }

  if (role === 'device') {
    const previous = devices.get(id);
    if (previous && previous !== ws) previous.terminate();
    devices.set(id, ws);

    const version = (query.version || '').trim();
    if (version) deviceVersions.set(id, version);
    else deviceVersions.delete(id);

    console.log(`[ANDROID] Conectado: ${id}${version ? ` (${version})` : ''}`);
    broadcastDeviceList();

    ws.on('message', (data) => {
      const text = data.toString();

      // Interceptamos respuestas del proxy HTTP antes de reenviarlas al visor WebRTC
      if (text.includes('"http_response"')) {
        try {
          const msg = JSON.parse(text);
          if (msg.type === 'http_response' && pendingHttp.has(msg.requestId)) {
            const { res, timer } = pendingHttp.get(msg.requestId);
            clearTimeout(timer);
            pendingHttp.delete(msg.requestId);

            const body = Buffer.from(msg.bodyBase64 || '', 'base64');
            res.writeHead(msg.status || 200, {
              'Content-Type': msg.contentType || 'application/octet-stream',
              'Content-Length': body.length
            });
            res.end(body);
            return;
          }
        } catch (e) {
          console.error('Error procesando http_response:', e);
        }
      }

      const viewer = viewers.get(id);
      if (viewer && viewer.readyState === 1) {
        viewer.send(text);
      }
    });

    ws.on('close', () => {
      if (devices.get(id) === ws) {
        devices.delete(id);
        deviceVersions.delete(id);
        console.log(`[ANDROID] Desconectado: ${id}`);
        broadcastDeviceList();
      }
    });

  } else if (role === 'viewer') {
    const force = query.force === '1';
    const clientId = query.clientId || '';
    ws.clientId = clientId;

    const existingViewer = viewers.get(id);
    const isSameClient = Boolean(clientId && existingViewer && existingViewer.clientId === clientId);

    // Solo pedimos confirmación si el visor activo es OTRO usuario/pestaña
    if (existingViewer && existingViewer.readyState === 1 && !isSameClient && !force) {
      ws.send(JSON.stringify({ type: 'viewer_busy' }));
      ws.close(4001, 'Dispositivo ocupado por otro visor');
      return;
    }

    // Si había una conexión previa, la desplazamos primero en el Map
    viewers.set(id, ws);
    console.log(`[VISOR] Conectado a: ${id}${force ? ' (forzado)' : ''}`);

    if (existingViewer && existingViewer !== ws) {
      const device = devices.get(id);
      if (device && device.readyState === 1) {
        device.send(JSON.stringify({ type: 'bye' }));
      }
      if (existingViewer.readyState === 1) {
        if (!isSameClient) {
          existingViewer.send(JSON.stringify({ type: 'session_taken_over' }), () => {
            existingViewer.close(4002, 'Sesión tomada por otro visor');
          });
        } else {
          existingViewer.close(4002, 'Reconexión del mismo visor');
        }
      }
    }

    ws.on('message', (data) => {
      // Si este visor ya fue desplazado por otro, ignoramos sus mensajes tardíos
      if (viewers.get(id) !== ws) return;

      const text = data.toString();
      const device = devices.get(id);
      if (device && device.readyState === 1) {
        device.send(text);
      }

      // Libera el dispositivo al instante al recibir bye, sin esperar el cierre TCP
      if (text === '{type:bye}' || text.includes('"bye"')) {
        viewers.delete(id);
      }
    });

    ws.on('close', () => {
      if (viewers.get(id) === ws) {
        viewers.delete(id);
        console.log(`[VISOR] Desconectado de: ${id}`);
        const device = devices.get(id);
        if (device && device.readyState === 1) {
          device.send(JSON.stringify({ type: 'bye' }));
        }
      }
    });
  }
});
// --- HEARTBEAT (DETECTA CORTES ABRUPTOS DE LUZ O 4G) ---
const HEARTBEAT_INTERVAL = 30000; // Revisa cada 30 segundos

const heartbeatTimer = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      return ws.terminate(); // Dispara el evento 'close', borra el equipo y actualiza el lobby
    }
    ws.isAlive = false;
    ws.ping();
  });
}, HEARTBEAT_INTERVAL);

wss.on('close', () => {
  clearInterval(heartbeatTimer);
  clearInterval(apkCleanupTimer);
});

server.listen(PORT, () => {
  console.log(`Servidor puente HTTP + WS escuchando en el puerto ${PORT}`);
});