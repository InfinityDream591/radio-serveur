// ============================================================
//  RADIO POLICE - Serveur de mise en relation (signaling)
//  Sert la page web ET relaie les connexions WebRTC.
//  Aucune voix ne passe par ce serveur : l'audio est direct
//  entre les joueurs (peer-to-peer). Le serveur ne fait que
//  "presenter" les gens entre eux.
// ============================================================

const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const PUBLIC_DIR = path.join(__dirname, 'public');

// ===== Licences =====
// LICENSE_KEYS : liste des clés valides (variable d'environnement, séparées par virgule/espace).
// LICENSE_ENFORCE=1 : exige une clé valide pour rejoindre la radio (protection forte).
const LICENSE_KEYS = (process.env.LICENSE_KEYS || 'RPRP-DEMO-0000-0000').split(/[\s,]+/).filter(Boolean);
const LICENSE_ENFORCE = process.env.LICENSE_ENFORCE === '1';
const bindings = {};   // clé -> empreinte machine (en mémoire ; réinitialisé au redémarrage du serveur)
function licenseCheck(key, machine) {
  if (!key || !LICENSE_KEYS.includes(key)) return { valid: false, reason: 'invalid' };
  if (machine) {
    if (bindings[key] && bindings[key] !== machine) return { valid: false, reason: 'other_machine' };
    bindings[key] = machine;
  }
  return { valid: true };
}

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.ico': 'image/x-icon',
  '.png': 'image/png',
};

// ---- Petit serveur de fichiers (la page radio) ----
const server = http.createServer((req, res) => {
  let urlPath = decodeURIComponent((req.url || '/').split('?')[0]);
  // ---- Vérification de licence (activation de l'appli) ----
  if (urlPath === '/license') {
    let q; try { q = new URL(req.url, 'http://x').searchParams; } catch (e) { q = new URLSearchParams(); }
    const r = licenseCheck((q.get('key') || '').trim(), (q.get('machine') || '').trim());
    res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
    return res.end(JSON.stringify(r));
  }
  if (urlPath === '/') urlPath = '/index.html';
  const filePath = path.join(PUBLIC_DIR, path.normalize(urlPath));
  if (!filePath.startsWith(PUBLIC_DIR)) { res.writeHead(403); return res.end('Forbidden'); }
  fs.readFile(filePath, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(filePath)] || 'application/octet-stream' });
    res.end(data);
  });
});

// ---- Signaling WebRTC via WebSocket ----
const wss = new WebSocketServer({ server });

// rooms: Map<canal, Map<clientId, {ws, name}>>
const rooms = new Map();
let nextId = 1;

const send = (ws, obj) => { if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj)); };

function broadcast(room, obj, exceptId) {
  const peers = rooms.get(room);
  if (!peers) return;
  for (const [id, peer] of peers) if (id !== exceptId) send(peer.ws, obj);
}

function leave(ws) {
  if (!ws.room) return;
  const peers = rooms.get(ws.room);
  if (peers) {
    peers.delete(ws.id);
    broadcast(ws.room, { type: 'peer-left', id: ws.id }, ws.id);
    if (peers.size === 0) rooms.delete(ws.room);
  }
  ws.room = null;
}

wss.on('connection', (ws) => {
  ws.id = String(nextId++);
  ws.room = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });   // le client a répondu au ping : connexion vivante

  ws.on('message', (raw) => {
    let msg; try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === 'join') {
      if (LICENSE_ENFORCE) {
        const lr = licenseCheck(String(msg.license || '').trim(), String(msg.machine || '').trim());
        if (!lr.valid) { send(ws, { type: 'license-refused', reason: lr.reason }); try { ws.close(); } catch (e) {} return; }
      }
      leave(ws);
      const room = String(msg.room || 'canal-1').slice(0, 40);
      const name = String(msg.name || 'Unité').slice(0, 24);
      const grade = String(msg.grade || '').slice(0, 24);
      ws.room = room; ws.name = name; ws.grade = grade;
      if (!rooms.has(room)) rooms.set(room, new Map());
      const peers = rooms.get(room);
      // On envoie au nouveau la liste des présents : c'est LUI qui initie les appels.
      const existing = [...peers.entries()].map(([id, p]) => ({ id, name: p.name, grade: p.grade }));
      peers.set(ws.id, { ws, name, grade });
      send(ws, { type: 'joined', id: ws.id, peers: existing });
      broadcast(room, { type: 'peer-joined', id: ws.id, name, grade }, ws.id);
      return;
    }

    if (msg.type === 'signal') {
      const peers = rooms.get(ws.room);
      if (!peers) return;
      const target = peers.get(String(msg.to));
      if (target) send(target.ws, { type: 'signal', from: ws.id, data: msg.data });
      return;
    }

    if (msg.type === 'talking') {
      broadcast(ws.room, { type: 'talking', id: ws.id, on: !!msg.on }, ws.id);
      return;
    }
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

// Heartbeat : toutes les 30 s on "ping" chaque client. S'il n'a pas répondu
// depuis le tour précédent, sa connexion est morte (jeu fermé, réseau coupé) :
// on le retire de son salon et on ferme, pour éviter les "fantômes".
const HEARTBEAT = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) { leave(ws); return ws.terminate(); }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  });
}, 30000);
wss.on('close', () => clearInterval(HEARTBEAT));

server.listen(PORT, () => console.log(`Radio en ligne sur le port ${PORT}`));
