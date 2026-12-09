/* Servidor de matchmaking + relay para o Mundo Aberto 3D (modo Gladiadores).
 *  - Cada jogador que toca em JOGAR manda {t:'sq'} a cada ~1 s.
 *  - Quando há 2 jogadores procurando, o servidor PAREIA os dois e avisa cada um com {t:'sq', id:<outro>, n:<nome>}.
 *  - Depois, tudo que um mandar (posição, tiro, dano, rodada…) é repassado SÓ para o adversário.
 *  - Se um sair, o outro recebe {t:'leave'}.
 * Uso: npm install && npm start      (porta: variável PORT, padrão 3000)
 * Se existir um .html nesta pasta (ou na pasta de cima), ele também é servido em "/" — assim o jogo e o servidor ficam no mesmo endereço. */
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const STALE_MS = 3500;      // quem não manda 'sq' há mais que isso sai da fila
const MAX_MSG = 4096;       // bytes
const MAX_RATE = 120;       // mensagens/segundo por jogador

function findGame() {
  for (const dir of [__dirname, path.join(__dirname, '..')]) {
    try {
      const f = fs.readdirSync(dir).find(n => /\.html?$/i.test(n) && /mundo|index/i.test(n));
      if (f) return path.join(dir, f);
    } catch (e) {}
  }
  return null;
}

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); res.end('ok'); return; }
  const f = findGame();
  if (f && (req.url === '/' || req.url.startsWith('/?'))) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    fs.createReadStream(f).pipe(res);
  } else { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('Servidor do Mundo Aberto 3D no ar'); }
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });
let seq = 0;
const queue = new Map();    // id -> client (procurando partida)

const uid = () => 'P' + (++seq).toString(36) + Math.random().toString(36).slice(2, 5);
const send = (c, m) => { if (c && c.ws.readyState === 1) c.ws.send(JSON.stringify(m)); };

function unpair(c, notify) {
  queue.delete(c.id);
  const o = c.opp; c.opp = null;
  if (o) { o.opp = null; if (notify) send(o, { t: 'leave', id: c.id }); }
}

function tryMatch(c) {
  const now = Date.now();
  for (const [id, q] of queue) if (now - q.last > STALE_MS || q.ws.readyState !== 1) queue.delete(id);
  for (const [id, q] of queue) {
    if (id === c.id) continue;
    queue.delete(id); queue.delete(c.id);
    c.opp = q; q.opp = c;
    send(c, { t: 'sq', id: q.id, n: q.name });
    send(q, { t: 'sq', id: c.id, n: c.name });
    return true;
  }
  return false;
}

wss.on('connection', ws => {
  const c = { id: uid(), ws, name: 'Jogador', opp: null, last: Date.now(), n: 0, w: Date.now() };
  send(c, { t: 'hello', id: c.id, car: null, players: [] });

  ws.on('message', data => {
    const now = Date.now();
    if (now - c.w > 1000) { c.w = now; c.n = 0; }
    if (++c.n > MAX_RATE) return;
    let m; try { m = JSON.parse(data); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'ping') { send(c, { t: 'pong', ts: m.ts }); return; }
    if (m.t === 'sq') {
      if (c.opp) return;                       // já pareado: ignora
      c.name = String(m.n || 'Jogador').slice(0, 16);
      c.last = now; queue.set(c.id, c);
      tryMatch(c);
      return;
    }
    if (m.t === 'leave') { unpair(c, true); return; }
    // qualquer outra mensagem: só vai para o adversário (com o id verdadeiro do remetente)
    if (c.opp) { m.id = c.id; send(c.opp, m); }
  });

  ws.on('close', () => unpair(c, true));
  ws.on('error', () => {});
});

server.listen(PORT, () => console.log('Servidor na porta ' + PORT));
