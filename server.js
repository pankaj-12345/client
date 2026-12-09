const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const server = http.createServer((req, res) => {
  res.writeHead(200, {"content-type":"text/plain; charset=utf-8"});
  res.end("Consent WebRTC signalling server is running.\n");
});
const wss = new WebSocketServer({ server });
const rooms = new Map();

function send(ws, msg) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
}
function leave(ws) {
  if (!ws.room) return;
  const room = rooms.get(ws.room);
  if (room) {
    room.delete(ws.role);
    for (const peer of room.values()) send(peer, {type:"peer-left"});
    if (room.size === 0) rooms.delete(ws.room);
  }
  ws.room = null; ws.role = null;
}
wss.on("connection", ws => {
  ws.on("message", raw => {
    let m; try { m = JSON.parse(raw.toString()); } catch { return; }
    if (m.type === "join") {
      if (!/^\d{6}$/.test(m.room) || !["sender","viewer"].includes(m.role)) {
        send(ws,{type:"error",message:"Invalid room or role."}); return;
      }
      leave(ws);
      let room = rooms.get(m.room);
      if (!room) { room = new Map(); rooms.set(m.room, room); }
      if (room.has(m.role)) { send(ws,{type:"error",message:"That room already has a participant in this role."}); return; }
      if (room.size >= 2) { send(ws,{type:"error",message:"Room is full."}); return; }
      room.set(m.role, ws); ws.room = m.room; ws.role = m.role;
      const peer = room.get(m.role === "sender" ? "viewer" : "sender");
      send(ws,{type:"joined"});
      if (peer) { send(ws,{type:"peer-joined"}); send(peer,{type:"peer-joined"}); }
      return;
    }
    if (!ws.room) return;
    const room = rooms.get(ws.room);
    const peer = room && room.get(ws.role === "sender" ? "viewer" : "sender");
    if (!peer) return;
    if (["offer","answer","candidate","stop"].includes(m.type)) {
      send(peer, m);
    }
  });
  ws.on("close", () => leave(ws));
});
const port = process.env.PORT || 3000;
server.listen(port, "0.0.0.0", () => console.log(`Listening on ${port}`));
