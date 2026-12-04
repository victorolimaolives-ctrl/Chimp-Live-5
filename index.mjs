import { upgradeWebSocket, getWebSockets } from "@netlify/server";

const clients = new Map();
let hostId = null;
let live = false;
let nextId = 1;

function send(socket, data) {
  try { if (socket.readyState === 1) socket.send(JSON.stringify(data)); } catch {}
}
function broadcast(data, except = null) {
  for (const [socket, info] of clients) if (socket !== except) send(socket, data);
}
function counts() {
  let viewers = 0;
  for (const info of clients.values()) if (info.role === "viewer") viewers++;
  broadcast({ type: "count", count: viewers });
}

export default async (req) => {
  const { pathname } = new URL(req.url);
  if (pathname !== "/ws") return new Response("Chimp Live server online", { status: 200 });
  if (req.headers.get("upgrade") !== "websocket") return new Response("WebSocket required", { status: 426 });
  const { socket, response } = upgradeWebSocket(req);
  const id = String(nextId++);

  socket.addEventListener("open", () => {
    clients.set(socket, { id, role: "unknown" });
    send(socket, { type: "welcome", id, live });
  });
  socket.addEventListener("message", (event) => {
    let msg;
    try { msg = JSON.parse(String(event.data)); } catch { return; }
    const info = clients.get(socket);
    if (!info) return;

    if (msg.type === "hello") {
      info.role = msg.role === "host" ? "host" : "viewer";
      if (info.role === "host" && hostId && hostId !== id) {
        send(socket, { type: "error", message: "Já existe um transmissor conectado." });
        socket.close(1008, "Host ocupado");
        return;
      }
      if (info.role === "host") hostId = id;
      send(socket, { type: "welcome", id, live });
      counts();
      return;
    }
    if (msg.type === "start" && info.role === "host" && hostId === id) {
      live = true; broadcast({ type: "live", value: true });
      for (const [peer, peerInfo] of clients) if (peerInfo.role === "viewer") send(socket, { type: "viewer-joined", id: peerInfo.id });
      return;
    }
    if (msg.type === "stop" && info.role === "host" && hostId === id) {
      live = false; broadcast({ type: "live", value: false }); return;
    }
    if (msg.type === "join" && info.role === "viewer" && live && hostId) {
      const host = [...clients].find(([, v]) => v.id === hostId)?.[0];
      if (host) send(host, { type: "viewer-joined", id });
      return;
    }
    if (msg.type === "signal" && typeof msg.to === "string" && msg.data) {
      const target = [...clients].find(([, v]) => v.id === msg.to)?.[0];
      if (target) send(target, { type: "signal", from: id, data: msg.data });
      return;
    }
    if (msg.type === "chat") {
      const name = String(msg.name || "Visitante").slice(0, 24);
      const text = String(msg.text || "").trim().slice(0, 300);
      if (text) broadcast({ type: "chat", name, text });
    }
  });
  socket.addEventListener("close", () => {
    const info = clients.get(socket);
    clients.delete(socket);
    if (info?.id === hostId) {
      hostId = null; live = false; broadcast({ type: "live", value: false });
    }
    counts();
  });
  socket.addEventListener("error", () => {
    const info = clients.get(socket);
    clients.delete(socket);
    if (info?.id === hostId) { hostId = null; live = false; broadcast({ type: "live", value: false }); }
    counts();
  });
  return response;
};
