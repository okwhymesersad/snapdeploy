// server.js — same relay logic as the Supabase/Deno version, in Node.js
import http from "node:http";
import { Readable } from "node:stream";
import WebSocket, { WebSocketServer } from "ws";

const PORT = Number(process.env.PORT || 8080);
const PLAIN_HTTP_PORTS = new Set(["80", "8080", "8880", "2052", "2082", "2086", "2095"]);
const HOP = ["host", "connection", "keep-alive", "transfer-encoding", "upgrade", "proxy-connection", "te"];

// /target[:port]/real/path?query  ->  where to forward
function parseTarget(reqUrl) {
  const u = new URL(reqUrl, "http://x");
  const segs = u.pathname.replace(/^\/+/, "").split("/");
  const target = segs[0];
  if (!target) return null;
  const [hostname, port] = target.split(":");
  const plain = port ? PLAIN_HTTP_PORTS.has(port) : false;
  const hostPort = port ? `${hostname}:${port}` : hostname;
  const realPath = "/" + segs.slice(1).join("/") + u.search;
  return { plain, hostPort, realPath };
}

const server = http.createServer(async (req, res) => {
  try {
    const t = parseTarget(req.url);
    if (!t) {
      res.writeHead(200, { "content-type": "text/plain" });
      return res.end("Service Operational");
    }
    const headers = { ...req.headers };
    for (const h of HOP) delete headers[h];

    const hasBody = req.method !== "GET" && req.method !== "HEAD";
    const upstream = await fetch(`${t.plain ? "http" : "https"}://${t.hostPort}${t.realPath}`, {
      method: req.method,
      headers,
      body: hasBody ? Readable.toWeb(req) : undefined,
      redirect: "manual",
      duplex: "half",
    });

    const out = {};
    upstream.headers.forEach((v, k) => {
      if (!["transfer-encoding", "content-encoding", "content-length", "connection"].includes(k)) out[k] = v;
    });
    res.writeHead(upstream.status, out);
    if (upstream.body) Readable.fromWeb(upstream.body).pipe(res);
    else res.end();
  } catch {
    res.writeHead(404);
    res.end("Not Found");
  }
});

// ───── WebSocket ─────
const wss = new WebSocketServer({
  noServer: true,
  handleProtocols: (protocols) => protocols.values().next().value,
});

server.on("upgrade", (req, socket, head) => {
  const t = parseTarget(req.url);
  if (!t) return socket.destroy();

  const protoHeader = req.headers["sec-websocket-protocol"];
  const protocols = protoHeader
    ? protoHeader.split(",").map((s) => s.trim()).filter(Boolean)
    : [];

  wss.handleUpgrade(req, socket, head, (client) => {
    const upstream = new WebSocket(
      `${t.plain ? "ws" : "wss"}://${t.hostPort}${t.realPath}`,
      protocols
    );
    const queue = [];

    client.on("message", (data, isBinary) => {
      if (upstream.readyState === WebSocket.OPEN) upstream.send(data, { binary: isBinary });
      else queue.push([data, isBinary]);
    });
    upstream.on("open", () => {
      for (const [d, b] of queue) upstream.send(d, { binary: b });
      queue.length = 0;
    });
    upstream.on("message", (data, isBinary) => {
      if (client.readyState === WebSocket.OPEN) client.send(data, { binary: isBinary });
    });

    const closeBoth = () => {
      try { client.close(); } catch { /* ignore */ }
      try { upstream.close(); } catch { /* ignore */ }
    };
    client.on("close", closeBoth);
    client.on("error", closeBoth);
    upstream.on("close", closeBoth);
    upstream.on("error", closeBoth);
  });
});

server.listen(PORT, "0.0.0.0", () => console.log(`relay listening on ${PORT}`));
