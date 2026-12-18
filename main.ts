// main.ts — same relay logic as the Supabase version, runs as a normal Deno server
const PLAIN_HTTP_PORTS = new Set(["80", "8080", "8880", "2052", "2082", "2086", "2095"]);
const LISTEN_PORT = Number(Deno.env.get("PORT") ?? "8080");

Deno.serve({ port: LISTEN_PORT, hostname: "0.0.0.0" }, async (req: Request) => {
  try {
    const url = new URL(req.url);

    const segs = url.pathname.replace(/^\/+/, "").split("/");
    const target = segs[0];
    if (!target) return new Response("Service Operational", { status: 200 });

    const realPath = "/" + segs.slice(1).join("/") + url.search;
    const [hostname, port] = target.split(":");
    const plain = port ? PLAIN_HTTP_PORTS.has(port) : false;
    const hostPort = port ? `${hostname}:${port}` : hostname;

    // ───── WebSocket ─────
    if (req.headers.get("upgrade")?.toLowerCase() === "websocket") {
      const wsUrl = `${plain ? "ws" : "wss"}://${hostPort}${realPath}`;
      const protoHeader = req.headers.get("sec-websocket-protocol");
      const protocols = protoHeader
        ? protoHeader.split(",").map((s) => s.trim()).filter(Boolean)
        : [];

      const { socket: client, response } = Deno.upgradeWebSocket(req, {
        protocol: protocols[0],
      });
      const upstream = new WebSocket(wsUrl, protocols);
      client.binaryType = "arraybuffer";
      upstream.binaryType = "arraybuffer";

      const queue: (string | ArrayBuffer)[] = [];
      client.onmessage = (e) => {
        if (upstream.readyState === WebSocket.OPEN) upstream.send(e.data);
        else queue.push(e.data);
      };
      upstream.onopen = () => {
        for (const m of queue) upstream.send(m);
        queue.length = 0;
      };
      upstream.onmessage = (e) => {
        if (client.readyState === WebSocket.OPEN) client.send(e.data);
      };

      const closeBoth = () => {
        try { client.close(); } catch { /* ignore */ }
        try { upstream.close(); } catch { /* ignore */ }
      };
      client.onclose = closeBoth;
      client.onerror = closeBoth;
      upstream.onclose = closeBoth;
      upstream.onerror = closeBoth;

      return response;
    }

    // ───── HTTP عادی ─────
    const headers = new Headers(req.headers);
    headers.delete("host");
    return await fetch(`${plain ? "http" : "https"}://${hostPort}${realPath}`, {
      method: req.method,
      headers,
      body: req.body,
      redirect: "manual",
      // @ts-ignore: streaming body
      duplex: "half",
    });
  } catch (_e) {
    return new Response("Not Found", { status: 404 });
  }
});
