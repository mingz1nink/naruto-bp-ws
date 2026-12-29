import { DurableObject } from "cloudflare:workers";

const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type",
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: CORS_HEADERS });
    }

    if (url.pathname === "/health" || (url.pathname === "/" && request.headers.get("Upgrade") !== "websocket")) {
      return new Response(
        JSON.stringify({ ok: true, service: "narutobp-ws", time: new Date().toISOString() }),
        { status: 200, headers: { "Content-Type": "application/json; charset=utf-8", ...CORS_HEADERS } }
      );
    }

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket Upgrade", { status: 426, headers: CORS_HEADERS });
    }

    const room = (url.searchParams.get("room") || "").replace(/\D/g, "").slice(0, 4);
    if (room.length !== 4) {
      return new Response("Invalid 4-digit room code", { status: 400, headers: CORS_HEADERS });
    }

    const id = env.ROOMS.idFromName("room:" + room);
    const stub = env.ROOMS.get(id);
    return stub.fetch(request);
  },
};

export class RoomRelay extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // 自动回复 ping -> pong，保持连接不断开且不唤醒 Durable Object 计费
    this.ctx.setWebSocketAutoResponse(
      new WebSocketRequestResponsePair("ping", "pong")
    );
  }

  async fetch(request) {
    const url = new URL(request.url);
    const clientId = (url.searchParams.get("clientId") || crypto.randomUUID()).slice(0, 64);
    const role = (url.searchParams.get("role") || "").slice(0, 16);

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];

    // 若同一 clientId 重连，先关闭旧连接避免幽灵会话
    for (const ws of this.ctx.getWebSockets()) {
      try {
        const meta = ws.deserializeAttachment();
        if (meta && meta.clientId === clientId) {
          ws.close(1000, "replaced");
        }
      } catch (_) {}
    }

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ clientId, role });

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, message) {
    const text = typeof message === "string" ? message : new TextDecoder().decode(message);
    if (!text || text === "ping") return;

    // 转发给房间内的其他所有连接
    for (const peer of this.ctx.getWebSockets()) {
      if (peer === ws) continue;
      try {
        peer.send(text);
      } catch (_) {}
    }
  }

  async webSocketClose(ws, code, reason) {
    let meta = null;
    try {
      meta = ws.deserializeAttachment();
    } catch (_) {}

    if (meta && meta.clientId && reason !== "replaced") {
      const leaveMsg = JSON.stringify({ _from: meta.clientId, _sys: "LEAVE" });
      for (const peer of this.ctx.getWebSockets()) {
        if (peer === ws) continue;
        try {
          peer.send(leaveMsg);
        } catch (_) {}
      }
    }

    try {
      ws.close(code || 1000, "bye");
    } catch (_) {}
  }

  async webSocketError(ws) {
    try {
      ws.close(1011, "error");
    } catch (_) {}
  }
}
