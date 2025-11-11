import { Hono } from "hono";

type Bindings = {
  MATCHER: DurableObjectNamespace;
};

const app = new Hono<{ Bindings: Bindings }>();

// ヘルスチェック（オプション）
app.get("/", (c) => c.json({ status: "ok" }));

// WebSocketエンドポイント
app.get("/ws", async (c) => {
  const id = c.env.MATCHER.idFromName("global");
  const stub = c.env.MATCHER.get(id);
  return stub.fetch(c.req.raw);
});

export default app;

// Durable Object
export class WebSocketMatcher {
  private waiting: WebSocket[] = [];
  private pairs: Map<WebSocket, WebSocket> = new Map();

  constructor(private state: DurableObjectState) {}

  async fetch(request: Request): Promise<Response> {
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 400 });
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    this.state.acceptWebSocket(server);
    this.waiting.push(server);

    if (this.waiting.length >= 2) {
      const [a, b] = this.waiting.splice(0, 2);
      
      this.pairs.set(a, b);
      this.pairs.set(b, a);

      a.send(JSON.stringify({ type: "pair", role: "offer" }));
      b.send(JSON.stringify({ type: "pair", role: "answer" }));
    }

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer) {
    const peer = this.pairs.get(ws);
    peer?.send(message);
  }

  async webSocketClose(ws: WebSocket) {
    const peer = this.pairs.get(ws);
    if (peer) {
      peer.close(1000, "Peer disconnected");
      this.pairs.delete(peer);
    }
    this.pairs.delete(ws);
    
    const index = this.waiting.indexOf(ws);
    if (index !== -1) this.waiting.splice(index, 1);
  }
}