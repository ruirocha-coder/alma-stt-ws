import http from "http";
import { WebSocketServer, WebSocket } from "ws";
import { URL } from "url";

const PORT = process.env.PORT || 8080;
const DEEPGRAM_API_KEY = process.env.DEEPGRAM_API_KEY;

// Modelo / língua — podes mudar mais tarde sem re-deploy (só restart)
const DG_MODEL = process.env.DG_MODEL || "nova-2-general";
const DG_LANGUAGE = process.env.DG_LANGUAGE || "pt-PT"; // "pt" também funciona
const DG_SAMPLE_RATE = Number(process.env.DG_SAMPLE_RATE || 16000); // PCM 16 kHz

if (!DEEPGRAM_API_KEY) {
  console.warn("⚠️  DEEPGRAM_API_KEY não definida. O WS vai recusar ligações.");
}

// HTTP simples (healthcheck)
const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("ok");
    return;
  }
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Alma STT WS (Deepgram proxy)");
});

// WebSocket /stt
const wss = new WebSocketServer({ server, path: "/stt" });

wss.on("connection", (client, req) => {
  if (!DEEPGRAM_API_KEY) {
    try {
      client.close(1011, "DEEPGRAM_API_KEY missing");
    } catch {}
    return;
  }

  // Cria a ligação Realtime para Deepgram
  const dgURL = new URL("wss://api.deepgram.com/v1/listen");
  dgURL.searchParams.set("model", DG_MODEL);
  dgURL.searchParams.set("language", DG_LANGUAGE);
  dgURL.searchParams.set("encoding", "linear16");
  dgURL.searchParams.set("sample_rate", String(DG_SAMPLE_RATE));
  dgURL.searchParams.set("smart_format", "true");
  dgURL.searchParams.set("interim_results", "true");

  const dg = new WebSocket(dgURL.toString(), {
    headers: { Authorization: "Token " + DEEPGRAM_API_KEY },
  });

  let clientAlive = true;
  let dgAlive = false;

  // Keepalive para Railway não cortar ligações inativas
  const pingIv = setInterval(() => {
    try {
      if (client.readyState === WebSocket.OPEN) client.ping();
      if (dg.readyState === WebSocket.OPEN) dg.ping();
    } catch {}
  }, 15000);

  client.on("pong", () => {
    clientAlive = true;
  });

  dg.on("open", () => {
    dgAlive = true;
    safeSend(client, { type: "ready" });
  });

  dg.on("message", (data, isBinary) => {
    if (isBinary) return; // DG envia texto (JSON) nas mensagens de transcript
    try {
      const msg = JSON.parse(data.toString());
      // Deepgram retorna: { is_final, channel: { alternatives: [{ transcript: "..." }] } }
      const transcript = msg?.channel?.alternatives?.[0]?.transcript ?? "";
      const isFinal = !!msg?.is_final;
      if (transcript) {
        safeSend(client, { type: "transcript", transcript, isFinal });
      }
    } catch (e) {
      safeSend(client, { type: "error", source: "deepgram-parse", message: String(e) });
    }
  });

  dg.on("error", (err) => {
    safeSend(client, { type: "error", source: "deepgram", message: String(err) });
    try { client.close(1011, "deepgram error"); } catch {}
  });

  dg.on("close", () => {
    dgAlive = false;
    safeSend(client, { type: "end" });
    try { client.close(1000, "deepgram closed"); } catch {}
  });

  client.on("message", (data, isBinary) => {
    // O frontend deve enviar PCM16 16k (ArrayBuffer) continuamente enquanto fala.
    if (isBinary) {
      if (dg.readyState === WebSocket.OPEN) {
        dg.send(data, { binary: true });
      }
      return;
    }

    // Mensagens de controlo (texto)
    const text = data.toString();
    if (text === "end" || text === "stop") {
      // Fechar stream no Deepgram
      if (dg.readyState === WebSocket.OPEN) {
        dg.send(JSON.stringify({ type: "CloseStream" }));
      }
      return;
    }

    // Se o cliente quiser trocar settings on-the-fly (opcional)
    // e.g.: {type:"config", language:"pt-PT"}
    try {
      const j = JSON.parse(text);
      if (j?.type === "config") {
        // Nota: Deepgram Realtime não muda estes via mensagem depois de abrir
        // (estão no query string). Se quiseres, fecha e reabre com novos params.
        safeSend(client, { type: "info", message: "Config update not supported live." });
      }
    } catch {
      // ignora
    }
  });

  client.on("error", (err) => {
    // Erro do cliente — fecha ambos
    try { client.close(); } catch {}
    try { if (dg.readyState === WebSocket.OPEN) dg.close(); } catch {}
  });

  client.on("close", () => {
    clearInterval(pingIv);
    try { if (dg.readyState === WebSocket.OPEN) dg.close(); } catch {}
  });
});

function safeSend(ws, obj) {
  try {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(obj));
    }
  } catch {}
}

server.listen(PORT, () => {
  console.log(`🔊 Alma STT WS a escutar na porta ${PORT}`);
  console.log(`   Deepgram: model=${DG_MODEL} lang=${DG_LANGUAGE} sr=${DG_SAMPLE_RATE}`);
});
