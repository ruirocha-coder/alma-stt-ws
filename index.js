// index.js (ou o entrypoint do teu micro-serviço alma-stt-ws)
import http from "http";
import { WebSocketServer, WebSocket } from "ws";
import { URL } from "url";

const PORT = process.env.PORT || 8080;
const DEEPGRAM_API_KEY = process.env.DEEPGRAM_API_KEY;

// Modelo / língua — configuráveis
const DG_MODEL = process.env.DG_MODEL || "nova-2-general";
const DG_LANGUAGE = process.env.DG_LANGUAGE || "pt-PT"; // "pt" também funciona
const DG_SAMPLE_RATE = Number(process.env.DG_SAMPLE_RATE || 16000); // PCM 16k
const DG_ENDPOINTING_MS = Number(process.env.DG_ENDPOINTING_MS || 1200); // silêncio para fechar frase
const UTTERANCE_FLUSH_MS = Number(process.env.UTTERANCE_FLUSH_MS || 700); // debounce para “colar” finals

if (!DEEPGRAM_API_KEY) {
  console.warn("⚠️  DEEPGRAM_API_KEY não definida. O WS vai recusar ligações.");
}

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("ok");
    return;
  }
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Alma STT WS (Deepgram proxy)");
});

const wss = new WebSocketServer({ server, path: "/stt" });

wss.on("connection", (client) => {
  if (!DEEPGRAM_API_KEY) {
    try { client.close(1011, "DEEPGRAM_API_KEY missing"); } catch {}
    return;
  }

  // Ligação Realtime à Deepgram
  const dgURL = new URL("wss://api.deepgram.com/v1/listen");
  dgURL.searchParams.set("model", DG_MODEL);
  dgURL.searchParams.set("language", DG_LANGUAGE);
  dgURL.searchParams.set("encoding", "linear16");
  dgURL.searchParams.set("sample_rate", String(DG_SAMPLE_RATE));
  dgURL.searchParams.set("smart_format", "true");
  dgURL.searchParams.set("interim_results", "true");
  dgURL.searchParams.set("endpointing", String(DG_ENDPOINTING_MS));
  dgURL.searchParams.set("no_delay", "true"); // latência mais baixa

  const dg = new WebSocket(dgURL.toString(), {
    headers: { Authorization: "Token " + DEEPGRAM_API_KEY },
  });

  // Agregador de frase
  let agg = "";
  let flushTimer = null;

  function flushUtterance(immediate = false) {
    if (flushTimer) { clearTimeout(flushTimer); flushTimer = null; }
    const out = agg.replace(/\s+/g, " ").trim();
    agg = "";
    if (out) sendSafe(client, { type: "utterance", transcript: out });
  }

  function scheduleFlush() {
    if (flushTimer) { clearTimeout(flushTimer); }
    flushTimer = setTimeout(() => flushUtterance(), UTTERANCE_FLUSH_MS);
  }

  // Keepalive
  const pingIv = setInterval(() => {
    try {
      if (client.readyState === WebSocket.OPEN) client.ping();
      if (dg.readyState === WebSocket.OPEN) dg.ping();
    } catch {}
  }, 15000);

  dg.on("open", () => sendSafe(client, { type: "ready" }));

  dg.on("message", (data, isBinary) => {
    if (isBinary) return;
    let msg;
    try { msg = JSON.parse(data.toString()); }
    catch { return; }

    const transcript = msg?.channel?.alternatives?.[0]?.transcript ?? "";
    const isFinal = !!msg?.is_final;
    // Alguns modelos podem sinalizar um “speech_final”/“utterance_end” — se vier, usamos para flush imediato
    const utteranceEnded =
      !!msg?.speech_final || msg?.type === "UtteranceEnd" || msg?.type === "utterance_end";

    // Parciais vão para UI (opcional)
    if (!isFinal && transcript) {
      sendSafe(client, { type: "partial", transcript });
      return;
    }

    // Finals — agregamos e decidimos quando emitir uma única frase
    if (isFinal && transcript) {
      if (agg) agg += " ";
      agg += transcript;

      const hasPunct = /[.!?…:]\s*$/.test(transcript);
      const words = agg.trim().split(/\s+/).filter(Boolean).length;

      if (utteranceEnded || hasPunct || words >= 7) {
        flushUtterance(true);
      } else {
        scheduleFlush();
      }
      return;
    }

    // Outros tipos de mensagens de erro/info
    if (msg?.error) {
      sendSafe(client, { type: "error", source: "deepgram", message: String(msg.error) });
    }
  });

  dg.on("error", (err) => {
    sendSafe(client, { type: "error", source: "deepgram", message: String(err) });
    try { client.close(1011, "deepgram error"); } catch {}
  });

  dg.on("close", () => {
    flushUtterance(true);
    try { client.close(1000, "deepgram closed"); } catch {}
  });

  client.on("message", (data, isBinary) => {
    // Binário: frames PCM16/16k do browser
    if (isBinary) {
      if (dg.readyState === WebSocket.OPEN) dg.send(data, { binary: true });
      return;
    }

    // Texto: control messages
    const text = data.toString().trim();

    if (text === "stop" || text === "end") {
      // força fecho de enunciado
      try { if (dg.readyState === WebSocket.OPEN) dg.send(JSON.stringify({ type: "CloseStream" })); }
      catch {}
      // vamos esvaziar o que estiver acumulado em breve
      scheduleFlush();
      return;
    }

    // Futuro: aceitar “config” on-the-fly e reabrir DG com novos params, se precisares.
  });

  client.on("error", () => {
    try { client.close(); } catch {}
    try { if (dg.readyState === WebSocket.OPEN) dg.close(); } catch {}
  });

  client.on("close", () => {
    clearInterval(pingIv);
    try { if (dg.readyState === WebSocket.OPEN) dg.close(); } catch {}
  });
});

function sendSafe(ws, obj) {
  try { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
  catch {}
}

server.listen(PORT, () => {
  console.log(`🔊 Alma STT WS a escutar na porta ${PORT}`);
  console.log(`   Deepgram: model=${DG_MODEL} lang=${DG_LANGUAGE} sr=${DG_SAMPLE_RATE} endpointing=${DG_ENDPOINTING_MS}ms`);
});
