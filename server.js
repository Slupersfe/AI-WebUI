import express from 'express';
import { WebSocketServer } from 'ws';
import cors from 'cors';
import { createServer } from 'http';
import { Readable } from 'stream';

const app = express();
const PORT = 3000;
const OLLAMA_URL = 'http://localhost:11434';
const MODEL = 'hf.co/LiquidAI/LFM2.5-350M-GGUF:Q4_K_M';

app.use(cors());
app.use(express.static('public'));

const server = createServer(app);
const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  let abortController = null;

  ws.on('message', async (message) => {
    try {
      const data = JSON.parse(message);

      if (data.type === 'chat') {
        abortController = new AbortController();

        const response = await fetch(`${OLLAMA_URL}/api/chat`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: MODEL,
            messages: [{ role: 'user', content: data.message }],
            stream: true
          }),
          signal: abortController.signal
        });

        if (!response.ok) {
          ws.send(JSON.stringify({ type: 'error', error: `Ollama error: ${response.status}` }));
          return;
        }

        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';

        const readStream = async () => {
          try {
            while (true) {
              const { done, value } = await reader.read();
              if (done) break;

              buffer += decoder.decode(value, { stream: true });
              const lines = buffer.split('\n');
              buffer = lines.pop();

              for (const line of lines) {
                if (line.trim()) {
                  try {
                    const parsed = JSON.parse(line);
                    if (parsed.message?.content) {
                      ws.send(JSON.stringify({ type: 'chunk', content: parsed.message.content }));
                    }
                    if (parsed.done) {
                      ws.send(JSON.stringify({ type: 'done' }));
                      return;
                    }
                  } catch (e) {}
                }
              }
            }
          } catch (e) {
            if (e.name !== 'AbortError') {
              ws.send(JSON.stringify({ type: 'error', error: e.message }));
            }
          }
        };

        readStream();
      }
    } catch (e) {
      ws.send(JSON.stringify({ type: 'error', error: e.message }));
    }
  });

  ws.on('close', () => {
    if (abortController) {
      abortController.abort();
    }
  });
});

server.listen(PORT, () => {
  console.log(`Chat server running at http://localhost:${PORT}`);
});
