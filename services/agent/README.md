# Assistant (FR-09)

The chat assistant behind `POST /agent/chat`. It turns a question into one query over the MARLEY API and answers
from a fixed template. Package `marley_agent`, built into the `marley/app` image and loaded by the API on the
first question.

```
question --rules--> query     instant: keywords, 9-digit MMSIs and the port list (names and AIS aliases)
         --LLM----> query     only when the rules cannot tell: one Ollama call, JSON schema, no reasoning
query --MARLEY API--> data --template--> answer
```

| Intent | API endpoints | Answers |
|---|---|---|
| `vessel_status` | `GET /vessels/search`, `GET /vessels/{mmsi}` | position, speed, course, status, destination, ETA |
| `vessel_eta` | `GET /vessels/{mmsi}` | MARLEY ETA, gap to the crew's AIS ETA, main factors; the crew ETA when there is no prediction |
| `vessel_weather` | `GET /vessels/{mmsi}/weather` | Frost observations near the route to the destination |
| `port_arrivals` | `GET /ports/{port}/arrivals`, `GET /vessels` | vessels expected in the next N hours (crew ETAs until a model is trained), recent arrivals |
| `port_weather` | `GET /weather/latest` | temperature, wind and Beaufort name, gusts, waves, rain at the nearest station |
| `help` | none | what the assistant can answer |

- **Fast:** most questions never reach the LLM. When one does, the model writes about 30 tokens of JSON, so the
  smallest instruction model is enough (`qwen3.5:0.8b`, about 0.5 GB).
- **No invented values:** the LLM only picks the intent and names; every number in an answer comes from the API.
- **Citations:** every endpoint called is returned in `sources` and shown under the answer.
- **Follow-ups:** the last vessel or port of each conversation is kept (200 conversations), so "when will it
  arrive?" or "and the weather there?" work.
- **Errors:** 503 only when a question needs the LLM and Ollama is down or the model is not pulled; 504 after 60 s.

## Setup

```bash
docker compose --profile core --profile ai up -d
docker compose exec ollama ollama pull qwen3.5:0.8b     # once; AGENT_MODEL in .env picks another model
```

Ollama already installed on your machine? Skip the `ai` profile and set `OLLAMA_URL=http://host.docker.internal:11434`
(and `AGENT_MODEL` to a model you have) in `.env`. Any small instruction model works; tool calling is not needed.

## Tests

`uv run pytest -q` in this folder: the rules, the templates against a mock API, and the LLM fallback with a fake
model (no Ollama).
