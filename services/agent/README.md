# AI agent (LangGraph + Ollama) — TODO

The spec calls for one LangGraph agent behind FastAPI, using a small local LLM (3–4B parameters) served by Ollama (profile `ai`).

- **Endpoint:** `POST /agent/chat` is already defined in `services/api/app/routers/agent.py` and returns 501 for now.
- **Tools:** the agent's four tools call the API: `GET /vessels/{mmsi}`, `GET /vessels/{mmsi}/eta`, `GET /ports/{port}/arrivals` and `GET /vessels/{mmsi}/weather`.
- **Answers:** cite the data used, and say so when an endpoint returns 404 (data missing).
- **Model:** pull it once with `docker compose exec ollama ollama pull <model>`.
