"""Assistant chat endpoint (FR-09): the text-to-query assistant in services/agent (package marley_agent).

A question becomes one query (rules first, a small Ollama model only when needed), the query runs
against this API's own endpoints in process (no network hop), and the answer is a fixed template:
  vessel status      -> GET /vessels/{mmsi}   (names resolved with GET /vessels/search)
  ETA and factors    -> GET /vessels/{mmsi}
  arrivals for port  -> GET /ports/{port}/arrivals (+ crew ETAs from GET /vessels)
  weather            -> GET /weather/latest, GET /vessels/{mmsi}/weather

503 when a question needs the LLM and Ollama is down or the model is not pulled, or when
AGENT_MAX_CONCURRENT questions are already being answered; 429 past AGENT_RATE_PER_MIN (app/security.py).
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx
from fastapi import APIRouter, HTTPException, Request

from ..schemas import ChatRequest, ChatResponse
from ..security import retry_after

router = APIRouter(prefix="/agent", tags=["agent"])
log = logging.getLogger("agent")
_lock = asyncio.Lock()


async def get_agent(request: Request) -> Any:
    app = request.app
    async with _lock:
        if getattr(app.state, "agent", None) is None:
            from marley_agent import create_agent

            settings = app.state.settings
            client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://marley", timeout=30)
            app.state.agent = create_agent(client, settings.ollama_url, settings.agent_model)
    return app.state.agent


@router.post("/chat", response_model=ChatResponse)
async def chat(body: ChatRequest, request: Request) -> ChatResponse:
    from marley_agent import AgentUnavailable

    state = request.app.state
    wait = state.agent_limiter.acquire(request.client.host if request.client else "unknown")
    if wait:
        raise HTTPException(
            status_code=429,
            detail="Too many questions; wait a moment and ask again",
            headers={"Retry-After": retry_after(wait)},
        )
    if state.agent_slots.locked():
        raise HTTPException(status_code=503, detail="The assistant is busy; try again in a few seconds")

    agent = await get_agent(request)
    try:
        async with state.agent_slots:
            answer, conversation_id, sources = await asyncio.wait_for(
                agent.chat(body.message, body.conversation_id), timeout=state.settings.agent_timeout_s
            )
    except AgentUnavailable as error:
        raise HTTPException(status_code=503, detail=str(error)) from error
    except TimeoutError as error:
        raise HTTPException(status_code=504, detail="The assistant took too long; try a shorter question") from error
    return ChatResponse(answer=answer, conversation_id=conversation_id, sources=sources)
