"""Agent chat endpoint. The contract is fixed here; the LangGraph agent is plugged in later.

TODO (ML/AI): build the agent in services/agent and call it from `chat`. Its four tools
should call this API's own endpoints:
  vessel status      -> GET /vessels/{mmsi}
  ETA and factors    -> GET /vessels/{mmsi}/eta
  arrivals for port  -> GET /ports/{port}/arrivals
  weather on route   -> GET /vessels/{mmsi}/weather
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException

from ..schemas import ChatRequest, ChatResponse

router = APIRouter(prefix="/agent", tags=["agent"])


@router.post("/chat", response_model=ChatResponse)
async def chat(request: ChatRequest) -> ChatResponse:
    raise HTTPException(status_code=501, detail="Agent not implemented yet")
