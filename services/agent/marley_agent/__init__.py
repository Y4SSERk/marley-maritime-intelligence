"""MARLEY assistant: questions -> queries over the MARLEY API, with a small local LLM (Ollama) as fallback."""

from __future__ import annotations

import httpx

from .assistant import Agent, AgentUnavailable
from .parse import LlmParser

__all__ = ["Agent", "AgentUnavailable", "create_agent"]


def create_agent(client: httpx.AsyncClient, ollama_url: str, model: str) -> Agent:
    # The model only classifies a question into a query (a few dozen JSON tokens), so the smallest
    # instruction-tuned model works; it is not called at all when the rules understand the question.
    return Agent(client, LlmParser(ollama_url, model))
