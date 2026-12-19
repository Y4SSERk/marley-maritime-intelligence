"""MARLEY's assistant (FR-09): text to query, query to API, API data to a templated answer.

  question --rules--> query          instant; keywords, MMSIs and the port list
           --LLM----> query          only when the rules cannot tell; one small, schema-constrained call
  query --MARLEY API--> data --template--> answer

The LLM never writes the answer, so it cannot invent values, and a sub-1B model is enough. The last
query of each conversation is kept (bounded) so "and the weather there?" follows on.
"""

from __future__ import annotations

import logging
import time
import uuid
from collections import OrderedDict
from typing import Protocol

import httpx

from .answers import Answers, Api
from .parse import ModelUnavailable, Ports, Query, parse_rules

MAX_CONVERSATIONS = 200
PORTS_TTL_S = 3600
log = logging.getLogger("agent")


class AgentUnavailable(RuntimeError):
    """The question needed the LLM, and the LLM cannot be reached or the model is not pulled."""


class Parser(Protocol):
    async def __call__(self, text: str, ports: Ports, previous: Query | None = None) -> Query: ...


class Agent:
    def __init__(self, client: httpx.AsyncClient, llm: Parser | None) -> None:
        self.client = client  # the MARLEY API
        self.llm = llm
        self.last: OrderedDict[str, Query] = OrderedDict()
        self._ports: Ports | None = None
        self._ports_at = 0.0

    async def ports(self, api: Api) -> Ports:
        if self._ports is None or time.monotonic() - self._ports_at > PORTS_TTL_S:
            try:
                status, ports = await api.get("/ports")
            except Exception:  # no port list: answer without one, retry on the next question
                log.warning("agent: port list unavailable", exc_info=True)
                return self._ports or Ports([])
            self._ports, self._ports_at = Ports(ports if status == 200 else []), time.monotonic()
        return self._ports

    async def chat(self, message: str, conversation_id: str | None = None) -> tuple[str, str, list[str]]:
        """(answer, conversation id, sources)."""
        started = time.monotonic()
        conversation_id = conversation_id or uuid.uuid4().hex
        previous = self.last.pop(conversation_id, None)
        api = Api(self.client)
        ports = await self.ports(api)
        api.sources.clear()  # the port list is lookup data, not a source of the answer

        query = parse_rules(message, ports, previous)
        if query is None:
            if self.llm is None:
                query = Query("help")
            else:
                try:
                    query = await self.llm(message, ports, previous)
                except ModelUnavailable as error:
                    raise AgentUnavailable(str(error)) from error

        answer, resolved = await Answers(api, ports)(query)
        if resolved.vessel or resolved.port:
            self.last[conversation_id] = resolved
        elif previous:
            self.last[conversation_id] = previous
        while len(self.last) > MAX_CONVERSATIONS:
            self.last.popitem(last=False)
        log.info("agent %s via %s in %.1f s", resolved.intent, query.by, time.monotonic() - started)
        return answer, conversation_id, list(dict.fromkeys(api.sources))
