"""Question -> query. Rules first (instant), the small LLM only when the rules cannot tell.

A query is one intent and its arguments:
  vessel_status   where a vessel is, its speed and destination      (vessel)
  vessel_eta      when a vessel arrives                             (vessel)
  vessel_weather  weather along a vessel's route                    (vessel)
  port_arrivals   vessels expected at a port in the next N hours    (port, hours)
  port_weather    weather at a port                                 (port)
  help            anything else
"""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass, replace
from typing import Any

import httpx

INTENTS = ("vessel_status", "vessel_eta", "vessel_weather", "port_arrivals", "port_weather", "help")
VESSEL_INTENTS = {"vessel_status", "vessel_eta", "vessel_weather"}
PORT_INTENTS = {"port_arrivals", "port_weather"}

MMSI = re.compile(r"\b(\d{9})\b")
HOURS = re.compile(r"\b(\d{1,3})\s*(?:h|hr|hrs|hour|hours)\b")
HOURS_WORD = re.compile(r"\d{1,3}(?:h|hr|hrs|hour|hours)", re.IGNORECASE)  # "24hrs": a time window, not a name
WORD = re.compile(r"[\w'-]+")

WEATHER = {
    "weather",
    "wind",
    "windy",
    "winds",
    "temperature",
    "temp",
    "cold",
    "warm",
    "hot",
    "rain",
    "raining",
    "gust",
    "gusts",
    "wave",
    "waves",
    "visibility",
    "fog",
    "foggy",
    "storm",
    "stormy",
    "snow",
    "conditions",
    "degrees",
    "forecast",
    "sea",
}
ARRIVAL = {
    "arrive",
    "arrives",
    "arriving",
    "arrival",
    "arrivals",
    "expected",
    "expect",
    "incoming",
    "coming",
    "eta",
    "when",
    "due",
    "inbound",
    "calling",
    "reach",
    "reaches",
    "get",
}
STATUS = {
    "where",
    "position",
    "located",
    "location",
    "speed",
    "status",
    "heading",
    "course",
    "doing",
    "destination",
    "going",
    "bound",
    "moving",
    "fast",
    "find",
    "track",
    "show",
}
GREETING = {"hi", "hello", "hey", "help", "thanks", "thank", "morning", "evening", "who", "yo"}
FOLLOW_UP = {"it", "its", "it's", "she", "her", "there", "that", "this", "same"}
FILLER = (
    {
        "the",
        "a",
        "an",
        "is",
        "are",
        "was",
        "be",
        "of",
        "for",
        "at",
        "in",
        "to",
        "on",
        "from",
        "into",
        "with",
        "what",
        "what's",
        "whats",
        "which",
        "will",
        "does",
        "do",
        "did",
        "can",
        "could",
        "would",
        "you",
        "me",
        "tell",
        "about",
        "please",
        "now",
        "right",
        "currently",
        "current",
        "today",
        "tomorrow",
        "next",
        "last",
        "hour",
        "hours",
        "h",
        "how",
        "vessel",
        "vessels",
        "ship",
        "ships",
        "boat",
        "boats",
        "mmsi",
        "route",
        "like",
        "and",
        "any",
        "there",
        "my",
        "i",
        "port",
        "harbour",
        "harbor",
        "time",
        "by",
        "near",
        "around",
        "?",
        "many",
        "much",
        "it",
        "its",
        "it's",
        "she",
        "her",
        "that",
        "this",
        "same",
        "up",
        "out",
        "going",
        "been",
        "late",
        "early",
        "week",
        "day",
        "days",
    }
    | WEATHER
    | ARRIVAL
    | STATUS
    | GREETING
)


@dataclass(frozen=True)
class Query:
    intent: str
    vessel: str = ""  # a 9-digit MMSI or a name
    port: str = ""  # a UN/LOCODE (resolved), else the text as given
    hours: int = 24
    by: str = "rules"  # "rules" or "llm": shown in logs, useful to tune the rules


def fold(text: str) -> str:
    """Upper case without accents (TROMSØ -> TROMSO, ÅLESUND -> ALESUND)."""
    text = text.upper().replace("Ø", "O").replace("Æ", "AE")
    return "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c))


class Ports:
    """Port names and AIS aliases -> port record, for spotting a port in a question or a destination."""

    def __init__(self, ports: list[dict[str, Any]]) -> None:
        self.by_id = {p["port_id"]: p for p in ports}
        self.names: dict[str, dict[str, Any]] = {}
        for port in ports:
            for alias in [port["name"], port["port_id"], *port.get("aliases", [])]:
                key = fold(alias).strip()
                if len(key) >= 3:  # "NO" and the like would match ordinary words
                    self.names.setdefault(key, port)

    def lookup(self, text: str) -> dict[str, Any] | None:
        text = text.strip()
        return self.by_id.get(text.upper()) or self.names.get(fold(text))

    def find(self, words: list[str]) -> tuple[dict[str, Any] | None, set[int]]:
        """The longest run of words (up to 3) naming a port, and the positions of those words."""
        folded = [fold(w) for w in words]
        for size in (3, 2, 1):
            for start in range(len(words) - size + 1):
                port = self.names.get(" ".join(folded[start : start + size]))
                if port:
                    return port, set(range(start, start + size))
        return None, set()


def parse_rules(text: str, ports: Ports, previous: Query | None = None) -> Query | None:
    """A query from keywords, an MMSI and known port names; None when the question needs the LLM."""
    words = WORD.findall(text)
    lower = [w.lower() for w in words]
    keys = set(lower)
    hours = _hours(text.lower())

    mmsi = MMSI.search(text)
    port, used = ports.find(words) if not mmsi else (None, set())
    rest = [
        w
        for i, w in enumerate(words)
        if i not in used and w.lower() not in FILLER and not w.isdigit() and not HOURS_WORD.fullmatch(w)
    ]
    vessel = mmsi.group(1) if mmsi else " ".join(rest)

    weather, arrival, status = bool(keys & WEATHER), bool(keys & ARRIVAL), bool(keys & STATUS)
    if not (mmsi or port or vessel):
        if keys & FOLLOW_UP and previous and (weather or arrival or status):
            return _follow_up(previous, weather, arrival, hours)
        if keys <= FILLER and keys & GREETING:
            return Query("help")
        return None
    if not (weather or arrival or status) and not mmsi and not port:
        return None  # a bare word: a vessel name or something else; the LLM decides

    if port and not (mmsi or vessel):
        return Query("port_weather" if weather else "port_arrivals", port=port["port_id"], hours=hours)
    if port and weather and not mmsi:
        return Query("port_weather", port=port["port_id"])
    intent = "vessel_weather" if weather else "vessel_eta" if arrival else "vessel_status"
    return Query(intent, vessel=vessel, hours=hours)


def _follow_up(previous: Query, weather: bool, arrival: bool, hours: int | None) -> Query:
    if previous.vessel:
        intent = "vessel_weather" if weather else "vessel_eta" if arrival else "vessel_status"
        return replace(previous, intent=intent, by="rules")
    intent = "port_weather" if weather else "port_arrivals"
    return replace(previous, intent=intent, hours=hours or previous.hours, by="rules")


def _hours(text: str) -> int:
    match = HOURS.search(text)
    if match:
        return max(1, min(int(match.group(1)), 168))
    if "tomorrow" in text:
        return 48
    if "week" in text:
        return 168
    return 24


# ---------------------------------------------------------------- the small LLM

SYSTEM = """You turn a question about ship traffic in Norway into a query. Reply with JSON only.
intent is one of:
- vessel_status: where a vessel is, its speed, status, destination
- vessel_eta: when a vessel arrives, its ETA
- vessel_weather: weather on a vessel's route
- port_arrivals: vessels expected at or arriving in a port
- port_weather: weather at a port or town
- help: anything else
vessel: the vessel name or 9-digit MMSI from the question, else "".
port: the port or town name from the question, else ""."""

SCHEMA = {
    "type": "object",
    "properties": {
        "intent": {"type": "string", "enum": list(INTENTS)},
        "vessel": {"type": "string"},
        "port": {"type": "string"},
    },
    "required": ["intent", "vessel", "port"],
}


class ModelUnavailable(RuntimeError):
    """Ollama cannot be reached or the model is not pulled."""


class LlmParser:
    """One short, schema-constrained Ollama call: no tools, no reasoning, a few dozen tokens out."""

    def __init__(self, ollama_url: str, model: str, timeout_s: float = 60.0) -> None:
        self.model = model
        self.client = httpx.AsyncClient(
            base_url=ollama_url.rstrip("/"),
            timeout=httpx.Timeout(timeout_s, connect=5.0),  # no Ollama: fail fast
        )
        self.think = True  # send "think": false; dropped if this Ollama rejects the field

    async def __call__(self, text: str, ports: Ports, previous: Query | None = None) -> Query:
        body: dict[str, Any] = {
            "model": self.model,
            "stream": False,
            "format": SCHEMA,
            "keep_alive": "30m",
            "options": {"temperature": 0, "num_ctx": 1024, "num_predict": 48},
            "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": text[:500]}],
        }
        if self.think:
            body["think"] = False
        try:
            response = await self.client.post("/api/chat", json=body)
            if response.status_code == 400 and "think" in response.text and self.think:
                self.think = False
                return await self(text, ports, previous)
        except httpx.TransportError as error:
            raise ModelUnavailable("The local LLM is not reachable: start the ai profile (Ollama)") from error
        if response.status_code == 404:
            raise ModelUnavailable(f"The LLM model '{self.model}' is not pulled in Ollama")
        response.raise_for_status()
        try:
            data = json.loads(response.json()["message"]["content"])
        except (KeyError, ValueError, TypeError):
            return Query("help", by="llm")
        if not isinstance(data, dict):  # valid JSON that ignored the schema
            return Query("help", by="llm")
        intent = data.get("intent") if data.get("intent") in INTENTS else "help"
        vessel, port_text = str(data.get("vessel") or "").strip(), str(data.get("port") or "").strip()
        port = ports.lookup(port_text) if port_text else None
        if intent in VESSEL_INTENTS and not vessel and previous and previous.vessel:
            vessel = previous.vessel
        if intent in PORT_INTENTS and not port_text and previous and previous.port:
            port_text = previous.port
        return Query(
            intent, vessel=vessel, port=port["port_id"] if port else port_text, hours=_hours(text.lower()), by="llm"
        )

    async def aclose(self) -> None:
        await self.client.aclose()
