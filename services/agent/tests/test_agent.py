"""The assistant without Ollama: rule parsing, templated answers over a mock API, and the LLM fallback."""

from datetime import UTC, datetime

import httpx
import pytest

from marley_agent import Agent, AgentUnavailable
from marley_agent.answers import Answers, Api, duration
from marley_agent.parse import ModelUnavailable, Ports, Query, parse_rules

MMSI = 257000000
NOW = datetime(2026, 12, 4, 10, 0, tzinfo=UTC)
PORTS = [
    {"port_id": "NOBGO", "name": "Bergen", "lat": 60.4, "lon": 5.3, "radius_nm": 1.7, "aliases": ["BERGEN", "NOBGO"]},
    {"port_id": "NOTOS", "name": "Tromsø", "lat": 69.6, "lon": 18.9, "radius_nm": 1.5, "aliases": ["TROMSO", "TROMSØ"]},
]
STATION = {
    "station_id": "SN50540",
    "lat": 60.38,
    "lon": 5.33,
    "distance_km": 3.2,
    "observations": [
        {"element": "air_temperature", "value": 6.1, "unit": "degC", "observed_at": "2026-12-04T09:00:00Z"},
        {"element": "wind_speed", "value": 7.2, "unit": "m/s", "observed_at": "2026-12-04T09:00:00Z"},
        {"element": "wind_from_direction", "value": 225.0, "unit": "degrees", "observed_at": "2026-12-04T09:00:00Z"},
    ],
}


def handler(request: httpx.Request) -> httpx.Response:
    path, params = request.url.path, request.url.params
    if path == "/ports":
        return httpx.Response(200, json=PORTS)
    if path == "/vessels/search":
        if params["q"].upper() == "NORDIC STAR":
            return httpx.Response(
                200, json=[{"mmsi": 1, "name": "NORDIC STAR II"}, {"mmsi": MMSI, "name": "NORDIC STAR"}]
            )
        return httpx.Response(200, json=[])
    if path == f"/vessels/{MMSI}":
        return httpx.Response(
            200,
            json={
                "mmsi": MMSI,
                "position": {
                    "ts": "2026-12-04T09:58:00Z",
                    "lat": 60.1,
                    "lon": 5.0,
                    "sog": 12.3,
                    "cog": 40.0,
                    "nav_status": 0,
                },
                "static": {"name": "NORDIC STAR", "destination": "BERGEN", "ais_eta": "2026-12-04T12:30:00Z"},
                "prediction": {
                    "eta_predicted": "2026-12-04T12:00:00Z",
                    "ais_eta": "2026-12-04T12:30:00Z",
                    "ais_eta_minus_predicted_min": 30.0,
                    "factors": {"remaining_distance": 60.0, "wind": -4.0},
                },
            },
        )
    if path == "/ports/NOBGO/arrivals":
        return httpx.Response(
            200,
            json={
                "port": PORTS[0],
                "expected": [],
                "recent": [{"mmsi": 2, "name": "FJORD KING", "arrived_at": "2026-12-04T08:00:00Z"}],
            },
        )
    if path == "/vessels":
        return httpx.Response(
            200,
            json=[
                {"mmsi": MMSI, "name": "NORDIC STAR", "destination": "BERGEN", "ais_eta": "2026-12-04T12:30:00Z"},
                {"mmsi": 3, "name": "FAR AWAY", "destination": "BERGEN", "ais_eta": "2026-12-09T12:00:00Z"},
                {"mmsi": 4, "name": "ELSEWHERE", "destination": "OSLO", "ais_eta": "2026-12-04T11:00:00Z"},
            ],
        )
    if path == "/weather/latest":
        return httpx.Response(200, json=[STATION])
    return httpx.Response(404, json={"detail": f"No data for {path}"})


def client() -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="http://marley")


PORT_INDEX = Ports(PORTS)


@pytest.mark.parametrize(
    ("question", "expected"),
    [
        ("Which vessels are expected in Bergen in the next 12 hours?", Query("port_arrivals", port="NOBGO", hours=12)),
        ("What is the weather in Tromsø?", Query("port_weather", port="NOTOS")),
        ("how windy is it in tromso right now", Query("port_weather", port="NOTOS")),
        ("Where is NORDIC STAR?", Query("vessel_status", vessel="NORDIC STAR")),
        ("When will 257000000 arrive?", Query("vessel_eta", vessel="257000000")),
        ("When will NORDIC STAR arrive in Bergen?", Query("vessel_eta", vessel="NORDIC STAR")),
        ("Weather on the route of NORDIC STAR", Query("vessel_weather", vessel="NORDIC STAR")),
        ("eta of nordic star", Query("vessel_eta", vessel="nordic star")),
        ("hello", Query("help")),
        ("Bergen", Query("port_arrivals", port="NOBGO")),
    ],
)
def test_rules_turn_easy_questions_into_queries(question: str, expected: Query) -> None:
    assert parse_rules(question, PORT_INDEX) == expected


def test_rules_leave_unclear_questions_to_the_llm() -> None:
    assert parse_rules("Tell me something interesting", PORT_INDEX) is None
    assert parse_rules("NORDLYS", PORT_INDEX) is None


def test_follow_ups_reuse_the_previous_vessel() -> None:
    previous = Query("vessel_status", vessel=str(MMSI))
    assert parse_rules("and the weather there?", PORT_INDEX, previous) == Query("vessel_weather", vessel=str(MMSI))


async def test_vessel_eta_answer_resolves_names_and_cites_sources() -> None:
    api = Api(client())
    answer, resolved = await Answers(api, PORT_INDEX, now=NOW)(Query("vessel_eta", vessel="NORDIC STAR"))
    assert answer.startswith("MARLEY expects NORDIC STAR (MMSI 257000000) at Bergen (NOBGO) at 12:00 UTC (in 2 h)")
    assert "30 min later" in answer and "remaining distance +60 min" in answer
    assert resolved.vessel == str(MMSI)
    assert api.sources == ["GET /vessels/search", f"GET /vessels/{MMSI}"]


async def test_arrivals_fall_back_to_crew_etas() -> None:
    answer, _ = await Answers(Api(client()), PORT_INDEX, now=NOW)(Query("port_arrivals", port="NOBGO", hours=24))
    assert "1 vessel report it as their destination" in answer
    assert "NORDIC STAR, at 12:30 UTC" in answer and "FAR AWAY" not in answer and "ELSEWHERE" not in answer
    assert "Arrived in the last 24 h: FJORD KING." in answer


async def test_port_weather_answer() -> None:
    answer, _ = await Answers(Api(client()), PORT_INDEX, now=NOW)(Query("port_weather", port="Bergen"))
    assert "6.1 °C" in answer and "from the SW" in answer and "a moderate breeze" in answer


async def test_missing_data_is_explicit() -> None:
    answers = Answers(Api(client()), PORT_INDEX, now=NOW)
    assert "no vessel named like" in (await answers(Query("vessel_status", vessel="GHOST SHIP")))[0]
    assert "no recent position" in (await answers(Query("vessel_status", vessel="999999999")))[0]
    assert "not one of the ports" in (await answers(Query("port_arrivals", port="Atlantis")))[0]


class FakeLlm:
    def __init__(self, query: Query | None = None) -> None:
        self.query, self.calls = query, 0

    async def __call__(self, text: str, ports: Ports, previous: Query | None = None) -> Query:
        self.calls += 1
        if self.query is None:
            raise ModelUnavailable("The local LLM is not reachable: start the ai profile (Ollama)")
        return self.query


async def test_easy_questions_skip_the_llm_and_follow_ups_keep_context() -> None:
    llm = FakeLlm(Query("help"))
    agent = Agent(client(), llm)
    answer, conversation, sources = await agent.chat("Where is NORDIC STAR?")
    assert "is under way at 12.3 kn" in answer and "Destination: Bergen (NOBGO)" in answer
    assert "GET /ports" not in sources
    answer, _, _ = await agent.chat("when will it arrive?", conversation)
    assert answer.startswith("MARLEY expects NORDIC STAR")
    assert llm.calls == 0


async def test_unclear_questions_use_the_llm() -> None:
    llm = FakeLlm(Query("vessel_status", vessel="NORDIC STAR", by="llm"))
    answer, _, _ = await Agent(client(), llm).chat("NORDIC STAR")
    assert llm.calls == 1 and "NORDIC STAR (MMSI 257000000)" in answer


async def test_llm_down_is_reported_only_when_needed() -> None:
    agent = Agent(client(), FakeLlm(None))
    assert "Bergen" in (await agent.chat("Which vessels are expected in Bergen?"))[0]
    with pytest.raises(AgentUnavailable, match="ai profile"):
        await agent.chat("Tell me something interesting")


def test_duration_wording() -> None:
    assert duration(45) == "45 min" and duration(130) == "2 h 10 min" and duration(5 * 1440) == "5 days"


def test_hour_words_are_a_time_window_not_a_vessel_name() -> None:
    expected = Query("port_arrivals", port="NOTOS", hours=24)
    assert parse_rules("which ships arrive at Tromso in 24hrs", PORT_INDEX) == expected


@pytest.mark.parametrize("content", ["[1, 2]", '"vessel_status"', "42", "null"])
async def test_llm_reply_that_is_not_an_object_falls_back_to_help(content: str) -> None:
    from marley_agent.parse import LlmParser

    llm = LlmParser("http://ollama", "test-model")
    llm.client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={"message": {"content": content}})),
        base_url="http://ollama",
    )
    assert (await llm("anything", PORT_INDEX)).intent == "help"


def test_weather_wording_reports_only_wave_height() -> None:
    answers = Answers(Api(client()), PORT_INDEX, now=NOW)
    obs = [
        {"element": "sea_surface_wave_mean_period", "value": 7.0, "observed_at": "2026-12-04T09:00:00Z"},
        {"element": "sea_surface_wave_significant_height", "value": 1.4, "observed_at": "2026-12-04T09:00:00Z"},
    ]
    text = answers.conditions({"station_id": "SN1", "observations": obs}).lower()
    assert "waves 1.4 m" in text and "7.0 m" not in text
    assert "waves" not in answers.conditions({"station_id": "SN2", "observations": obs[:1]}).lower()


def test_weather_wording_skips_a_malformed_observation_time() -> None:
    answers = Answers(Api(client()), PORT_INDEX, now=NOW)
    obs = [
        {"element": "air_temperature", "value": 6.1, "observed_at": "not a time"},
        {"element": "wind_speed", "value": 7.2, "observed_at": "2026-12-04T09:00:00Z"},
    ]
    text = answers.conditions({"station_id": "SN1", "observations": obs})
    assert "6.1 °C" in text and "Observed" in text


async def test_port_weather_prefers_a_station_with_known_distance() -> None:
    class StationsApi:
        async def get(self, path: str, **params):
            far = {**STATION, "station_id": "SN_UNKNOWN", "distance_km": None}
            return 200, [far, {**STATION, "station_id": "SN_NEAR", "distance_km": 12.0}]

    answer = await Answers(StationsApi(), PORT_INDEX, now=NOW).port_weather(PORTS[0])
    assert "station SN_NEAR, 12 km away" in answer
