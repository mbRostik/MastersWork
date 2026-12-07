import asyncio
import json
import logging
import os
import ssl
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from time import perf_counter
from typing import TypedDict

import aio_pika
from aio_pika.exceptions import AMQPError
import httpx
import torch
from fastapi import FastAPI, HTTPException, Request
from langgraph.graph import END, START, StateGraph
from transformers import AutoModelForSequenceClassification, AutoTokenizer, pipeline

from launch_trust_system import rabbitmq_connection_options
from policy_registry import get_policy, check_model_files
from lightweight_nlp import LightweightModels
from reputation_zkp import check_prover, generate_proof, is_commitment, close_worker

logging.basicConfig(level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("TrustSystem.Agents")

EXCHANGE_NAME = "Posts.Application.UseCases.Handlers.Creation:IPostCreated_PublishEvent_From_PostWebApi"
QUEUE_NAME = "python_post_subscriber_queue"
POST_SERVICE_URL = os.getenv("POST_SERVICE_URL", "https://localhost:7028").rstrip("/")
BASE_PATH = Path(os.getenv("NLP_MODELS_PATH", str(Path(__file__).resolve().parent / "models")))

METRIC_SCALE = 10_000
COMPOSITE_SCALE = 100 * METRIC_SCALE


class TextAnalyzer:
    def __init__(self):
        self.policy = get_policy()
        check_model_files(self.policy)
        self.lightweight = LightweightModels()
        device = 0 if torch.cuda.is_available() else -1
        self.sentiment_pipe = self._load("sentiment", device)
        self.toxicity_pipe = self._load("toxicity", device)
        self.quality_pipe = self._load("quality", device)

    @staticmethod
    def _load(name, device):
        directory = BASE_PATH / name
        logger.info("Loading NLP model: %s", name)
        model = AutoModelForSequenceClassification.from_pretrained(directory, local_files_only=True)
        tokenizer = AutoTokenizer.from_pretrained(directory, local_files_only=True)
        position_limit = model.config.max_position_embeddings
        if model.config.model_type in ("roberta", "xlm-roberta"):
            position_limit -= model.config.pad_token_id + 1
        tokenizer.model_max_length = min(tokenizer.model_max_length, position_limit)
        return pipeline(
            "text-classification",
            model=model,
            tokenizer=tokenizer,
            device=device,
            max_length=tokenizer.model_max_length,
            truncation=True,
        )

    def analyze(self, text):
        if not text.strip():
            return {"sentiment_score": 0.5, "toxicity_score": 0.0, "overall_quality": 0.0}

        sentiment = self.sentiment_pipe(text, top_k=None, truncation=True, function_to_apply="softmax")
        probabilities = {item["label"].lower(): item["score"] for item in sentiment}
        sentiment_score = probabilities["positive"] + 0.5 * probabilities["neutral"]
        legacy = int(get_policy()["parameters"]["version"]) == 0
        if legacy:
            label = max(probabilities, key=probabilities.get)
            sentiment_score = {"positive": probabilities[label], "negative": 1-probabilities[label]}.get(label,0.5)
        light = self.lightweight.analyze(text)
        toxicity = self.toxicity_pipe(text, top_k=None, truncation=True, function_to_apply="sigmoid")
        quality = self.quality_pipe(text, top_k=None, truncation=True, function_to_apply="softmax")
        return {
            "sentiment_score": sentiment_score,
            "toxicity_score": light["uk_toxicity"] if light["language"] == "uk" and not legacy else next(item["score"] for item in toxicity if item["label"].lower() == "toxic"),
            "overall_quality": next(item["score"] for item in quality if item["label"] == "LABEL_1"),
            "spam_score": 0.0 if legacy else light["spam_score"],
        }



class AgentState(TypedDict, total=False):
    post_text: str
    commitment: str
    post_witness: dict | None
    policy: dict
    analyzer: TextAnalyzer
    nlp_results: dict
    metric_units: dict
    final_score: float
    is_approved: bool
    proof_skip_reasons: list[str]
    zkp_payload: dict
    timestamp: str
    event_id: str | None
    channel: aio_pika.abc.AbstractChannel


def nlp_analyst_node(state: AgentState) -> dict:
    return {"nlp_results": state["analyzer"].analyze(state["post_text"])}


def scorer_node(state: AgentState) -> dict:
    units = {}
    for name, value in state["nlp_results"].items():
        probability = Decimal(str(value))
        if not probability.is_finite() or not 0 <= probability <= 1:
            raise ValueError(f"Invalid probability for {name}")
        units[name] = int((probability * METRIC_SCALE).to_integral_value(rounding=ROUND_HALF_UP))

    policy = state.get("policy") or get_policy()
    parameters = policy["parameters"]
    weights = tuple(int(parameters[k]) for k in ("weightSentiment", "weightSafety", "weightQuality"))
    threshold = int(parameters["scoreThreshold"])
    toxicity_limit = int(parameters["toxicityLimit"])
    spam_limit = int(parameters["spamLimit"])
    units.setdefault("spam_score", 0)
    toxicity = units["toxicity_score"]
    components = (units["sentiment_score"], METRIC_SCALE - toxicity, units["overall_quality"])
    composite = sum(weight * component for weight, component in zip(weights, components))
    reasons = []
    if not state["post_text"].strip():
        reasons.append("empty_text")
    if toxicity > toxicity_limit:
        reasons.append("toxicity_above_policy_limit")
    if composite <= threshold:
        reasons.append("score_not_above_policy_threshold")
    if state.get("post_witness") is None:
        reasons.append("missing_private_witness")
    if units["spam_score"] > spam_limit:
        reasons.append("spam_above_policy_limit")
    return {
        "policy": policy,
        "metric_units": units,
        "final_score": composite / COMPOSITE_SCALE,
        "is_approved": bool(state["post_text"].strip()) and toxicity <= toxicity_limit and composite > threshold and units["spam_score"] <= spam_limit,
        "proof_skip_reasons": reasons,
    }


async def zkp_generator_node(state: AgentState) -> dict:
    reference = state["commitment"][:12]
    logger.info("Generating Groth16 proof: commitment=%s score=%.5f", reference, state["final_score"])
    started = perf_counter()
    proof = await generate_proof(state["commitment"], state["post_witness"], state["metric_units"], state["policy"])
    logger.info("Generated Groth16 proof: commitment=%s duration_ms=%.0f", reference, (perf_counter() - started) * 1000)
    return {"zkp_payload": proof}


async def publish_json(channel, queue, payload, message_id=None):
    await channel.default_exchange.publish(
        aio_pika.Message(body=json.dumps(payload).encode(), delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                         message_id=message_id),
        routing_key=queue,
        mandatory=True,
        timeout=5,
    )


async def publisher_node(state: AgentState) -> dict:
    proof = state.get("zkp_payload")
    analytics_payload = {
        "timestamp": state["timestamp"],
        "action_type": "post",
        "commitment": state["commitment"],
        **{name: value / METRIC_SCALE for name, value in state["metric_units"].items()},
        "final_score": state["final_score"],
        "scoring_version": state["policy"]["name"],
        "policy_hash": state["policy"]["hash"],
        "proof_generated": proof is not None,
    }
    await publish_json(state["channel"], "analytics_queue", analytics_payload, state.get("event_id"))
    if proof is not None:
        await publish_json(state["channel"], "consensus_queue", proof)
        logger.info("Published Groth16 proof to consensus_queue: commitment=%s", state["commitment"][:12])
    return {}


def approval_router(state: AgentState) -> str:
    return "zkp_generator" if state["is_approved"] and state["post_witness"] is not None else "publisher"


workflow = StateGraph(AgentState)
workflow.add_node("nlp_analyst", nlp_analyst_node)
workflow.add_node("scorer", scorer_node)
workflow.add_node("zkp_generator", zkp_generator_node)
workflow.add_node("publisher", publisher_node)
workflow.add_edge(START, "nlp_analyst")
workflow.add_edge("nlp_analyst", "scorer")
workflow.add_conditional_edges("scorer", approval_router, ["zkp_generator", "publisher"])
workflow.add_edge("zkp_generator", "publisher")
workflow.add_edge("publisher", END)
agent_graph = workflow.compile()


class InvalidWitnessResponse(Exception):
    pass


async def process_post(message, channel, client, analyzer):
    started = perf_counter()
    try:
        body = json.loads(message.body)
        post_data = body["message"]["data"]
        if not isinstance(post_data, dict):
            raise ValueError("Expected a post object")
    except (ValueError, TypeError, KeyError, RecursionError):
        logger.warning("Discarding malformed post event")
        return

    commitment = post_data.get("commitment")
    witness = None
    if post_data.get("commitmentVersion") == 1:
        if not is_commitment(commitment):
            logger.warning("Discarding post event with an invalid ZKP commitment")
            return
        logger.info("Received persisted post event; fetching private witness: commitment=%s", commitment[:12])
        response = await client.get(f"{POST_SERVICE_URL}/post/reputation-witness/{commitment}")
        if response.status_code == 404:
            logger.info("Skipping post event because its post is no longer available")
            return
        response.raise_for_status()
        try:
            witness = response.json()
            if (not isinstance(witness, dict)
                    or not all(isinstance(witness.get(field), str) for field in ("text", "userId", "salt"))
                    or type(witness.get("postId")) is not int
                    or witness["postId"] <= 0 or len(bytes.fromhex(witness["salt"])) != 32):
                raise ValueError("Invalid witness fields")
        except (ValueError, RecursionError) as error:
            raise InvalidWitnessResponse("Posts returned an invalid witness response") from error
        text = witness["text"]
        logger.info("Private witness loaded: commitment=%s", commitment[:12])
    else:
        # Pre-migration events still produce analytics but have no private opening.
        commitment = str(commitment or post_data.get("postId", ""))
        parts = (post_data.get("title"), post_data.get("content"))
        text = ". ".join(part for part in parts if isinstance(part, str) and part.strip())
        logger.info(
            "Analytics-only event: commitmentVersion=%r. No private witness is available; "
            "ZKP requires a saved Posts record. For the full local demo run Test_Scripts/run_demo.bat",
            post_data.get("commitmentVersion"),
        )

    result = await agent_graph.ainvoke({
        "post_text": text,
        "commitment": commitment,
        "post_witness": witness,
        "analyzer": analyzer,
        "policy": get_policy(),
        "timestamp": body.get("sentTime") or datetime.now(timezone.utc).isoformat(),
        "event_id": message.message_id or (f"post:{commitment}" if commitment else None),
        "channel": channel,
    })
    logger.info(
        "Processed %s post event: commitment=%r score=%.5f toxicity=%.4f "
        "proof_generated=%s skip_reason=%s analytics=published duration_ms=%.0f",
        "analytics-only" if witness is None else "persisted",
        commitment[:12],
        result["final_score"],
        result["metric_units"]["toxicity_score"] / METRIC_SCALE,
        result.get("zkp_payload") is not None,
        ",".join(result["proof_skip_reasons"]) or "none",
        (perf_counter() - started) * 1000,
    )


async def consume_rabbitmq_messages(analyzer, connection_options):
    tls = ssl.create_default_context(cafile=os.getenv("REPUTATION_CA_FILE") or None)
    async with httpx.AsyncClient(verify=tls, headers={"X-Internal-Api-Key": os.environ["TRUST_INTERNAL_API_KEY"]}) as client:
        while True:
            try:
                connection = await aio_pika.connect_robust(**connection_options, timeout=5)
                async with connection:
                    channel = await connection.channel(on_return_raises=True)
                    await channel.set_qos(prefetch_count=1)
                    exchange = await channel.declare_exchange(EXCHANGE_NAME, aio_pika.ExchangeType.FANOUT, durable=True)
                    queue = await channel.declare_queue(QUEUE_NAME, durable=True)
                    await queue.bind(exchange)
                    await channel.declare_queue("consensus_queue", durable=True)
                    await channel.declare_queue("analytics_queue", durable=True)
                    async with queue.iterator() as queue_iter:
                        logger.info("Listening for post events")
                        logger.info("ZKP admission: score > 0.7, toxicity <= 0.5, passport spam gate, commitmentVersion=1 and a private witness from Posts")
                        async for message in queue_iter:
                            async with message.process(requeue=True):
                                await process_post(message, channel, client, analyzer)
            except httpx.HTTPStatusError as error:
                status = error.response.status_code
                if status < 500 and status not in (408, 429):
                    raise
                logger.error("Posts witness lookup returned HTTP %d. Retrying in 5 seconds", status)
            except httpx.RequestError as error:
                logger.error("Posts witness lookup failed (%s). Retrying in 5 seconds", type(error).__name__)
            except InvalidWitnessResponse as error:
                logger.error("%s. Retrying in 5 seconds", error)
            except (AMQPError, ConnectionError, TimeoutError) as error:
                logger.error("Agent delivery failed (%s). Retrying in 5 seconds", type(error).__name__)
            await asyncio.sleep(5)


def log_consumer_exit(task):
    if not task.cancelled() and (error := task.exception()) is not None:
        logger.error("Post consumer stopped after an unexpected error", exc_info=error)


@asynccontextmanager
async def lifespan(app: FastAPI):
    post_url = httpx.URL(POST_SERVICE_URL)
    if post_url.scheme != "https" or not post_url.host:
        raise ValueError("POST_SERVICE_URL must be an absolute HTTPS URL")
    connection_options = rabbitmq_connection_options(os.environ)
    await check_prover()
    analyzer = await asyncio.to_thread(TextAnalyzer)
    task = asyncio.create_task(consume_rabbitmq_messages(analyzer, connection_options))
    task.add_done_callback(log_consumer_exit)
    app.state.consumer = task
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        await close_worker()


app = FastAPI(lifespan=lifespan)


@app.get("/")
def read_root(request: Request):
    if request.app.state.consumer.done():
        raise HTTPException(status_code=503, detail="Post consumer stopped")
    return {"status": "LangGraph AI Agent System is running and listening to RabbitMQ"}
