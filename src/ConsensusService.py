import asyncio
import json
import logging
import math
import os
import ssl
from contextlib import suppress
from time import perf_counter

import aio_pika
from aio_pika.exceptions import AMQPError
import httpx

from policy_registry import get_policy, PolicyDenied
from launch_trust_system import rabbitmq_connection_options
from reputation_zkp import check_verifier, proof_envelope, verify_proof
from validator_quorum import MAX_PROOF_BYTES, collect_votes, load_validators, required_votes

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("ConsensusService")

QUEUE_NAME = "consensus_queue"
DOTNET_BACKEND_URL = os.getenv("REPUTATION_URL", "https://localhost:7075/user/updatereputation")


class QuorumUnavailable(Exception):
    pass


class UnexpectedReputationResponse(Exception):
    pass


async def process_zkp_message(payload, validators, backend, validator_client, channel, vote_timeout):
    started = perf_counter()
    logger.info("Verifying received Groth16 proof locally")
    if not await verify_proof(payload):
        logger.warning("Discarding invalid Groth16 proof")
        return

    validator_count = len(validators)
    quorum = required_votes(validator_count)
    reference = payload["commitment"][:12]
    logger.info("Groth16 proof verified: commitment=%s; requesting %d validator votes (quorum=%d, timeout=%.1fs)",
                reference, validator_count, quorum, vote_timeout)
    positive_votes = await collect_votes(validator_client, validators, proof_envelope(payload), vote_timeout)
    approved = positive_votes >= quorum
    commitment = payload["commitment"]
    logger.info("Voting completed: commitment=%s positive_votes=%d/%d quorum=%d reached=%s",
                reference, positive_votes, validator_count, quorum, approved)
    if approved:
        # Re-read admission after voting so revocation during a vote takes effect.
        try:
            get_policy(payload["policy_hash"])
        except (PolicyDenied, ValueError):
            logger.warning("Policy revoked before award")
            return
        logger.info("Requesting reputation update from Users: commitment=%s", reference)
        response = await backend.post(DOTNET_BACKEND_URL, json={"commitment": commitment})
        if response.status_code == 404:
            status = "POST_NOT_FOUND"
        else:
            response.raise_for_status()
            if response.status_code != 204:
                raise UnexpectedReputationResponse(f"Expected HTTP 204, received {response.status_code}")
            status = "APPROVED"
        logger.info("Users reputation response: commitment=%s HTTP=%d status=%s", reference, response.status_code, status)
    else:
        status = "NO_QUORUM"

    outcome = {
        "action_type": "consensus",
        "policy_hash": payload["policy_hash"],
        "score_commitment": payload["public_signals"][0],
        "proof_json": json.dumps(proof_envelope(payload), separators=(",", ":")),
        "commitment": commitment,
        "status": status,
        "positive_votes": positive_votes,
        "validator_count": validator_count,
        "quorum": quorum,
    }
    await channel.default_exchange.publish(
        aio_pika.Message(body=json.dumps(outcome).encode(), delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
        routing_key="analytics_queue",
        mandatory=True,
        timeout=5,
    )
    logger.info("Proof outcome %s with %d/%d votes (quorum %d): commitment=%s analytics=published duration_ms=%.0f",
                status, positive_votes, validator_count, quorum, reference, (perf_counter() - started) * 1000)
    if not approved:
        raise QuorumUnavailable("Retrying valid proof after an unavailable quorum")


async def log_idle_wait(idle, interval=30):
    while True:
        await asyncio.sleep(interval)
        if idle.is_set():
            logger.info("Coordinator is running; waiting for proofs on consensus_queue. "
                        "Analytics-only events do not enter this queue")


async def consume_proof_queue(queue, validators, backend, validator_client, channel, vote_timeout):
    idle = asyncio.Event()
    idle.set()
    heartbeat = asyncio.create_task(log_idle_wait(idle))
    try:
        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                idle.clear()
                try:
                    async with message.process(requeue=True):
                        logger.info("Received consensus message: bytes=%d redelivered=%s", len(message.body), message.redelivered)
                        try:
                            if len(message.body) > MAX_PROOF_BYTES:
                                raise ValueError("Proof envelope too large")
                            payload = json.loads(message.body)
                        except (ValueError, RecursionError):
                            logger.warning("Discarding malformed proof envelope")
                            continue
                        await process_zkp_message(payload, validators, backend, validator_client, channel, vote_timeout)
                finally:
                    idle.set()
    finally:
        heartbeat.cancel()
        with suppress(asyncio.CancelledError):
            await heartbeat


async def main():
    backend_url = httpx.URL(DOTNET_BACKEND_URL)
    if backend_url.scheme != "https" or not backend_url.host:
        raise ValueError("REPUTATION_URL must be an absolute HTTPS URL")
    connection_options = rabbitmq_connection_options(os.environ)
    validators = load_validators(os.getenv("CONSENSUS_VALIDATOR_CONFIG", "[]"))
    vote_timeout = float(os.getenv("CONSENSUS_VOTE_TIMEOUT", "15"))
    if not math.isfinite(vote_timeout) or vote_timeout <= 0:
        raise ValueError("CONSENSUS_VOTE_TIMEOUT must be positive and finite")
    await check_verifier()
    tls = ssl.create_default_context(cafile=os.getenv("REPUTATION_CA_FILE") or None)
    validator_tls = ssl.create_default_context(cafile=os.getenv("CONSENSUS_CA_FILE") or None)

    async with (
        httpx.AsyncClient(verify=tls, timeout=10, headers={"X-Internal-Api-Key": os.environ["TRUST_INTERNAL_API_KEY"]}) as backend,
        httpx.AsyncClient(verify=validator_tls, timeout=vote_timeout, trust_env=False) as validator_client,
    ):
        while True:
            try:
                connection = await aio_pika.connect_robust(**connection_options, timeout=5)
                async with connection:
                    channel = await connection.channel(on_return_raises=True)
                    await channel.set_qos(prefetch_count=1)
                    queue = await channel.declare_queue(QUEUE_NAME, durable=True)
                    await channel.declare_queue("analytics_queue", durable=True)
                    logger.info("Listening for Groth16 proofs with %d configured validators", len(validators))
                    logger.info("Quorum=%d/%d. Waiting for AgentService to publish proofs to %s", required_votes(len(validators)), len(validators), QUEUE_NAME)
                    await consume_proof_queue(queue, validators, backend, validator_client, channel, vote_timeout)
            except httpx.HTTPStatusError as error:
                status = error.response.status_code
                if status < 500 and status not in (408, 429):
                    raise
                logger.error("Reputation API returned HTTP %d. Retrying in 5 seconds", status)
            except httpx.RequestError as error:
                logger.error("Reputation API request failed (%s). Retrying in 5 seconds", type(error).__name__)
            except QuorumUnavailable as error:
                logger.warning("%s in 5 seconds", error)
            except UnexpectedReputationResponse as error:
                logger.error("Reputation API response failed (%s). Retrying in 5 seconds", error)
            except (AMQPError, ConnectionError, TimeoutError) as error:
                logger.error("Consensus delivery failed (%s). Retrying in 5 seconds", type(error).__name__)
            await asyncio.sleep(5)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Shutting down ConsensusService")
