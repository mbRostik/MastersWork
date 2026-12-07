import asyncio
import hashlib
import json
import logging
import re
import secrets
from dataclasses import dataclass
from urllib.parse import urlsplit
import httpx
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

logger=logging.getLogger("ConsensusService.Validators")
MAX_PROOF_BYTES=32768
CHALLENGE_HEADER="X-Reputation-Challenge"
AUTH_HEADER="X-Reputation-Signature"
VOTE_HEADER="X-Reputation-Vote"

def load_key(value):
 if not isinstance(value,str) or not re.fullmatch(r"[0-9a-fA-F]{64}",value):
  raise ValueError("An Ed25519 key must contain 32 bytes as hex")
 return bytes.fromhex(value)

def is_challenge(value):
 return isinstance(value,str) and re.fullmatch(r"[0-9a-f]{32}",value) is not None

def vote_message(challenge,proof,vote):
 if not is_challenge(challenge) or vote not in ("yes","no"):raise ValueError("Invalid ballot")
 return b"reputation-ed25519-vote-v1/"+vote.encode()+bytes.fromhex(challenge)+hashlib.sha256(proof).digest()

def sign_vote(private_key,challenge,proof,vote):
 return Ed25519PrivateKey.from_private_bytes(private_key).sign(vote_message(challenge,proof,vote)).hex()

def verify_vote(public_key,challenge,proof,vote,signature):
 try:
  Ed25519PublicKey.from_public_bytes(public_key).verify(bytes.fromhex(signature),vote_message(challenge,proof,vote))
  return True
 except (InvalidSignature,ValueError,TypeError):return False

@dataclass(frozen=True)
class Validator:
 url:str
 public_key:bytes

def load_validators(config,*,minimum=4):
 try:
  entries=json.loads(config)
  validators=[]
  for entry in entries:
   parts=urlsplit(entry["url"])
   if (not parts.hostname or parts.username is not None or parts.fragment or parts.query
       or not (parts.scheme=="https" or parts.scheme=="http" and parts.hostname in {"localhost","127.0.0.1","::1"})):
    raise ValueError("Invalid validator URL")
   validators.append(Validator(entry["url"],load_key(entry["public_key"])))
  if len(validators)<minimum or len({n.url for n in validators})!=len(validators) or len({n.public_key for n in validators})!=len(validators):
   raise ValueError("Distinct validator URLs and public keys are required")
  return tuple(validators)
 except (ValueError,TypeError,KeyError) as error:
  raise ValueError(f"Configure at least {minimum} validator URLs and Ed25519 public_key values") from error

def required_votes(validator_count):return 2*validator_count//3+1

async def _request_vote(client,node,challenge,proof):
 try:
  async with client.stream("POST",node.url,content=proof,headers={CHALLENGE_HEADER:challenge,"Content-Type":"application/json"}) as response:
   ballot=response.headers.get(VOTE_HEADER)
   if response.status_code==204 and verify_vote(node.public_key,challenge,proof,ballot,response.headers.get(AUTH_HEADER)):
    logger.info("Verified Ed25519 validator vote: validator=%s vote=%s",node.url,ballot)
    return ballot=="yes"
   logger.warning("Ignored unsigned, invalid or replayed vote from %s",node.url)
 except httpx.RequestError as error:logger.warning("Validator unavailable: %s (%s)",node.url,type(error).__name__)
 return False

async def collect_votes(client,validators,payload,timeout):
 proof=json.dumps(payload,separators=(",",":")).encode()
 challenge=secrets.token_hex(16)
 quorum=required_votes(len(validators))
 pending={asyncio.create_task(_request_vote(client,node,challenge,proof)) for node in validators}
 approvals=0
 try:
  deadline=asyncio.get_running_loop().time()+timeout
  while pending and approvals<quorum:
   done,pending=await asyncio.wait(pending,timeout=max(0,deadline-asyncio.get_running_loop().time()),return_when=asyncio.FIRST_COMPLETED)
   if not done:break
   approvals+=sum(task.result() for task in done)
 finally:
  for task in pending:task.cancel()
  await asyncio.gather(*pending,return_exceptions=True)
 return approvals
