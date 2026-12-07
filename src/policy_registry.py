"""Versioned reputation policies bound to the arithmetic circuit by Poseidon.

The operator controls admission; a passport does not prove neural inference.
Only explicitly admitted policies may enter the normal reward path.
"""
import hashlib
import json
import os
import re
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parent
FIELD = 21888242871839275222246405745257275088548364400416034343698204186575808495617
PARAMETERS = ('weightSentiment', 'weightSafety', 'weightQuality', 'scoreThreshold',
              'toxicityLimit', 'spamLimit', 'modelDigest', 'evidenceDigest', 'version')


@lru_cache(maxsize=1)
def _constants():
    text = (ROOT / 'zkp/node_modules/circomlib/circuits/poseidon_constants_old.circom').read_text()
    def values(name):
        part = text[text.index('function ' + name):]
        block = re.search(r't == 4\) \{([\s\S]*?)\} else', part)[1]
        return [int(x) for x in re.findall(r'\d{10,}', block)]
    return values('POSEIDON_C'), values('POSEIDON_M')


def poseidon(*inputs):
    if len(inputs) != 3:
        raise ValueError('Poseidon(3) requires three inputs')
    constants, matrix = _constants()
    state = [0, *map(int, inputs)]
    for r in range(64):
        state = [(v + constants[r * 4 + i]) % FIELD for i, v in enumerate(state)]
        state = [pow(v, 5, FIELD) if r < 4 or r >= 60 or i == 0 else v for i, v in enumerate(state)]
        state = [sum(matrix[i*4+j] * state[j] for j in range(4)) % FIELD for i in range(4)]
    return state[0]


def digest_json(value):
    raw = json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
    return str(int.from_bytes(hashlib.sha256(raw).digest()[:31], 'big'))


def policy_hash(parameters):
    p = {k: int(parameters[k]) for k in PARAMETERS}
    if any(v < 0 or v >= FIELD for v in p.values()):
        raise ValueError('Invalid policy field')
    if any(p[k] > 100 for k in PARAMETERS[:3]) or sum(p[k] for k in PARAMETERS[:3]) != 100:
        raise ValueError('Policy weights must sum to 100')
    if p['scoreThreshold'] > 1_000_000 or max(p['toxicityLimit'], p['spamLimit']) > 10_000:
        raise ValueError('Policy threshold outside its scale')
    return str(poseidon(poseidon(*(p[k] for k in PARAMETERS[:3])),
                        poseidon(*(p[k] for k in PARAMETERS[3:6])),
                        poseidon(*(p[k] for k in PARAMETERS[6:]))))


class PolicyDenied(ValueError):
    pass


def registry_path():
    return Path(os.getenv('POLICY_REGISTRY_PATH', str(ROOT / 'policies/registry.json')))


def get_policy(hash_value=None, *, allow_research=None):
    data = json.loads(registry_path().read_text(encoding='utf-8'))
    selected = hash_value or os.getenv('REPUTATION_POLICY_HASH') or data['active']
    try:
        entry = data['policies'][selected]
        if policy_hash(entry['parameters']) != selected:
            raise PolicyDenied('Policy hash does not match the passport')
        if digest_json(entry['models']) != str(entry['parameters']['modelDigest']):
            raise PolicyDenied('Model manifest mismatch')
        if digest_json(entry['evidence']) != str(entry['parameters']['evidenceDigest']):
            raise PolicyDenied('Evaluation evidence mismatch')
        research = os.getenv('POLICY_ALLOW_RESEARCH') == '1' if allow_research is None else allow_research
        if entry['status'] != 'active' and not (research and entry['status'] == 'research'):
            raise PolicyDenied('Policy is revoked or not admitted')
        if entry['status'] == 'active':
            groups = entry['evidence']['admission_groups']
            if not groups or any(g['mcc_ci95'][0] <= 0 for g in groups):
                raise PolicyDenied('Policy has insufficient evaluation evidence')
        return {'hash': selected, **entry}
    except (KeyError, TypeError) as error:
        raise PolicyDenied('Unknown or incomplete policy passport') from error


def check_model_files(policy):
    for relative, expected in policy['models'].items():
        path = (Path(os.environ['NLP_MODELS_PATH']) / Path(relative).relative_to('models')
                if relative.startswith('models/') and os.getenv('NLP_MODELS_PATH') else ROOT / relative)
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise PolicyDenied(f'Model artifact mismatch: {relative}')
