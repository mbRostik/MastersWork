"""Local, hash-verified CPU classifiers; no network calls during inference."""
import re
from pathlib import Path
import joblib

ROOT = Path(__file__).resolve().parent


def language_of(text):
    letters = re.findall(r'[^\W\d_]', text, re.UNICODE)
    cyrillic = sum('\u0400' <= c <= '\u04ff' for c in letters)
    return 'uk' if letters and cyrillic / len(letters) > 0.3 else 'en'


class LightweightModels:
    def __init__(self):
        # Caller verifies the artifact hashes against the admitted passport first.
        self.spam = joblib.load(ROOT / 'policies/models/spam.joblib')
        self.uk_toxicity = joblib.load(ROOT / 'policies/models/uk-toxicity.joblib')

    def analyze(self, text):
        language = language_of(text)
        return {'language': language,
                'spam_score': float(self.spam.predict_proba([text])[0, 1]) if language == 'en' else 0.0,
                'uk_toxicity': float(self.uk_toxicity.predict_proba([text])[0, 1]) if language == 'uk' else None}
