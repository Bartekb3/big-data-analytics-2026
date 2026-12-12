"""Title normalisation and title similarity. Pure. Rules: architecture/matching/README.md#scoring."""

import re

from rapidfuzz import fuzz

# Generic words that say little about the game; removed before the comparison
STOPWORDS = frozenset({
    "a", "an", "and", "the", "of",
    "simulator", "tycoon", "legends", "obby", "game", "online", "roblox", "new", "update", "upd",
})
_BRACKETED = re.compile(r"\[[^\]]*\]|\([^)]*\)|\{[^}]*\}")
_NOT_WORD = re.compile(r"[\W_]+")  # emoji, punctuation, symbols (™, ®)


def normalize_title(title: str) -> list[str]:
    """Tokens of a title: bracketed tags, emoji and punctuation removed, lower case."""
    text = _BRACKETED.sub(" ", title)
    return _NOT_WORD.sub(" ", text).lower().split()


def core_tokens(tokens: list[str]) -> list[str]:
    """Tokens without stopwords; all tokens when the title has nothing else."""
    core = [t for t in tokens if t not in STOPWORDS]
    return core or tokens


def title_score(steam_title: str, roblox_title: str) -> float:
    """Fuzzy token-set ratio of the normalised titles without stopwords, 0..1 (0 when a title is empty)."""
    a = " ".join(core_tokens(normalize_title(steam_title)))
    b = " ".join(core_tokens(normalize_title(roblox_title)))
    if not a or not b:
        return 0.0
    return fuzz.token_set_ratio(a, b, processor=None) / 100.0
