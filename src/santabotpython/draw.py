from collections.abc import Sequence
from random import shuffle


def assign_recipients(user_ids: Sequence[int]) -> list[tuple[int, int]]:
    if len(user_ids) < 2:
        return []
    shuffled = list(user_ids)
    shuffle(shuffled)
    return list(zip(shuffled, shuffled[1:] + shuffled[:1], strict=True))


def message_parts(text: str) -> list[str]:
    # Count UTF-16 code units conservatively for messages containing emoji.
    parts = []
    start = length = 0
    for index, character in enumerate(text):
        size = 1 if ord(character) <= 0xFFFF else 2
        if length + size > 4096:
            parts.append(text[start:index])
            start = index
            length = 0
        length += size
    parts.append(text[start:])
    return parts
