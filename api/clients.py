"""API clients: an id, a secret of their own and a role.

Roles are ordered: `viewer` reads, `operator` also starts jobs and cancels its own, `admin` also
cancels any job. The secret never leaves the process: requests carry only a signature made with it.
"""

import json
import re
from dataclasses import dataclass
from enum import IntEnum
from typing import Any

MIN_SECRET_BYTES = 32
CLIENT_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")


class Role(IntEnum):
    viewer = 1
    operator = 2
    admin = 3


@dataclass(frozen=True)
class Client:
    id: str
    secret: bytes
    role: Role

    def __post_init__(self) -> None:
        if not CLIENT_ID_PATTERN.fullmatch(self.id):
            raise ValueError(f"client id {self.id!r} must match {CLIENT_ID_PATTERN.pattern}")
        if len(self.secret) < MIN_SECRET_BYTES:
            raise ValueError(f"the secret of client {self.id!r} must be at least {MIN_SECRET_BYTES} bytes")

    def allows(self, needed: Role) -> bool:
        return self.role >= needed


def parse_clients(raw: str) -> tuple[Client, ...]:
    """`API_CLIENTS`: JSON object `{"<id>": {"secret": "...", "role": "viewer|operator|admin"}}`."""
    try:
        data: Any = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ValueError(f"API_CLIENTS is not valid JSON: {error}") from error
    if not isinstance(data, dict) or not data:
        raise ValueError("API_CLIENTS must be a non-empty JSON object")
    clients: list[Client] = []
    for client_id, entry in data.items():  # pyright: ignore[reportUnknownVariableType]
        if not isinstance(entry, dict) or set(entry) != {"secret", "role"}:  # pyright: ignore[reportUnknownArgumentType]
            raise ValueError(f"client {client_id!r}: expected exactly the keys secret and role")
        try:
            role = Role[str(entry["role"])]  # pyright: ignore[reportUnknownArgumentType]
        except KeyError:
            raise ValueError(f"client {client_id!r}: role must be one of {[r.name for r in Role]}") from None
        clients.append(Client(str(client_id), str(entry["secret"]).encode(), role))  # pyright: ignore[reportUnknownArgumentType]
    return tuple(clients)
