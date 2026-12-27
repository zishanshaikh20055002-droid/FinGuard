"""Generate a Redis ACL file for a dedicated fixed-v1 instance.

Returns password hashes, never plaintext credentials. Install as an owner-only ACL
file using the deployment's secure file mechanism; do not log its contents.
"""

import hashlib
import re


def render_acl(
    *,
    reader_password: str,
    writer_password: str,
    provisioner_password: str,
    prefix: str = "finguard:features",
) -> str:
    if not re.fullmatch(r"[A-Za-z0-9:_-]{1,100}", prefix):
        raise ValueError("invalid Redis key prefix")
    passwords = (reader_password, writer_password, provisioner_password)
    if (
        any(not isinstance(p, str) or len(p.encode()) < 24 for p in passwords)
        or len(set(passwords)) != 3
    ):
        raise ValueError("distinct strong Redis passwords required")
    hashes = [hashlib.sha256(p.encode()).hexdigest() for p in passwords]
    # Redis checks ACL commands called by Lua, as well as declared keys.
    read = "+ping +get +scard +hget +hgetall +hlen +zrangebyscore +smembers +exists +eval_ro"
    write = (
        "+eval +evalsha +script|load +type +time +zcount +zadd "
        "+hset +sadd +expire +zrem +hdel +hincrby"
    )
    return "\n".join(
        (
            "user default off resetpass resetkeys -@all",
            f"user finguard_reader on resetpass #{hashes[0]} resetkeys %R~{prefix}:* -@all {read}",
            f"user finguard_writer on resetpass #{hashes[1]} resetkeys "
            f"%R~{prefix}:control:* %RW~{prefix}:v1:* -@all {read} {write}",
            f"user finguard_provisioner on resetpass #{hashes[2]} resetkeys "
            f"%RW~{prefix}:control:active -@all +ping +dbsize +set +eval",
            "",
        )
    )
