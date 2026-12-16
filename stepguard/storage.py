"""Canonical JSON, content identities, and single-file commits."""
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile


def canonical(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False)


def digest(value) -> str:
    return sha256(canonical(value).encode("utf-8")).hexdigest()


def read(path: Path, default):
    try:
        payload = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return default
    value = json.loads(payload)
    canonical(value)  # Reject NaN and infinity on input, too.
    return value


def commit(path: Path, value) -> None:
    """Single writer. Close the temporary file before replacing on Windows."""
    data = canonical(value).encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as out:
        tmp = Path(out.name)
        try:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        except BaseException:
            out.close()
            tmp.unlink(missing_ok=True)
            raise
    try:
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
