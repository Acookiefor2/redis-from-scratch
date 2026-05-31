# miniredis/protocol.py
from typing import Optional, List

def encode_simple_string(s: bytes) -> bytes:
    return b"+" + s + b"\r\n"

def encode_error(s: bytes) -> bytes:
    return b"-ERR " + s + b"\r\n"

def encode_bulk_bytes(b: Optional[bytes]) -> bytes:
    if b is None:
        return b"$-1\r\n"
    return f"${len(b)}\r\n".encode() + b + b"\r\n"

def encode_integer(n: int) -> bytes:
    return f":{n}\r\n".encode()

def serialize_to_resp_array(args: List[bytes]) -> bytes:
    payload = f"*{len(args)}\r\n".encode()
    for arg in args:
        payload += f"${len(arg)}\r\n".encode() + arg + b"\r\n"
    return payload