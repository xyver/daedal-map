"""Windows user-bound storage for local provider keys.

The encrypted file belongs to the Mapping state directory, outside program
updates, project files, and browser state. No plaintext key is returned by a
status call or written to a log.
"""

from __future__ import annotations

import ctypes
import json
import os
from ctypes import wintypes
from pathlib import Path


class _DataBlob(ctypes.Structure):
    _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_byte))]


def _protect(data: bytes, *, decrypt: bool = False) -> bytes:
    if os.name != "nt":
        raise RuntimeError("Local AI key storage requires Windows DPAPI")
    source_buffer = ctypes.create_string_buffer(data)
    source = _DataBlob(len(data), ctypes.cast(source_buffer, ctypes.POINTER(ctypes.c_byte)))
    target = _DataBlob()
    crypt32 = ctypes.windll.crypt32
    kernel32 = ctypes.windll.kernel32
    crypt32.CryptProtectData.argtypes = [ctypes.POINTER(_DataBlob), wintypes.LPCWSTR, ctypes.POINTER(_DataBlob),
                                          ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(_DataBlob)]
    crypt32.CryptProtectData.restype = wintypes.BOOL
    crypt32.CryptUnprotectData.argtypes = [ctypes.POINTER(_DataBlob), ctypes.c_void_p, ctypes.POINTER(_DataBlob),
                                            ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(_DataBlob)]
    crypt32.CryptUnprotectData.restype = wintypes.BOOL
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p
    operation = crypt32.CryptUnprotectData if decrypt else crypt32.CryptProtectData
    ok = operation(ctypes.byref(source), None, None, None, None, 0, ctypes.byref(target))
    if not ok:
        raise ctypes.WinError()
    try:
        return ctypes.string_at(target.pbData, target.cbData)
    finally:
        kernel32.LocalFree(target.pbData)


def _secret_path(state_dir: Path) -> Path:
    return Path(state_dir) / "ai" / "provider_keys.dpapi"


def _read_keys(state_dir: Path) -> dict[str, str]:
    path = _secret_path(state_dir)
    if not path.is_file():
        return {}
    payload = json.loads(_protect(path.read_bytes(), decrypt=True).decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("Invalid local AI key store")
    return {str(key): str(value) for key, value in payload.items() if isinstance(value, str)}


def set_key(state_dir: Path, provider: str, key: str) -> None:
    provider = str(provider or "").strip().lower()
    if provider not in {"anthropic"}:
        raise ValueError("Unsupported local AI provider")
    key = str(key or "").strip()
    if not key:
        raise ValueError("Provider key is empty")
    keys = _read_keys(state_dir)
    keys[provider] = key
    path = _secret_path(state_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    try:
        temporary.write_bytes(_protect(json.dumps(keys).encode("utf-8")))
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def get_key(state_dir: Path, provider: str) -> str | None:
    return _read_keys(state_dir).get(str(provider or "").strip().lower())


def delete_key(state_dir: Path, provider: str) -> None:
    keys = _read_keys(state_dir)
    keys.pop(str(provider or "").strip().lower(), None)
    path = _secret_path(state_dir)
    if not keys:
        path.unlink(missing_ok=True)
        return
    temporary = path.with_name(path.name + ".tmp")
    try:
        temporary.write_bytes(_protect(json.dumps(keys).encode("utf-8")))
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def status(state_dir: Path) -> dict[str, bool]:
    keys = _read_keys(state_dir)
    return {"anthropic": bool(keys.get("anthropic"))}
