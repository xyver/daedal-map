"""Provider access and Explore transport for hosted and installed Mapping."""

from __future__ import annotations

from pathlib import Path

from .secrets import get_key, status as key_status
from .transport import run_anthropic_chat


def status(state_dir: Path) -> dict:
    return {"providers": key_status(state_dir), "mapping_interface": 1}


def build_client(selection, state_dir: Path):
    provider = str(selection.provider or "").strip().lower()
    if provider != "anthropic":
        raise ValueError(f"Local AI provider is not installed: {provider}")
    key = get_key(state_dir, provider)
    if not key:
        raise RuntimeError("Anthropic key is not configured in local AI settings")
    from anthropic import Anthropic

    return Anthropic(api_key=key)


def run_explore_chat(*, selection, state_dir: Path | None = None, **kwargs) -> str:
    """Use the same Explore transport for hosted and local provider ownership."""
    provider = str(selection.provider or "").strip().lower()
    if provider != "anthropic":
        raise ValueError(f"AI provider is not installed: {provider}")
    if state_dir is None:
        from anthropic import Anthropic

        client = Anthropic()
    else:
        client = build_client(selection, state_dir)
    return run_anthropic_chat(client=client, model=selection.model,
                              temperature=selection.temperature, **kwargs)
