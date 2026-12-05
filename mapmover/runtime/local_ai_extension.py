"""Load the optional AI program from a launcher-selected installed directory."""

from __future__ import annotations

import importlib.util
import hashlib
import json
import os
import sys
from pathlib import Path


PRODUCT = "daedalmap-ai"
MAPPING_INTERFACE = 1


class LocalAIUnavailable(RuntimeError):
    """The optional local AI program or its provider setup is incomplete."""


def load_extension(root: str | Path | None = None):
    selected = str(root or os.getenv("DAEDALMAP_AI_EXTENSION_ROOT", "")).strip()
    if not selected:
        raise LocalAIUnavailable("Local AI is not installed. Install the AI program in the launcher.")
    package = Path(selected).resolve() / "ai"
    manifest_path = package / "extension.json"
    provider_path = package / "provider.py"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise LocalAIUnavailable("Local AI extension manifest is missing or invalid") from exc
    if (manifest.get("product") != PRODUCT or
            manifest.get("mapping_interface") != MAPPING_INTERFACE or
            not provider_path.is_file()):
        raise LocalAIUnavailable("Local AI extension is incompatible with this Mapping runtime")
    module_name = "daedalmap_local_ai_" + hashlib.sha256(str(package).encode("utf-8")).hexdigest()[:16]
    provider_name = f"{module_name}.provider"
    if provider_name in sys.modules:
        return sys.modules[provider_name]
    spec = importlib.util.spec_from_file_location(
        module_name, package / "__init__.py", submodule_search_locations=[str(package)],
    )
    if spec is None or spec.loader is None:
        raise LocalAIUnavailable("Local AI extension could not be loaded")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
        provider_spec = importlib.util.spec_from_file_location(provider_name, provider_path)
        if provider_spec is None or provider_spec.loader is None:
            raise LocalAIUnavailable("Local AI provider adapter could not be loaded")
        provider = importlib.util.module_from_spec(provider_spec)
        sys.modules[provider_spec.name] = provider
        provider_spec.loader.exec_module(provider)
    except Exception:
        sys.modules.pop(module_name, None)
        sys.modules.pop(provider_name, None)
        raise
    return provider


def run_explore_chat(*, selection, **kwargs) -> str:
    """Route Explore's provider loop to the hosted or installed AI program."""
    if os.getenv("DAEDALMAP_ACCESS_MODE", "").strip().lower() == "local_wrapper":
        from mapmover.paths import STATE_DIR

        try:
            return load_extension().run_explore_chat(selection=selection, state_dir=STATE_DIR, **kwargs)
        except RuntimeError as exc:
            if getattr(exc, "provider_error_code", None):
                raise
            raise LocalAIUnavailable(str(exc)) from exc
    from tools.ai.provider import run_explore_chat as run_hosted_explore_chat

    return run_hosted_explore_chat(selection=selection, **kwargs)
