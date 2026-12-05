"""Anthropic transport for Explore's bounded tool loop.

The Mapping runtime supplies its active tool definitions and executes tool
calls. This module owns provider request/response shapes and never reads a
catalog, data file, or map state.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any


class ProviderFailure(RuntimeError):
    """Provider error with a stable Mapping-facing code and recovery hint."""

    def __init__(self, code: str, message: str, retry_hint: str):
        super().__init__(message)
        self.provider_error_code = code
        self.provider_message = message
        self.retry_hint = retry_hint


def _anthropic_tools(definitions: list[dict]) -> list[dict]:
    formatted = []
    for tool in definitions:
        properties = {}
        required = []
        for name, definition in tool["parameters"].items():
            property_schema = {"type": definition["type"], "description": definition["description"]}
            if definition["type"] == "array":
                property_schema["items"] = {"type": "string"}
            properties[name] = property_schema
            if definition.get("required"):
                required.append(name)
        formatted.append({"name": tool["name"], "description": tool["description"],
                          "input_schema": {"type": "object", "properties": properties,
                                           "required": required}})
    return formatted


def _provider_failure(exc: Exception) -> ProviderFailure | None:
    from anthropic import (
        APIConnectionError, APITimeoutError, AuthenticationError, BadRequestError,
        InternalServerError, RateLimitError,
    )

    cases = (
        (APIConnectionError, "anthropic_connection_error", "Explore could not reach the model provider right now.",
         "Retry in a moment. If it keeps failing, check network access or provider availability."),
        (APITimeoutError, "anthropic_timeout", "Explore timed out while waiting for the model provider.",
         "Retry with a shorter or narrower question if the timeout repeats."),
        (RateLimitError, "anthropic_rate_limit", "Explore is temporarily rate-limited by the model provider.",
         "Wait briefly, then retry."),
        (AuthenticationError, "anthropic_auth_error", "Explore could not authenticate with the model provider.",
         "Check the configured provider key and account status."),
        (BadRequestError, "anthropic_bad_request", "Explore sent a request the model provider rejected.",
         "Retry with a simpler question. If it repeats, this is likely a request-shaping bug."),
        (InternalServerError, "anthropic_server_error", "Explore hit a model-provider server error.",
         "Retry shortly. If it repeats, the provider may be degraded."),
    )
    return next((ProviderFailure(code, message, hint) for kind, code, message, hint in cases
                 if isinstance(exc, kind)), None)


def run_anthropic_chat(
    *,
    client: Any,
    model: str,
    temperature: float,
    system_prompt: str,
    messages: list[dict],
    tool_definitions: list[dict],
    on_tool_call: Callable[[str, dict, int], str],
    on_response: Callable[[Any], None] | None = None,
    max_tool_iterations: int = 3,
) -> str:
    """Return model text after at most three provider tool-result round trips."""
    system_blocks = [{"type": "text", "text": system_prompt.strip(),
                      "cache_control": {"type": "ephemeral"}}] if system_prompt.strip() else []
    tools = _anthropic_tools(tool_definitions)
    chat_messages = list(messages)
    # Newer models that reject temperature use the default sampling policy.
    no_sampling = ("opus-4-7", "opus-4-8", "opus-5", "sonnet-5", "fable-5", "mythos-5")
    sampling = {} if any(marker in model.lower() for marker in no_sampling) else {"temperature": temperature}
    response = None
    for iteration in range(max_tool_iterations + 1):
        try:
            response = client.messages.create(
                model=model, system=system_blocks, messages=chat_messages,
                tools=tools, max_tokens=500, **sampling,
            )
        except Exception as exc:
            failure = _provider_failure(exc)
            if failure is not None:
                raise failure from exc
            raise
        if on_response is not None:
            on_response(response)
        if response.stop_reason != "tool_use":
            break
        if iteration == max_tool_iterations:
            break
        tool_results = []
        for block in response.content:
            if block.type != "tool_use":
                continue
            tool_results.append({"type": "tool_result", "tool_use_id": block.id,
                                 "content": on_tool_call(block.name, block.input, iteration)})
        # Retain the full assistant turn; adaptive-thinking signatures must be
        # sent back exactly as received by the provider.
        chat_messages.append({"role": "assistant", "content": list(response.content)})
        chat_messages.append({"role": "user", "content": tool_results})
    return "".join(block.text for block in response.content if hasattr(block, "text")) if response else ""
