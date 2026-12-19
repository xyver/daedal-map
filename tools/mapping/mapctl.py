"""Local CLI for inspecting the Mapping runtime and opening Explore views.

The CLI calls the same HTTP routes and share-state loader as the browser.
It does not create a second data or map execution path.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
from collections import deque
from pathlib import Path

import msgpack


DEFAULT_BASE_URL = "http://127.0.0.1:7000"
DEFAULT_HISTORY_FILE = Path(os.environ.get("LOCALAPPDATA", Path.home() / ".local" / "state")) / "DaedalMap" / "mapctl" / "history.json"


MEDIA_TYPE = "application/msgpack"


def require_msgpack(response):
    if response.headers.get_content_type() != MEDIA_TYPE:
        raise ValueError("Expected a Mapping MessagePack response. Check --base-url and port.")


def request_catalog(base_url: str, path: str) -> dict:
    request = urllib.request.Request(base_url.rstrip("/") + path, headers={"Accept": MEDIA_TYPE})
    with urllib.request.urlopen(request, timeout=20) as response:
        require_msgpack(response)
        data = msgpack.unpackb(response.read(), raw=False)
        if not isinstance(data, dict):
            raise ValueError("Invalid Mapping catalog response")
        return data


def stream_events(response):
    require_msgpack(response)
    while header := response.read(4):
        if len(header) != 4:
            raise ValueError("Truncated Mapping stream header")
        size = int.from_bytes(header, "big")
        body = response.read(size)
        if len(body) != size:
            raise ValueError("Truncated Mapping stream frame")
        event = msgpack.unpackb(body, raw=False)
        if not isinstance(event, dict):
            raise ValueError("Invalid Mapping stream event")
        yield event


def build_view_url(base_url: str, *, pack_id: str = "", source_id: str = "", metric: str = "",
                   geo_level: str = "", year: int | None = None,
                   year_start: int | None = None, year_end: int | None = None) -> str:
    base_url = base_url.rstrip("/")
    if not source_id and not pack_id:
        raise ValueError("A pack ID or source ID is required.")
    if not metric:
        params = {"source" if source_id else "pack": source_id or pack_id}
        return base_url + "/?" + urllib.parse.urlencode(params)
    if not source_id:
        raise ValueError("A specific metric requires --source-id.")
    load: dict[str, object] = {
        "kind": "source", "source_id": source_id, "mode": "metrics", "metric": metric,
    }
    if pack_id:
        load["pack_id"] = pack_id
    if geo_level:
        load["geo_level"] = geo_level
    for key, value in (("year", year), ("year_start", year_start), ("year_end", year_end)):
        if value is not None:
            load[key] = value
    state = {"v": 1, "lane": "explore", "loads": [load], "overlays": []}
    encoded = base64.urlsafe_b64encode(json.dumps(state, separators=(",", ":")).encode()).decode().rstrip("=")
    return base_url + "/?state=" + encoded


def ask(base_url: str, query: str, *, session_id: str = "mapctl", chat_history: list | None = None) -> dict:
    payload = msgpack.packb({
        "query": query, "sessionId": session_id,
        "chatHistory": (chat_history or [])[-10:],
    }, use_bin_type=True)
    request = urllib.request.Request(
        base_url.rstrip("/") + "/chat/stream",
        data=payload,
        headers={"Content-Type": MEDIA_TYPE, "Accept": MEDIA_TYPE},
        method="POST",
    )
    final = None
    last_stage = "initial"
    with urllib.request.urlopen(request, timeout=180) as response:
        for event in stream_events(response):
            last_stage = event.get("stage") or last_stage
            if last_stage == "complete":
                final = event.get("result")
            elif event.get("message"):
                print(f"[{last_stage}] {event['message']}", file=sys.stderr)
    if final is None:
        raise RuntimeError(f"Chat stream ended before a result (last stage: {last_stage}).")
    return final


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect the local Mapping app and open Explore views.")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status", help="Check that the local app is responding.")
    sub.add_parser("packs", help="List app-visible packs.")
    pack_parser = sub.add_parser("pack", help="Inspect one pack and its available metrics.")
    pack_parser.add_argument("pack_id")
    pack_parser.add_argument("--filter", default="", help="Show metric IDs/names containing this text.")
    logs_parser = sub.add_parser("logs", help="Read the local app's file logs.")
    logs_parser.add_argument("--kind", choices=("errors", "conversations"), default="errors")
    logs_parser.add_argument("--tail", type=int, default=20)
    ask_parser = sub.add_parser("ask", help="Ask Explore through the app's streaming chat route.")
    ask_parser.add_argument("question")
    ask_parser.add_argument("--session-id", default="mapctl")
    ask_parser.add_argument("--history-file", type=Path, default=DEFAULT_HISTORY_FILE)
    ask_parser.add_argument("--reset-history", action="store_true")
    view_parser = sub.add_parser("view", help="Open a pack/source default or precise metric share view.")
    view_parser.add_argument("--pack-id", default="")
    view_parser.add_argument("--source-id", default="")
    view_parser.add_argument("--metric", default="")
    view_parser.add_argument("--geo-level", default="")
    view_parser.add_argument("--year", type=int)
    view_parser.add_argument("--year-start", type=int)
    view_parser.add_argument("--year-end", type=int)
    view_parser.add_argument("--print-only", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.command == "status":
            data = request_catalog(args.base_url, "/api/catalog/packs")
            if not isinstance(data.get("packs"), list):
                raise ValueError("Mapping pack catalog missing. Check --base-url and port.")
            print(f"Mapping app: {len(data['packs'])} packs at {args.base_url}")
        elif args.command == "packs":
            data = request_catalog(args.base_url, "/api/catalog/packs")
            for pack in data.get("packs", []):
                print(f"{pack.get('pack_id', '')}\t{pack.get('pack_name') or pack.get('title') or ''}")
            print(f"{data.get('total', 0)} packs", file=sys.stderr)
        elif args.command == "pack":
            pack_id = urllib.parse.quote(args.pack_id, safe="")
            data = request_catalog(args.base_url, f"/api/catalog/packs/{pack_id}")
            pack = data.get("pack") or {}
            print(f"{pack.get('pack_name') or pack.get('title') or args.pack_id} ({args.pack_id})")
            print(f"Sources: {', '.join(pack.get('source_ids') or [])}")
            print(f"Coverage: {pack.get('coverage_description') or pack.get('temporal_coverage') or 'unspecified'}")
            metrics = pack.get("metrics") or {}
            needle = args.filter.casefold()
            for metric_id, detail in sorted(metrics.items()):
                name = detail.get("name", "") if isinstance(detail, dict) else str(detail)
                if needle and needle not in metric_id.casefold() and needle not in name.casefold():
                    continue
                years = detail.get("years") if isinstance(detail, dict) else None
                period = f" ({years[0]}-{years[-1]})" if isinstance(years, list) and years else ""
                print(f"{metric_id}\t{name}{period}")
            print(f"{len(metrics)} metrics total", file=sys.stderr)
        elif args.command == "logs":
            sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
            from mapmover.paths import LOGS_DIR

            log_path = (LOGS_DIR / "errors.log") if args.kind == "errors" else (
                LOGS_DIR / "analytics" / "query_analytics.jsonl"
            )
            if not log_path.is_file():
                raise FileNotFoundError(f"No {args.kind} log yet at {log_path}")
            with log_path.open(encoding="utf-8", errors="replace") as stream:
                for line in deque(stream, maxlen=max(1, args.tail)):
                    print(line.rstrip("\n"))
        elif args.command == "ask":
            history = []
            if args.reset_history:
                args.history_file.unlink(missing_ok=True)
            if not args.reset_history and args.history_file.exists():
                saved = json.loads(args.history_file.read_text(encoding="utf-8"))
                if saved.get("session_id") == args.session_id:
                    history = saved.get("messages") or []
            result = ask(args.base_url, args.question, session_id=args.session_id, chat_history=history)
            print(json.dumps(result, ensure_ascii=False, indent=2))
            if result.get("type") != "error":
                reply = result.get("message") or result.get("summary") or ""
                history.extend([
                    {"role": "user", "content": args.question},
                    {"role": "assistant", "content": reply},
                ])
                try:
                    args.history_file.parent.mkdir(parents=True, exist_ok=True)
                    args.history_file.write_text(json.dumps({
                        "session_id": args.session_id, "messages": history[-10:]
                    }, ensure_ascii=False, indent=2), encoding="utf-8")
                except OSError as error:
                    print(f"mapctl: answer received, but history could not be saved: {error}. Use --history-file with a writable path for follow-ups.", file=sys.stderr)
            return 1 if result.get("type") == "error" else 0
        elif args.command == "view":
            url = build_view_url(
                args.base_url, pack_id=args.pack_id, source_id=args.source_id,
                metric=args.metric, geo_level=args.geo_level, year=args.year,
                year_start=args.year_start, year_end=args.year_end,
            )
            print(url)
            if not args.print_only:
                webbrowser.open(url)
    except (OSError, urllib.error.URLError, ValueError, RuntimeError, json.JSONDecodeError) as error:
        print(f"mapctl: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
