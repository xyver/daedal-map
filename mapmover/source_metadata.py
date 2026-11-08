"""Pure source metadata values shared by runtime catalog and responses."""


def source_data_version(metadata: dict | None) -> str | None:
    """Return the best available content version from already loaded metadata."""
    if not isinstance(metadata, dict) or not metadata:
        return None
    live_watermark = metadata.get("live_watermark_utc")
    if live_watermark:
        return str(live_watermark)
    last_updated = metadata.get("last_updated")
    if last_updated:
        return str(last_updated)
    return None
