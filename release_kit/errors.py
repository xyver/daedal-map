"""Release validation errors shared by format and patch notes."""

class ReleaseFormatError(ValueError):
    """A manifest, pointer, or inventory breaks the release format."""
