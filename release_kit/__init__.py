"""Make releases the DaedalMap Launcher installs: programs, data packs, geometry.

Anyone can build a program or a data pack with these modules and check it
the way the Launcher does. Publishing to the DaedalMap downloads site is a
separate, private step that writes releases through this kit. The design is
in the data redo design, Appendix I; the contributor guide is
docs/MAKING_PROGRAMS.md. Like ``import_kit.hashing`` and
``import_kit.atomic_io``, which it uses, the kit needs only the standard
library, so a program can ship it.

Modules:

- ``format``: the release format (1.0.0): pointer, manifest, file inventory.
- ``program``: the ``program.json`` contract every program carries.
- ``notes``: patch notes from ``CHANGELOG.md``, carried in each manifest.
- ``build``: a folder to a deterministic ZIP, its manifest, and the pointer.
- ``verify``: check a release tree from the pointer down to every file.
"""
