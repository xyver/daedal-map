# Historical Version Generator

Rebuilds an earlier geometry release's download from its locked release
manifest and the content objects it names, and checks every object's size and
SHA-256 on the way. Python 3.10 or newer, standard library only.

```
python historical_version_generator.py manifest.json output.zip --edition detail --object-root PATH
python historical_version_generator.py manifest.json output.zip --edition lite --check
```

`--edition` is `lite`, `display_download`, or `detail`. `--check` verifies the
objects without writing the archive. A pinned archive is rebuilt byte for byte
or the run fails.

The Launcher installs it as a command-line tool and opens its folder; it does
not start a service. This 1.0.3 program reads the object-store manifests. The
next version selects an earlier release's coverage from a current country
download instead (see the changelog).
