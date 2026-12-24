# The engine that the image installs

This folder holds the owner's build of Hummingbot. The package of that name on PyPI has no NonKYC connector, so the image is
never built from it.

| File | In Git | What it is |
|---|---|---|
| `hummingbot-<version>+nonkyc.<start of the commit>-cp312-cp312-<platform>.whl` | no | the engine, for Linux on x86_64 |
| `ENGINE.json` | yes | file name, SHA-256 and full commit of that wheel |

Nothing here is written by hand. `scripts/set_engine.sh` copies the wheel, writes `ENGINE.json` and the entries in
`pyproject.toml`, and lets uv make `uv.lock` in a container:

```bash
bash scripts/set_engine.sh --wheel <file> --sha256 <SHA-256 of the file> --commit <full id of the engine's commit>
```

Commit `pyproject.toml`, `uv.lock` and `vendor/ENGINE.json` together. The image is then built from an archive of that commit:

```bash
git archive --format=tar --output=api.tar <commit>
bash scripts/build_image.sh --commit <full id of the commit> --archive api.tar --archive-sha256 <SHA-256 of the archive> \
  --engine-wheel <file> --builder-digest sha256:<...> --runtime-digest sha256:<...> --uv-digest sha256:<...>
```

The digests are those of the images that the `FROM` lines of the `Dockerfile` name, in this order: `builder`, the last stage, `uv`.
The result is `hummingbot-api-nonkyc:<first 12 digits of the commit>`. `--save <file>` also writes it to a file with its checksum.
