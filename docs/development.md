# Development

**English** · [Español](es/development.md) · [Back to the README](../README.md)

## Start

You need Go 1.26.12 or later, and `make`.

```bash
go run ./cmd/ingestor    # start the engine
make test-short          # the quick tests
```

Before you send a change:

```bash
make check               # format, vet, lint, vulnerabilities and all the tests
```

It needs [golangci-lint](https://golangci-lint.run/). The rest downloads by itself.

## Where things are

| Folder | What is there |
| :--- | :--- |
| `cmd/ingestor` | The program: it reads the settings and starts the parts. |
| `internal/server` | Receives and checks the requests. |
| `internal/wal` | Saves to disk. |
| `internal/spool` | Moves the files from one folder to another, and recovers them at startup. |
| `internal/pipeline` | Reads the files, delivers, tries again and gives up. |
| `internal/sink` | Sends to your backend. |
| `internal/deadletter` | Writes `failed/`. |
| `internal/admin`, `internal/metrics` | Health and metrics. |
| `internal/config` | The settings. |
| `internal/e2e` | Tests with the real program. |
| `tools/loadgen` | Load generator. |
| `tools/site` | Makes the [website](https://okzgn.github.io/wal-ingestion-engine-go/) from these documents. |
| `tools/font` | Draws the typeface of the website. |

[How it works](how-it-works.md) explains how they fit together.

## All the commands

| Command | What it does |
| :--- | :--- |
| `make build` | Builds `bin/ingestor`. |
| `make test` | All the tests. |
| `make test-short` | All but the ones with the real program. |
| `make e2e` | Only the ones with the real program. |
| `make race` | The tests, looking for data races. It needs a C compiler. |
| `make lint` | golangci-lint, for Linux and Windows. |
| `make vuln` | Looks for known vulnerabilities. |
| `make check` | What you have to pass before sending a change. |
| `make fmt` | Formats the code. |
| `make bench` | Measures how long it takes to save to disk. |
| `make loadgen` | Builds the load generator, `bin/loadgen`. See the [benchmarks](benchmarks.md). |
| `make docker` | Builds the image. |
| `make site` | Builds the website and shows it at `localhost:8000`. |
| `make clean` | Deletes `bin/`. |
| `make clean-data` | **Deletes the local messages**, including the ones not delivered yet. |

## Tests

- If you fix a bug, add a test that fails without your change, and write it down in [regressions.md](regressions.md).
- `internal/e2e` starts the real program, kills it halfway with `kill -9`, and checks that no message is missing.
- `TestPowerLoss_AcknowledgedMessagesSurvive` does the same with a power cut: it only keeps what was really saved to disk.

GitHub runs it all on Linux and Windows on each push to `main`, on each pull request and once a week. It also starts the
systemd service and the Docker image, and sends a message through each.

## Documentation

The README and the guides are in English and Spanish (`README.es.md` and `docs/es/`). Change both at the same time.

The [website](https://okzgn.github.io/wal-ingestion-engine-go/) is made from those same files. When you push a change to `main`,
GitHub publishes it, but only if every link leads somewhere. To see it before, run `make site`.

- The texts that are only in the website are in `tools/site/text/`, one file per language.
- The generator knows the Markdown that these documents use. If you use something else, it tells you.
- The letters are drawn by `tools/font`. After changing them, run `go run ./tools/font tools/site/assets`.

## Publishing a version

1. Add a `## vX.Y.Z — YYYY-MM-DD` section to `CHANGELOG.md`.
2. Push to `main` and wait for the tests to pass on that commit.
3. Tag that same commit and push the tag:

   ```bash
   git tag vX.Y.Z
   git push origin vX.Y.Z
   ```

GitHub repeats the tests and publishes the binaries and the image. The image tags `latest`, `3` and `3.1` move last, when the
new one has been seen to work.

**Never move a tag that you have pushed.** Go may have saved it already. If something goes wrong, publish another version.

A new major version also changes the path of the module (`/v3`).
