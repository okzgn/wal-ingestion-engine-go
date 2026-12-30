# Security policy

## Supported versions

| Version | Security fixes |
| :--- | :--- |
| 3.x | Yes, in the latest 3.x release. |
| 2.x and earlier | No. Upgrade first (README, "Upgrading from v2"); the data directory is read as it is. |

Only the latest release receives fixes. Upgrade before reporting a problem that an earlier version
shows, and include the output of `ingestor version`.

## Reporting a vulnerability

Please do **not** open a public issue for a security problem.

Use GitHub's private reporting instead: on the repository page, **Security → Report a
vulnerability**. Include the version or commit, the configuration that matters (never the
secrets themselves), and the steps to reproduce.

Reports are handled on a best-effort basis; the fix is described in the changelog once released.

## Scope

In scope: anything that breaks a documented guarantee (a `200` for a message that is not durable,
an acknowledged message that is lost or silently altered), signature verification bypasses, ways to
read or write outside `DATA_DIR`, and denial of service that the documented limits should prevent.

Out of scope, by design (see the README):

- The admin listener has no authentication. Keep it on localhost or a trusted network.
- The engine does not terminate TLS. Put a reverse proxy in front of it.
- The data directory is not encrypted. It holds whatever the webhooks carried; protect the disk.

## How the project keeps itself current

CI runs `govulncheck` against the pinned minimum Go toolchain and the dependencies on every pull
request, on every push to `main` and once a week. The CI actions are pinned to commits and the base
images to digests. Dependabot proposes updates of the modules, the actions and the final image weekly;
the minimum toolchain (`go.mod` and the image that compiles) is raised by hand when `govulncheck`
reports it.

Releases are built by `.github/workflows/release.yml` from the tagged commit, only after the whole CI
passes on it. The archives come with a `SHA256SUMS` file; the image on `ghcr.io` carries an SBOM and
a provenance attestation (`docker buildx imagetools inspect <image> --format '{{json .Provenance}}'`).
