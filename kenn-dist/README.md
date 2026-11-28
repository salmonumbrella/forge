# Forge release image proposal

This example is unverified against the private kenn-dist workflow. In kenn-dist,
place the reusable workflow in `.github/workflows/publish-forge-image.yml`.
Call it after the job that publishes a stable Forge GitHub release. The v0.9.0
archive provenance points to `build-from-pins.yml`. Confirm which workflow
publishes the release, then call the reusable workflow from there.

Pass the release tag and the exact commit SHA used for the published release.
Map the existing distribution credential to `forge_ghcr_token` and configure
`FORGE_GHCR_USERNAME` for that credential. The job validates the published
release and tag before building the existing Forge Dockerfile for Linux amd64
and arm64, then pushes one manifest under the exact release tag.

A GHCR package admin should confirm public visibility. After the first image
is published, use a clean Docker configuration to pull its tag anonymously
and check that the manifest lists both architectures. Then add the pull command
and the tag convention to **Container startup** in Forge's configuration guide.
