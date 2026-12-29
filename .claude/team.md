# Team Configuration

- **Team key:** ARC
- **Team name:** Arcstream
- **GitHub repo:** jasadams/arcstream

## Versioning

- **Method:** semver
- **Tag format:** vMAJOR.MINOR.PATCH
- **Version source:** git tag

## Release

- **Pipelines:** Publish Docker Images (application artifacts).
- **Production URL:** https://cdp.alytic.com.au
- Version tags publish dashboard, query-api and event-producer images.
- The current stack is Kascada, Koral, FlareDB, the query API and the dashboard:
  `deploy/docker-compose.koral.yml` over `deploy/docker-compose.yml`, described in
  `deploy/koral/README.md`.
- Publishing images is not a deployment. A production deployment needs explicit
  authorization.

## Worktree

- **Port base:** 3200
- **Reserved port:** 3200 (global dev instance)
- **Port formula:** 3200 + (ticket_number % 900)
