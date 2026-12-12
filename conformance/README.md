# MCP conformance

CI runs the official suite, [`@modelcontextprotocol/conformance`](https://github.com/modelcontextprotocol/conformance), against a freshly started server for MCP 2025-11-25 and 2026-07-28.

```bash
npm ci && npm run build
npm ci --prefix conformance --ignore-scripts
./conformance/run.sh
```

## Expected failures

`expected-<revision>.yml` lists, check by check, what fails and why. Most of it needs the suite's own test tools (`test_simple_text` and the like) or covers extensions this server does not implement, so a green run means "no new failures", not "everything in the specification is verified".

A run fails on a failure that is not listed, and on a listed check that passes. SHOULD-level warnings count as failures. Fix the server rather than adding to the list when the failure is about real behaviour.

## Updating the suite

The version in `package.json` is pinned, so a new release cannot break an unrelated pull request. The weekly `Conformance (latest)` workflow fails when a newer version is out and says whether the server still passes. To move to it:

```bash
npm install --prefix conformance --ignore-scripts --save-exact --save-dev @modelcontextprotocol/conformance@<version>
./conformance/run.sh
```

For each new failure: fix the server, or list it with the reason, or stay on the old version if the suite is wrong.
