# Contributing

[中文](CONTRIBUTING.md) | [English](CONTRIBUTING.en.md)

Start with the [quickstart](docs/quickstart.en.md) and component reference. Identify ownership, order and failure semantics before changing behavior. Public issues should contain the use case and expected/actual behavior without credentials, private addresses or business data. Use the [security policy](SECURITY.en.md) for sensitive reports.

Keep pull requests to master focused on a component. Describe final behavior, compatibility effects and scope. Public API, configuration and persistent-protocol changes need matching documentation; Git carries history.

Use Go 1.26.4 or newer. `go build ./...` and `go vet ./...` operate on the repository. Format changed files with gofmt and use the actual source replacement from the quickstart. Do not assume a versioned GitHub module already exists.

Dependencies should be explicit, external resources have one closer, and business code uses narrow interfaces. Cancellation of waiting is separate from execution ending. Unknown remote outcomes are not confirmed rejection or success.

Source comments are Chinese, preserving API/protocol names. Function documentation explains business purpose; new or materially changed functions also document meaningful parameters individually and result semantics. Explain authority gates, compensation, durable effects and publication order at the relevant step. Use expanded blocks and multi-field literals.

Maintain Chinese and English project, quickstart, architecture, integration, contribution and security entry points. Component READMEs state purpose, imports, construction, configuration, usage, observation/shutdown and limitations. English entry points identify Chinese-only references. Public documents describe current contracts, without internal work logs, batch labels, tool attribution, credentials or temporary paths. Rust names do not imply a Go implementation.

Local validation material is local-only and excluded from public repositories and product archives. Product code and public documentation must not depend on it. Inspect actual delivery contents and consumer dependency resolution. An immutable public version requires explicit maintainer approval, not an experiment in dependency availability. Detailed [delivery boundaries](docs/release-checklist.md) are Chinese.
