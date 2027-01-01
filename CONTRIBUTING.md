# Contributing

Bug reports and pull requests are welcome. For a larger change, open an issue
first so we can agree on the approach.

## Checks

```sh
gofmt -l .                                            # must print nothing
go vet ./... && go vet -tags integration ./...
go test -race ./...                                   # no Postgres needed
go test -tags integration ./test/integration -v       # needs Postgres 15+ programs on PATH
```

## Expectations

- Tests come with the change. Parsers of untrusted input also get a fuzz test.
- Existing repositories, config files and commands must keep working.
- Keep dependencies few; prefer the standard library.
- Never commit real keys, passwords, server names or account IDs.

Contributions are accepted under the [Apache-2.0 license](LICENSE).
