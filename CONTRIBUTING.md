# Contributing

Keep language- or debugger-specific logic outside `dap-go`.
Changes need tests for the behavior they introduce, including failure and teardown cases.
Run `gofmt`, `go test -race ./...`, `go vet ./...`, and `go mod tidy`.
Review the complete diff before opening a pull request. Use Conventional Commits.
