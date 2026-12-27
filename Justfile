# dap-go
# Run `just` to see all available commands

set dotenv-load := false

default:
    @just --list --unsorted

setup:
    lefthook install

build:
    go build ./...

test:
    go test ./...

test-race:
    go test -race ./...

vet:
    go vet ./...

lint:
    golangci-lint run

fmt:
    gofmt -w .

fmt-check:
    @test -z "$(gofmt -l .)" || (echo "gofmt needed on:"; gofmt -l .; exit 1)

check: fmt-check vet lint test-race
