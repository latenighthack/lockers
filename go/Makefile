.PHONY: gen check-gen test
gen:
	./scripts/gen.sh
check-gen:
	./scripts/check-gen.sh
test:
	go vet ./... && go test -race ./...
