module github.com/aerospike/aerospike-client-go/v8

go 1.27.4

require (
	github.com/onsi/ginkgo/v2 v2.35.0
	github.com/onsi/gomega v1.44.0
	github.com/wadey/gocovmerge v0.0.0-20160331181800-b5bfa59ec0ad
	github.com/yuin/gopher-lua v1.1.2
	golang.org/x/sync v0.25.0
	gopkg.in/yaml.v3 v3.0.1
)

require (
	github.com/Masterminds/semver/v3 v3.5.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-task/slim-sprig/v3 v3.0.0 // indirect
	github.com/google/go-cmp v0.7.0 // indirect
	github.com/google/pprof v0.0.0-20261118010117-084b33a85f63 // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/mod v0.43.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	golang.org/x/tools v0.53.0 // indirect
	gopkg.in/check.v1 v1.0.0-20201130134442-10cb98267c6c // indirect
)

retract [v8.3.0, v8.4.1] // Problem with User Agent code returning a closed connection without an error.

retract v8.8.0 // TxnStateCommitFailed was inserted mid-iota, changing the values of TxnStateCommitted and TxnStateAborted. Fixed in v8.9.0 (CLIENT-5260).
