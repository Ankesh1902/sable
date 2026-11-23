module github.com/sable-oss/sable

go 1.22

// Two external dependencies, both deliberate and both isolated behind small
// interfaces so the on-disk format does not leak them:
//
//   - klauspost/compress/zstd: the journal codec. Required by the format spec.
//   - golang.org/x/text: Unicode NFKC for term normalization. Writing this by
//     hand would mean maintaining normalization tables, and a subtly wrong
//     NFKC would silently make postings disagree with queries.
require (
	github.com/klauspost/compress v1.17.9
	golang.org/x/text v0.16.0
	// etcd holds bucket leases and node liveness only; PostgreSQL remains the
	// durable catalog (ADR 0003). Imported solely by internal/cluster/etcd.
	go.etcd.io/etcd/client/v3 v3.5.15
)

require (
	github.com/coreos/go-semver v0.3.0 // indirect
	github.com/coreos/go-systemd/v22 v22.3.2 // indirect
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	go.etcd.io/etcd/api/v3 v3.5.15 // indirect
	go.etcd.io/etcd/client/pkg/v3 v3.5.15 // indirect
	go.uber.org/atomic v1.7.0 // indirect
	go.uber.org/multierr v1.6.0 // indirect
	go.uber.org/zap v1.17.0 // indirect
	golang.org/x/net v0.23.0 // indirect
	golang.org/x/sys v0.18.0 // indirect
	google.golang.org/genproto v0.0.0-20230822172742-b8732ec3820d // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20230822172742-b8732ec3820d // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20230822172742-b8732ec3820d // indirect
	google.golang.org/grpc v1.59.0 // indirect
	google.golang.org/protobuf v1.33.0 // indirect
)
