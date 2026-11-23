package main

import (
	"context"
	"time"

	"github.com/sable-oss/sable/internal/cluster/etcd"
)

// etcdDial connects to etcd for the lease manager. It lives in its own file so
// the etcd client dependency appears in exactly one place per binary.
func etcdDial(ctx context.Context, endpoints []string) (*etcd.Client, error) {
	return etcd.Dial(ctx, etcd.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
}
