/*
Copyright 2025 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package spanner implements a thin proxy for CQL <-> gRPC Spanner.
package spanner

import (
	"encoding/binary"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/gocql/gocql"
	"github.com/googleapis/go-spanner-cassandra/adapter"
	"github.com/googleapis/go-spanner-cassandra/logger"
	"google.golang.org/api/option"
)

// Map from cluster config to local proxies.
var (
	proxyMapMu sync.Mutex
	proxyMap   = make(
		map[*gocql.ClusterConfig]*adapter.TCPProxy,
	)
)

// Options represents the configuration for a virtual Spanner cluster.
type Options struct {
	// Optional Spanner service endpoint. When empty, defaults to
	// spanner.<universe_domain>:443 (spanner.googleapis.com:443 in the default
	// universe). An option.WithEndpoint passed in GoogleApiOpts takes
	// precedence over this field. Credentials are still validated against the
	// configured universe domain rather than inferred from this endpoint.
	SpannerEndpoint string
	// Optional Endpoint to start TCP server. Defaults to localhost:9042
	TCPEndpoint string
	// Required database uri to connect to.
	DatabaseUri string
	// Number of channels when dial grpc connection. Defaults to 4.
	NumGrpcChannels int
	// Optional boolean indicate whether to disable automatic grpc retry for
	// AdaptMessage API. Defauls to false.
	DisableAdaptMessageRetry bool
	// The maximum delay in milliseconds. Default is 0 (disabled).
	MaxCommitDelay int
	// Optional log level. Defaults to info.
	LogLevel string
	// Optional Google API client options (for example,
	// option.WithUniverseDomain to target a custom Cloud universe domain).
	// Google Cloud mTLS environment settings are only supported on
	// googleapis.com and fail client initialization for custom universe
	// domains, except when InstanceType is OMNI (or ExperimentalHost is true)
	// with an explicit SpannerEndpoint. Defaults to empty.
	GoogleApiOpts []option.ClientOption
	// Optional boolean indicate whether to use plain-text connection.
	// Defaults to false.
	UsePlainText bool
	// Optional boolean indicate whether spanner endpoint is a Experimental Host instance
	// Deprecated: Use InstanceType=OMNI with SpannerEndpoint instead.
	ExperimentalHost bool
	// Specifies the type of Spanner instance to connect to (CLOUD or OMNI).
	// Defaults to CLOUD.
	InstanceType adapter.InstanceType
	// Optional string CA certificate file path for establishing tls connection
	CaCertificate string
	// Optional string client certificate file path for establishing mTLS connection
	ClientCertificate string
	// Optional string client key file path for establishing mTLS connection
	ClientKey string
	// Optional string server certificate file path for proxy TLS connection
	ProxyTLSCertFile string
	// Optional string server key file path for proxy TLS connection
	ProxyTLSKeyFile string
}

type InstanceType = adapter.InstanceType

const (
	Cloud InstanceType = adapter.Cloud
	Omni  InstanceType = adapter.Omni
)

type ProxyAddressTranslator struct {
	proxyIP   net.IP
	proxyPort int
}

func (t *ProxyAddressTranslator) Translate(ip net.IP, port int) (net.IP, int) {
	// Redirect all connections to the proxy
	return t.proxyIP, t.proxyPort
}

// NewCluster returns a new cluster for the CQL driver.
func NewCluster(
	opts *Options,
) *gocql.ClusterConfig {
	// Initialize a global logger with default INFO log level
	err := logger.SetupGlobalLogger(opts.LogLevel)
	if err != nil {
		panic(
			err,
		)
	}
	if opts.ExperimentalHost {
		opts.InstanceType = adapter.Omni
	}
	if opts.InstanceType == adapter.Omni && !strings.Contains(opts.DatabaseUri, "/") {
		opts.DatabaseUri = "projects/default/instances/default/databases/" + opts.DatabaseUri
	}
	// Create a new local Cassandra proxy.
	proxy, err := adapter.NewTCPProxy(
		adapter.Options{
			DatabaseUri:              opts.DatabaseUri,
			SpannerEndpoint:          opts.SpannerEndpoint,
			TCPEndpoint:              opts.TCPEndpoint,
			Protocol:                 &cassandraProtocol{},
			NumGrpcChannels:          opts.NumGrpcChannels,
			DisableAdaptMessageRetry: opts.DisableAdaptMessageRetry,
			MaxCommitDelay:           opts.MaxCommitDelay,
			GoogleApiOpts:            opts.GoogleApiOpts,
			UsePlainText:             opts.UsePlainText,
			ExperimentalHost:         opts.ExperimentalHost,
			InstanceType:             opts.InstanceType,
			CaCertificate:            opts.CaCertificate,
			ClientCertificate:        opts.ClientCertificate,
			ClientKey:                opts.ClientKey,
			ProxyTLSCertFile:         opts.ProxyTLSCertFile,
			ProxyTLSKeyFile:          opts.ProxyTLSKeyFile,
		},
	)

	if err != nil {
		panic(
			err,
		)
	}

	// Point the driver to this local proxy.
	//
	// TODO: Passing proxy.Addr().String() to NewCluster does not work, the port
	// has to be specified explicitly. This is likely because the driver uses data
	// returned from the peers query to determine the address to connect to. We
	// should probably find a better scheme for this.
	addr := proxy.Addr().(*net.TCPAddr)
	cfg := gocql.NewCluster(
		addr.IP.String(),
	)
	cfg.Port = addr.Port
	cfg.ProtoVersion = 4
	cfg.WriteCoalesceWaitTime = 0
	// Use a non token aware routing policy by default
	cfg.PoolConfig.HostSelectionPolicy = gocql.RoundRobinHostPolicy()
	// Override default timeout settings.
	cfg.Timeout = 60 * time.Second
	cfg.ConnectTimeout = 60 * time.Second

	// Record the mapping between the cluster and the proxy.
	proxyMapMu.Lock()
	proxyMap[cfg] = proxy
	proxyMapMu.Unlock()

	return cfg
}

// CloseCluster closes the local proxy for the given cluster.
func CloseCluster(
	cfg *gocql.ClusterConfig,
) {
	proxyMapMu.Lock()
	proxy, ok := proxyMap[cfg]
	if ok {
		delete(proxyMap, cfg)
	}
	proxyMapMu.Unlock()
	if ok {
		proxy.Close()
	}
}

type cassandraProtocol struct {
}

func (ca *cassandraProtocol) Name() string {
	return "cassandra"
}

func (ca *cassandraProtocol) FrameHeaderLength() int {
	return 9
}

func (ca *cassandraProtocol) FrameBodyLength(header []byte) int {
	return int(binary.BigEndian.Uint32(header[5:9]))
}

func (ca *cassandraProtocol) ExtractKeys(payload []byte) []string {
	// TODO: Bounds check.
	if payload[4] != 0x0A {
		return nil
	}

	idLen := int(binary.BigEndian.Uint16(payload[9:11]))
	id := string(payload[11 : 11+idLen])

	return []string{id}
}
