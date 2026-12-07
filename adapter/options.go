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

package adapter

import "google.golang.org/api/option"

// Options for configuring the adapter.
type Options struct {
	// Spanner database uri to connect to.
	DatabaseUri string
	// Optional Spanner service endpoint. When empty, defaults to
	// spanner.<universe_domain>:443 (spanner.googleapis.com:443 in the default
	// universe). An option.WithEndpoint passed in GoogleApiOpts takes
	// precedence over this field. Credentials are still validated against the
	// configured universe domain rather than inferred from this endpoint.
	SpannerEndpoint string
	// Protocol type (ie: cassandra).
	Protocol Protocol
	// Number of channels when dial grpc connection. Defaults to 4.
	NumGrpcChannels int
	// Optional Endpoint to start TCP server. Defaults to localhost:9042
	TCPEndpoint string
	// Optional boolean indicate whether to disable automatic grpc retry for
	// AdaptMessage API. Defauls to false.
	DisableAdaptMessageRetry bool
	// The maximum delay in milliseconds. Default is 0 (disabled).
	MaxCommitDelay int
	// Optional Google API client options (for example,
	// option.WithUniverseDomain to target a custom Cloud universe domain).
	// Google Cloud mTLS environment settings are only supported on
	// googleapis.com and return an error for custom universe domains, except
	// when InstanceType is OMNI (or ExperimentalHost is true) with an explicit
	// SpannerEndpoint. Defaults to empty.
	GoogleApiOpts []option.ClientOption
	// Optional boolean indicate whether to use plain-text connection.
	// Defaults to false.
	UsePlainText bool
	// Optional boolean indicate whether endpoint is experimental host instance
	// Deprecated: Use InstanceType=OMNI with SpannerEndpoint instead.
	ExperimentalHost bool
	// Specifies the type of Spanner instance to connect to (CLOUD or OMNI).
	// Defaults to CLOUD.
	InstanceType InstanceType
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

type InstanceType string

const (
	Cloud InstanceType = "CLOUD"
	Omni  InstanceType = "OMNI"
)
