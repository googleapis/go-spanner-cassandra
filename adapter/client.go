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

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	vkit "cloud.google.com/go/spanner/adapter/apiv1"
	"cloud.google.com/go/spanner/adapter/apiv1/adapterpb"
	"github.com/googleapis/gax-go/v2"
	"google.golang.org/api/option"
	"google.golang.org/api/option/internaloption"
	"google.golang.org/grpc"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	_ "google.golang.org/grpc/xds/googledirectpath"

	// Install RLS load balancer policy, which is needed for gRPC RLS.
	_ "google.golang.org/grpc/balancer/rls"
)

const (
	spannerServiceName    = "spanner"
	defaultUniverseDomain = "googleapis.com"
	useMTLSEndpointEnvVar = "GOOGLE_API_USE_MTLS_ENDPOINT"
	legacyUseMTLSEnvVar   = "GOOGLE_API_USE_MTLS"
	useClientCertEnvVar   = "GOOGLE_API_USE_CLIENT_CERTIFICATE"
	useS2AEnvVar          = "EXPERIMENTAL_GOOGLE_API_USE_S2A"
	maxDNSNameLength      = 253
	// current version
	version = "0.7.8" // x-release-please-version
	// resourcePrefixHeader is the name of the metadata header used to indicate
	// the resource being operated on.
	resourcePrefixHeader = "google-cloud-resource-prefix"
	// routeToLeaderHeader is the name of the metadata header if given
	// batch/execute/query message need to route to leader.
	routeToLeaderHeader       = "x-goog-spanner-route-to-leader"
	requestsCompressionHeader = "x-response-encoding"
)

var (
	// SessionRefreshTimeInterval defines the interval for refreshing Adapter
	// sessions. Adapter Sessions have a 7-day lifetime and are refreshed 1 day
	// before expiry to provide a buffer against potential delays.
	SessionRefreshTimeInterval = 6 * 24 * time.Hour
	CreateSessionGrpc          = func(ctx context.Context, req *adapterpb.CreateSessionRequest, cl *AdapterClient) (*adapterpb.Session, error) {
		var md metadata.MD
		resp, err := cl.gapicClient.CreateSession(
			ctx,
			req,
			gax.WithGRPCOptions(grpc.Header(&md)),
		)
		if err != nil {
			return nil, err
		}
		return resp, nil
	}
	validDBPattern = regexp.MustCompile(
		"^projects/(?P<project>[^/]+)/instances/(?P<instance>[^/]+)/databases/(?P<database>[^/]+)$",
	)
	// Enforces RFC 1123 ASCII hostname labels so userinfo, ports, paths,
	// queries, or fragments cannot be injected into spanner.<universe_domain>:443.
	validUniverseDomainPattern = regexp.MustCompile(
		`^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$`,
	)
)

// The adapterClient encapsulates the gRPC connection / adapter stub creation.
// It is also responsible for refreshing the multiplexed session.
type AdapterClient struct {
	opts        Options
	gapicClient *vkit.Client
	md          metadata.MD

	mu      sync.RWMutex
	session session
}

type session struct {
	name       string
	createTime time.Time
}

func contextWithOutgoingMetadata(
	ctx context.Context,
	md metadata.MD,
	enableRouteToLeader bool,
) context.Context {
	existing, ok := metadata.FromOutgoingContext(ctx)
	if ok {
		md = metadata.Join(existing, md)
	}
	if enableRouteToLeader {
		md = metadata.Join(md, metadata.Pairs(routeToLeaderHeader, "true"))
	}
	return metadata.NewOutgoingContext(ctx, md)
}

func parseDatabaseName(
	db string,
) (project, instance, database string, err error) {
	matches := validDBPattern.FindStringSubmatch(db)
	if len(matches) == 0 {
		return "", "", "", fmt.Errorf(
			"failed to parse database name from %q according to pattern %q",
			db,
			validDBPattern.String(),
		)
	}
	return matches[1], matches[2], matches[3], nil
}

func newAdapterClient(
	ctx context.Context,
	opts Options,
) (*AdapterClient, error) {
	if opts.ExperimentalHost {
		opts.InstanceType = Omni
	}
	// Create a client.
	cl := &AdapterClient{
		opts: opts,
		md:   metadata.Pairs(resourcePrefixHeader, opts.DatabaseUri),
	}

	var err error
	// Build grpc options.
	dialOpts, err := getAllClientOpts(opts)
	if err != nil {
		return nil, err
	}

	// Create a default gapic client.
	cl.gapicClient, err = vkit.NewClient(ctx, dialOpts...)
	if err != nil {
		return nil, err
	}
	return cl, nil
}

// createSpannerOmniCredentials is only supported for connecting to Spanner
// Omni. It reads the provided CA certificate file and optionally the client
// certificate and key files to set up TLS or mutual TLS credentials, and
// creates gRPC dial options to connect to an Omni endpoint.
func createSpannerOmniCredentials(caCertFile, clientCertificateFile, clientCertificateKey string) (option.ClientOption, error) {
	if caCertFile == "" {
		return nil, nil
	}
	ca, err := os.ReadFile(caCertFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read CA certificate file: %w", err)
	}
	capool := x509.NewCertPool()
	if !capool.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("failed to append the CA certificate to CA pool")
	}

	if clientCertificateFile != "" && clientCertificateKey != "" {
		// Setting up mutual TLS with both the CA certificate and client certificate.
		cert, err := tls.LoadX509KeyPair(clientCertificateFile, clientCertificateKey)
		if err != nil {
			return nil, fmt.Errorf("failed to load client certificate/key: %w", err)
		}
		creds := credentials.NewTLS(&tls.Config{
			RootCAs:      capool,
			Certificates: []tls.Certificate{cert},
		})
		return option.WithGRPCDialOption(grpc.WithTransportCredentials(creds)), nil
	}
	if clientCertificateFile != "" || clientCertificateKey != "" {
		return nil, fmt.Errorf("both client certificate and key must be provided for mTLS, but only one was provided")
	}

	// Setting up TLS with only the CA certificate.
	creds := credentials.NewTLS(&tls.Config{RootCAs: capool})
	return option.WithGRPCDialOption(grpc.WithTransportCredentials(creds)), nil
}

func isEnvBoolEnabled(name string) bool {
	enabled, err := strconv.ParseBool(os.Getenv(name))
	return err == nil && enabled
}

func containsWhitespace(value string) bool {
	return strings.IndexFunc(value, unicode.IsSpace) != -1
}

// validateUniverseDomain enforces RFC 1123 hostname syntax and ensures the
// resulting "spanner.<domain>" host fits within the 253-character DNS limit.
func validateUniverseDomain(domain string) error {
	if len(spannerServiceName)+1+len(domain) > maxDNSNameLength || !validUniverseDomainPattern.MatchString(domain) {
		return fmt.Errorf("invalid universe domain %q", domain)
	}
	return nil
}

// validateNonDefaultUniverseMTLS rejects Google Cloud mTLS environment settings
// when targeting a universe other than googleapis.com.
func validateNonDefaultUniverseMTLS() error {
	mtlsMode := os.Getenv(useMTLSEndpointEnvVar)
	if mtlsMode == "" {
		mtlsMode = os.Getenv(legacyUseMTLSEnvVar)
	}
	if strings.EqualFold(mtlsMode, "always") {
		return fmt.Errorf("mTLS is not supported in any universe other than %s", defaultUniverseDomain)
	}
	if isEnvBoolEnabled(useClientCertEnvVar) {
		return fmt.Errorf(
			"mTLS is not supported in any universe other than %s: unset %s or set it to false",
			defaultUniverseDomain,
			useClientCertEnvVar,
		)
	}
	if isEnvBoolEnabled(useS2AEnvVar) {
		return fmt.Errorf(
			"mTLS via S2A is not supported in any universe other than %s: unset %s or set it to false",
			defaultUniverseDomain,
			useS2AEnvVar,
		)
	}
	return nil
}

// getAllClientOpts validates endpoint whitespace, universe-domain syntax, and
// non-default universe mTLS settings and returns a new option slice for
// vkit.NewClient (which prepends its own generated defaults). Precedence:
// opts.GoogleApiOpts > adapter defaults (including opts.SpannerEndpoint) >
// generated defaults.
func getAllClientOpts(
	opts Options,
) ([]option.ClientOption, error) {
	for i, opt := range opts.GoogleApiOpts {
		if opt == nil {
			return nil, fmt.Errorf("GoogleApiOpts[%d] must not be nil", i)
		}
	}
	if opts.SpannerEndpoint != "" && containsWhitespace(opts.SpannerEndpoint) {
		return nil, fmt.Errorf("SpannerEndpoint %q must not contain whitespace", opts.SpannerEndpoint)
	}
	optResolver, err := internaloption.NewUnsafeResolver(opts.GoogleApiOpts...)
	if err != nil {
		return nil, err
	}
	universeDomain := optResolver.ResolvedUniverseDomain()
	if err := validateUniverseDomain(universeDomain); err != nil {
		return nil, err
	}
	if universeDomain != defaultUniverseDomain && !(opts.InstanceType == Omni && opts.SpannerEndpoint != "") {
		// Keep all Cloud non-default universe configurations strict (even when
		// SpannerEndpoint is set): GOOGLE_API_USE_CLIENT_CERTIFICATE rewrites
		// the OAuth token URL to oauth2.mtls.googleapis.com, and rejecting the
		// remaining mTLS flags upfront avoids surprises if SpannerEndpoint is
		// later cleared.
		if err := validateNonDefaultUniverseMTLS(); err != nil {
			return nil, err
		}
	}

	clientOpts := make([]option.ClientOption, 0, len(opts.GoogleApiOpts)+11)
	clientOpts = append(
		clientOpts,
		option.WithGRPCConnectionPool(opts.NumGrpcChannels),
		option.WithUserAgent(fmt.Sprintf("go-spanner-cassandra/v%s", version)),
		internaloption.AllowNonDefaultServiceAccount(true),
	)
	if opts.SpannerEndpoint != "" {
		clientOpts = append(clientOpts, option.WithEndpoint(opts.SpannerEndpoint))
	}
	if universeDomain != defaultUniverseDomain {
		// Clear the generated googleapis.com mTLS endpoint so
		// cloud.google.com/go/auth transport resolution (including S2A) never
		// routes a non-default universe to spanner.mtls.googleapis.com:443.
		clientOpts = append(clientOpts, internaloption.WithDefaultMTLSEndpoint(""))
	}
	if universeDomain == defaultUniverseDomain && isEnvBoolEnabled("GOOGLE_SPANNER_ENABLE_DIRECT_ACCESS") {
		clientOpts = append(
			clientOpts,
			internaloption.EnableDirectPath(true),
			internaloption.EnableDirectPathXds(),
		)
	}
	if opts.InstanceType == Omni {
		clientOpts = append(clientOpts, option.WithoutAuthentication())
		credOpts, err := createSpannerOmniCredentials(opts.CaCertificate, opts.ClientCertificate, opts.ClientKey)
		if err != nil {
			return nil, err
		}
		if credOpts != nil {
			clientOpts = append(clientOpts, credOpts)
		}
	}
	if opts.UsePlainText {
		clientOpts = append(
			clientOpts,
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		)
	}

	clientOpts = append(clientOpts, opts.GoogleApiOpts...)
	// Pin the validated universe domain so vkit.NewClient cannot re-read a
	// changed GOOGLE_CLOUD_UNIVERSE_DOMAIN value (including when a trailing
	// option.WithUniverseDomain("") is present).
	return append(clientOpts, option.WithUniverseDomain(universeDomain)), nil
}

func (cl *AdapterClient) getMetadata() metadata.MD {
	return cl.md
}

func (cl *AdapterClient) getSession() session {
	cl.mu.RLock()
	defer cl.mu.RUnlock()
	return cl.session
}

func (cl *AdapterClient) setSession(s session) {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	cl.session = s
}

func (cl *AdapterClient) createSession(ctx context.Context,
	opts Options) error {
	req := &adapterpb.CreateSessionRequest{
		Parent:  opts.DatabaseUri,
		Session: &adapterpb.Session{},
	}

	err := RunCreateAdapterSessionWithRetry(
		ctx,
		func(ctx context.Context) error {
			createTime := time.Now()
			ctxWithMd := contextWithOutgoingMetadata(
				ctx,
				cl.getMetadata(),
				false,
			)
			resp, err := CreateSessionGrpc(
				ctxWithMd,
				req,
				cl,
			)
			if err != nil {
				return err
			}
			cl.setSession(session{resp.Name, createTime})
			return nil
		},
	)
	if err != nil {
		return err
	}
	return nil
}

// Gets the current Adapter session that should be used for all requests.
// Refresh the session if the current session is about to expire.
func (cl *AdapterClient) getOrRefreshSession(
	ctx context.Context,
) (session, error) {
	currentSession := cl.getSession()

	if time.Now().
		After(currentSession.createTime.Add(SessionRefreshTimeInterval)) {
		if err := cl.createSession(ctx, cl.opts); err != nil {
			return session{}, err
		}
		return cl.getSession(), nil
	}
	return currentSession, nil
}

func (cl *AdapterClient) close() error {
	if cl == nil || cl.gapicClient == nil {
		return nil
	}
	return cl.gapicClient.Close()
}
