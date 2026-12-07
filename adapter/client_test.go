//go:build unit
// +build unit

/*
Copyright 2024 Google LLC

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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	"google.golang.org/api/option/internaloption"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestGetOrRefreshSession(t *testing.T) {
	t.Cleanup(ResetGrpcFuncs())
	MockCreateSessionGrpc("refreshed-session")
	ctx := context.Background()

	tests := []struct {
		name            string
		initialSession  session
		refreshInterval time.Duration
		wantSession     session
	}{
		{
			name: "Session exists and is valid",
			initialSession: session{
				name:       "valid-session",
				createTime: time.Now(),
			},
			refreshInterval: 10 * time.Hour,
			wantSession:     session{name: "valid-session"},
		},
		{
			name: "Session needs refresh",
			initialSession: session{
				name:       "about-to-expire-session",
				createTime: time.Now().Add(-time.Hour),
			},
			refreshInterval: 1 * time.Second,
			wantSession:     session{name: "refreshed-session"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			SessionRefreshTimeInterval = tt.refreshInterval
			cl, err := newAdapterClient(context.Background(), Options{
				DatabaseUri:   "test",
				GoogleApiOpts: SkipAuthOpts,
			})
			assert.NoError(t, err)
			cl.session = tt.initialSession
			gotSession, err := cl.getOrRefreshSession(ctx)
			assert.NoError(t, err)
			if gotSession.name != tt.wantSession.name {
				t.Errorf(
					"getOrRefreshSession() session name = %v, want %v",
					gotSession.name,
					tt.wantSession.name,
				)
			}

		})
	}
}

func TestGetAllClientOpts(t *testing.T) {
	t.Parallel()
	opts := Options{}
	clientOpts, err := getAllClientOpts(opts)
	assert.NoError(t, err)
	assert.NotEmpty(t, clientOpts)

	opts.SpannerEndpoint = "some.endpoint"
	clientOpts, err = getAllClientOpts(opts)
	assert.NoError(t, err)
	assert.NotEmpty(t, clientOpts)

	opts.UsePlainText = true
	clientOpts, err = getAllClientOpts(opts)
	assert.NoError(t, err)
	assert.NotEmpty(t, clientOpts)

	opts.UsePlainText = false
	opts.InstanceType = Omni
	clientOpts, err = getAllClientOpts(opts)
	assert.NoError(t, err)
	assert.NotEmpty(t, clientOpts)
}

func TestGetAllClientOpts_ExperimentalHostDeprecatedButWorks(t *testing.T) {
	t.Parallel()
	opts := Options{
		ExperimentalHost: true,
	}
	clientOpts, err := getAllClientOpts(opts)
	assert.NoError(t, err)
	assert.NotEmpty(t, clientOpts)
}

func TestCreateSpannerOmniNoCredentials(t *testing.T) {
	t.Parallel()
	creds, err := createSpannerOmniCredentials("", "", "")
	assert.NoError(t, err)
	assert.Nil(t, creds)
}

func createDummyCerts(t *testing.T) (caFile, certFile, keyFile string) {
	t.Helper()
	dir := t.TempDir()
	caFile = filepath.Join(dir, "ca.crt")
	certFile = filepath.Join(dir, "client.crt")
	keyFile = filepath.Join(dir, "client.key")

	// Simplified dummy content, not valid certs
	assert.NoError(t, os.WriteFile(caFile, []byte("CA CERT"), 0644))
	assert.NoError(t, os.WriteFile(certFile, []byte("CLIENT CERT"), 0644))
	assert.NoError(t, os.WriteFile(keyFile, []byte("CLIENT KEY"), 0644))
	return
}

func TestCreateSpannerOmniCredentials(t *testing.T) {
	caFile, certFile, keyFile := createDummyCerts(t)

	tests := []struct {
		name       string
		caCert     string
		clientCert string
		clientKey  string
		wantErr    bool
		expectTLS  bool
		expectMTLS bool
	}{
		{
			name:    "No certs",
			wantErr: false,
		},
		{
			name:    "CA cert only - invalid content",
			caCert:  caFile, // Will fail to parse as PEM
			wantErr: true,
		},
		{
			name:       "Client cert without key",
			caCert:     caFile,
			clientCert: certFile,
			wantErr:    true,
		},
		{
			name:      "Client key without cert",
			caCert:    caFile,
			clientKey: keyFile,
			wantErr:   true,
		},
		{
			name:       "All certs - invalid content",
			caCert:     caFile,
			clientCert: certFile,
			clientKey:  keyFile,
			wantErr:    true, // Will fail to load key pair
		},
		// Success cases are hard to test without valid PEM data
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opt, err := createSpannerOmniCredentials(tt.caCert, tt.clientCert, tt.clientKey)
			if (err != nil) != tt.wantErr {
				t.Errorf("createSpannerOmniCredentials() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && tt.caCert != "" {
				assert.NotNil(t, opt, "Expected a ClientOption to be returned")
			} else if !tt.wantErr && tt.caCert == "" {
				assert.Nil(t, opt, "Expected nil option when no CA cert")
			}
		})
	}
}

func pinDialEnv(t *testing.T) {
	t.Helper()
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")
	t.Setenv("GOOGLE_API_USE_MTLS_ENDPOINT", "")
	t.Setenv("GOOGLE_API_USE_MTLS", "")
	t.Setenv("GOOGLE_API_USE_CLIENT_CERTIFICATE", "false")
}

func dummyClientCertSource() option.ClientCertSource {
	return func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return &tls.Certificate{}, nil
	}
}

func TestNewAdapterClient_TargetResolution(t *testing.T) {
	tests := []struct {
		name              string
		opts              Options
		envUniverseDomain string
		envMTLSEndpoint   string
		envUseClientCert  string
		withClientCert    bool
		wantTarget        string
	}{
		{
			name:       "default_universe_unset_env",
			wantTarget: "spanner.googleapis.com:443",
		},
		{
			name:              "default_universe_empty_env",
			envUniverseDomain: "",
			wantTarget:        "spanner.googleapis.com:443",
		},
		{
			name:             "default_universe_auto_with_client_cert_preserves_plain_tls",
			envMTLSEndpoint:  "auto",
			envUseClientCert: "true",
			withClientCert:   true,
			wantTarget:       "spanner.googleapis.com:443",
		},
		{
			name: "google_api_opts_universe_domain",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("universe.example.com"),
				},
			},
			wantTarget: "spanner.universe.example.com:443",
		},
		{
			name:              "env_universe_domain_trimmed",
			envUniverseDomain: " universe.example.com\t",
			wantTarget:        "spanner.universe.example.com:443",
		},
		{
			name: "options_universe_domain_trimmed_overrides_env",
			opts: Options{
				UniverseDomain: "  universe.example.com  ",
			},
			envUniverseDomain: "env.example.com",
			wantTarget:        "spanner.universe.example.com:443",
		},
		{
			name: "google_api_opts_overrides_options_universe_domain",
			opts: Options{
				UniverseDomain: "struct.example.com",
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("opt.example.com"),
				},
			},
			wantTarget: "spanner.opt.example.com:443",
		},
		{
			name: "explicit_endpoint_trimmed",
			opts: Options{
				SpannerEndpoint: "  custom.example.com:443  ",
			},
			wantTarget: "custom.example.com:443",
		},
		{
			name: "explicit_endpoint_with_universe_domain",
			opts: Options{
				SpannerEndpoint: "  custom.example.com:443  ",
				UniverseDomain:  "universe.example.com",
			},
			wantTarget: "custom.example.com:443",
		},
		{
			name:            "default_universe_mtls_endpoint_always",
			envMTLSEndpoint: "always",
			wantTarget:      "spanner.mtls.googleapis.com:443",
		},
		{
			name: "custom_universe_mtls_endpoint_always",
			opts: Options{
				UniverseDomain: "universe.example.com",
			},
			envMTLSEndpoint: "ALWAYS",
			wantTarget:      "spanner.mtls.universe.example.com:443",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pinDialEnv(t)
			if tc.envUniverseDomain != "" {
				t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", tc.envUniverseDomain)
			}
			if tc.envMTLSEndpoint != "" {
				t.Setenv("GOOGLE_API_USE_MTLS_ENDPOINT", tc.envMTLSEndpoint)
			}
			if tc.envUseClientCert != "" {
				t.Setenv("GOOGLE_API_USE_CLIENT_CERTIFICATE", tc.envUseClientCert)
			}

			opts := tc.opts
			apiOpts := make([]option.ClientOption, 0, len(tc.opts.GoogleApiOpts)+4)
			apiOpts = append(apiOpts,
				option.WithoutAuthentication(),
				option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
			)
			if tc.withClientCert {
				apiOpts = append(apiOpts,
					option.WithClientCertSource(dummyClientCertSource()),
					internaloption.SkipDialSettingsValidation(),
				)
			}
			apiOpts = append(apiOpts, tc.opts.GoogleApiOpts...)
			opts.GoogleApiOpts = apiOpts

			cl, err := newAdapterClient(t.Context(), opts)
			require.NoError(t, err, "newAdapterClient(%s) unexpected error", tc.name)
			t.Cleanup(func() { _ = cl.gapicClient.Close() })

			gotTarget := cl.gapicClient.Connection().Target()
			if gotTarget != tc.wantTarget {
				t.Errorf("newAdapterClient(%s) target = %q, want %q", tc.name, gotTarget, tc.wantTarget)
			}
		})
	}
}

func TestGetAllClientOpts_ValidationErrors(t *testing.T) {
	tests := []struct {
		name              string
		opts              Options
		envUniverseDomain string
		wantErrSubstr     string
	}{
		{
			name:          "blank_spanner_endpoint",
			opts:          Options{SpannerEndpoint: "   "},
			wantErrSubstr: "SpannerEndpoint",
		},
		{
			name:          "internal_whitespace_spanner_endpoint",
			opts:          Options{SpannerEndpoint: "spanner.example.com :443"},
			wantErrSubstr: "SpannerEndpoint",
		},
		{
			name:          "blank_spanner_endpoint_with_valid_universe_domain",
			opts:          Options{SpannerEndpoint: " \t ", UniverseDomain: "universe.example.com"},
			wantErrSubstr: "SpannerEndpoint",
		},
		{
			name:          "blank_universe_domain",
			opts:          Options{UniverseDomain: "   "},
			wantErrSubstr: "UniverseDomain",
		},
		{
			name:          "internal_whitespace_universe_domain",
			opts:          Options{UniverseDomain: "universe example.com"},
			wantErrSubstr: "UniverseDomain",
		},
		{
			name:          "blank_universe_domain_with_custom_endpoint",
			opts:          Options{SpannerEndpoint: "localhost:9010", UniverseDomain: "   "},
			wantErrSubstr: "UniverseDomain",
		},
		{
			name:              "blank_env_universe_domain",
			envUniverseDomain: "   ",
			wantErrSubstr:     "GOOGLE_CLOUD_UNIVERSE_DOMAIN",
		},
		{
			name:              "internal_whitespace_env_universe_domain",
			envUniverseDomain: "universe\nexample.com",
			wantErrSubstr:     "GOOGLE_CLOUD_UNIVERSE_DOMAIN",
		},
		{
			name:              "blank_env_universe_domain_with_custom_endpoint",
			opts:              Options{SpannerEndpoint: "localhost:9010"},
			envUniverseDomain: "   ",
			wantErrSubstr:     "GOOGLE_CLOUD_UNIVERSE_DOMAIN",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pinDialEnv(t)
			if tc.envUniverseDomain != "" {
				t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", tc.envUniverseDomain)
			}

			_, err := getAllClientOpts(tc.opts)
			require.Error(t, err, "getAllClientOpts(%s) expected error, got nil", tc.name)
			assert.Contains(t, err.Error(), tc.wantErrSubstr)
		})
	}
}
