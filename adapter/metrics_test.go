//go:build unit
// +build unit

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
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"google.golang.org/api/option"
	"google.golang.org/api/option/internaloption"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TODO: Add unit tests to verify metric population affter integration with
// AdaptMessage is done.

// TestGenerateClientHash tests the generateClientHash function.
func TestGenerateClientHash(t *testing.T) {
	tests := []struct {
		name             string
		clientUID        string
		expectedValue    string
		expectedLength   int
		expectedMaxValue int64
	}{
		{"Simple UID", "exampleUID", "00006b", 6, 0x3FF},
		{"Empty UID", "", "000000", 6, 0x3FF},
		{"Special Characters", "!@#$%^&*()", "000389", 6, 0x3FF},
		{
			"Very Long UID",
			"aVeryLongUniqueIdentifierThatExceedsNormalLength",
			"000125",
			6,
			0x3FF,
		},
		{"Numeric UID", "1234567890", "00003e", 6, 0x3FF},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hash := generateClientHash(tt.clientUID)
			if hash != tt.expectedValue {
				t.Errorf("expected hash value %s, got %s", tt.expectedValue, hash)
			}
			// Check if the hash length is 6
			if len(hash) != tt.expectedLength {
				t.Errorf(
					"expected hash length %d, got %d",
					tt.expectedLength,
					len(hash),
				)
			}

			// Check if the hash is in the range [000000, 0003ff]
			hashValue, err := parseHex(hash)
			if err != nil {
				t.Errorf("failed to parse hash: %v", err)
			}
			if hashValue < 0 || hashValue > tt.expectedMaxValue {
				t.Errorf(
					"expected hash value in range [0, %d], got %d",
					tt.expectedMaxValue,
					hashValue,
				)
			}
		})
	}
}

// parseHex converts a hexadecimal string to an int64.
func parseHex(hexStr string) (int64, error) {
	var value int64
	_, err := fmt.Sscanf(hexStr, "%x", &value)
	return value, err
}

func TestCreateExporterOptions_TargetResolution(t *testing.T) {
	tests := []struct {
		name              string
		spannerOpts       []option.ClientOption
		envUniverseDomain string
		envMTLSEndpoint   string
		envUseClientCert  string
		withClientCert    bool
		wantTarget        string
	}{
		{
			name:       "default_universe_unset_env",
			wantTarget: "monitoring.googleapis.com:443",
		},
		{
			name:              "default_universe_empty_env",
			envUniverseDomain: "",
			wantTarget:        "monitoring.googleapis.com:443",
		},
		{
			name:             "default_universe_auto_with_client_cert_preserves_plain_tls",
			envMTLSEndpoint:  "auto",
			envUseClientCert: "true",
			withClientCert:   true,
			wantTarget:       "monitoring.googleapis.com:443",
		},
		{
			name: "explicit_with_universe_domain",
			spannerOpts: []option.ClientOption{
				option.WithUniverseDomain("universe.example.com"),
			},
			wantTarget: "monitoring.universe.example.com:443",
		},
		{
			name:              "env_universe_domain_trimmed",
			envUniverseDomain: " universe.example.com\t",
			wantTarget:        "monitoring.universe.example.com:443",
		},
		{
			name: "explicit_overrides_env_universe_domain",
			spannerOpts: []option.ClientOption{
				option.WithUniverseDomain("opt.example.com"),
			},
			envUniverseDomain: "env.example.com",
			wantTarget:        "monitoring.opt.example.com:443",
		},
		{
			name:            "default_universe_mtls_endpoint_always",
			envMTLSEndpoint: "always",
			wantTarget:      "monitoring.mtls.googleapis.com:443",
		},
		{
			name: "custom_universe_mtls_endpoint_always",
			spannerOpts: []option.ClientOption{
				option.WithUniverseDomain("universe.example.com"),
			},
			envMTLSEndpoint: "always",
			wantTarget:      "monitoring.mtls.universe.example.com:443",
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

			inputOpts := make([]option.ClientOption, 0, len(tc.spannerOpts)+4)
			inputOpts = append(inputOpts,
				option.WithoutAuthentication(),
				option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
			)
			if tc.withClientCert {
				inputOpts = append(inputOpts,
					option.WithClientCertSource(dummyClientCertSource()),
					internaloption.SkipDialSettingsValidation(),
				)
			}
			inputOpts = append(inputOpts, tc.spannerOpts...)

			exporterOpts, err := createExporterOptions(inputOpts...)
			require.NoError(t, err, "createExporterOptions(%s) unexpected error", tc.name)

			exporter, err := newMonitoringExporter(t.Context(), "test-project", "", nil, exporterOpts...)
			require.NoError(t, err, "newMonitoringExporter(%s) unexpected error", tc.name)
			t.Cleanup(func() { _ = exporter.Shutdown(context.Background()) })

			gotTarget := exporter.client.Connection().Target()
			if gotTarget != tc.wantTarget {
				t.Errorf("newMonitoringExporter(%s) target = %q, want %q", tc.name, gotTarget, tc.wantTarget)
			}
		})
	}
}

func TestCreateExporterOptions_OverridesSpannerOptsAndPreservesCallerSlice(t *testing.T) {
	pinDialEnv(t)

	spannerOpts, err := getAllClientOpts(Options{
		SpannerEndpoint: "custom-spanner.example.com:443",
		UniverseDomain:  "universe.example.com",
		GoogleApiOpts: []option.ClientOption{
			option.WithoutAuthentication(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		},
	})
	require.NoError(t, err)

	sentinel := option.WithUserAgent("sentinel-untouched")
	backing := make([]option.ClientOption, len(spannerOpts)+10)
	copy(backing, spannerOpts)
	backing[len(spannerOpts)] = sentinel
	callerSlice := backing[:len(spannerOpts)]

	exporterOpts, err := createExporterOptions(callerSlice...)
	require.NoError(t, err)
	assert.Equal(t, sentinel, backing[len(spannerOpts)], "createExporterOptions mutated caller slice backing array")

	exporter, err := newMonitoringExporter(t.Context(), "test-project", "", nil, exporterOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = exporter.Shutdown(context.Background()) })

	wantTarget := "monitoring.universe.example.com:443"
	gotTarget := exporter.client.Connection().Target()
	if gotTarget != wantTarget {
		t.Errorf("newMonitoringExporter() target = %q, want %q", gotTarget, wantTarget)
	}
}

func TestCreateExporterOptions_InvalidEnvUniverseDomain(t *testing.T) {
	tests := []struct {
		name              string
		envUniverseDomain string
	}{
		{name: "blank_env", envUniverseDomain: "   "},
		{name: "internal_whitespace_env", envUniverseDomain: "universe example.com"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pinDialEnv(t)
			t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", tc.envUniverseDomain)

			_, err := createExporterOptions()
			require.Error(t, err)
			assert.Contains(t, err.Error(), "GOOGLE_CLOUD_UNIVERSE_DOMAIN")

			_, _, err = builtInMeterProviderOptions("test-project", "", nil)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "GOOGLE_CLOUD_UNIVERSE_DOMAIN")
		})
	}
}

func TestBuiltInMeterProviderOptions_UsesTemplatedExporterOptions(t *testing.T) {
	pinDialEnv(t)

	mpOpts, exporter, err := builtInMeterProviderOptions(
		"test-project",
		"",
		nil,
		option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		option.WithEndpoint("custom-spanner.example.com:443"),
		option.WithUniverseDomain("universe.example.com"),
	)
	require.NoError(t, err, "builtInMeterProviderOptions() unexpected error")
	mp := sdkmetric.NewMeterProvider(mpOpts...)
	t.Cleanup(func() {
		_ = exporter.Shutdown(context.Background())
		_ = mp.Shutdown(context.Background())
	})

	want := "monitoring.universe.example.com:443"
	if got := exporter.client.Connection().Target(); got != want {
		t.Errorf("builtInMeterProviderOptions() exporter target = %q, want %q", got, want)
	}
}
