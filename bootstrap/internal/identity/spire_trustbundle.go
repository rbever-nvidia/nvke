// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package identity

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/workloadapi"
)

// TrustBundleProvider fetches the initial SPIRE PEM trust bundle when an
// NVKEConfig does not specify spec.bootstrapIdentity.spire.trustBundleRef.
type TrustBundleProvider interface {
	GetTrustBundle(ctx context.Context, trustDomain string) (resolvedDomain string, bundlePEM []byte, err error)
}

// DefaultTrustBundleProvider resolves the SPIRE trust bundle from a SPIFFE
// Workload API socket or, if unset, from a configured local PEM file.
type DefaultTrustBundleProvider struct {
	EndpointSocket string
	BundleFile     string
}

// GetTrustBundle fetches the PEM trust bundle from the configured source.
func (p *DefaultTrustBundleProvider) GetTrustBundle(ctx context.Context, trustDomain string) (string, []byte, error) {
	if p.EndpointSocket != "" {
		return fetchFromWorkloadAPI(ctx, p.EndpointSocket, trustDomain)
	}
	if p.BundleFile != "" {
		data, err := os.ReadFile(p.BundleFile)
		if err != nil {
			return "", nil, fmt.Errorf("reading SPIRE trust bundle file %q: %w", p.BundleFile, err)
		}
		if len(data) == 0 {
			return "", nil, fmt.Errorf("SPIRE trust bundle file %q is empty", p.BundleFile)
		}
		return trustDomain, data, nil
	}
	return "", nil, errors.New("no default SPIRE trust bundle source configured (set --spiffe-endpoint-socket, --spire-trust-bundle-file, or spec.bootstrapIdentity.spire.trustBundleRef)")
}

func fetchFromWorkloadAPI(ctx context.Context, socket, requestedTrustDomain string) (string, []byte, error) {
	c, err := workloadapi.New(ctx, workloadapi.WithAddr(socket))
	if err != nil {
		return "", nil, fmt.Errorf("creating SPIFFE workload API client: %w", err)
	}
	defer c.Close()

	x509Ctx, err := c.FetchX509Context(ctx)
	if err != nil {
		return "", nil, fmt.Errorf("fetching SPIFFE X.509 context: %w", err)
	}

	var td spiffeid.TrustDomain
	if requestedTrustDomain != "" {
		td, err = spiffeid.TrustDomainFromString(requestedTrustDomain)
		if err != nil {
			return "", nil, fmt.Errorf("parsing trust domain %q: %w", requestedTrustDomain, err)
		}
	} else {
		if len(x509Ctx.SVIDs) == 0 {
			return "", nil, errors.New("no SPIFFE SVIDs returned by workload API")
		}
		td = x509Ctx.SVIDs[0].ID.TrustDomain()
	}

	bundle, ok := x509Ctx.Bundles.Get(td)
	if !ok {
		return "", nil, fmt.Errorf("no trust bundle found for trust domain %q", td.Name())
	}
	pemBytes, err := bundle.Marshal()
	if err != nil {
		return "", nil, fmt.Errorf("marshaling trust bundle for %q: %w", td.Name(), err)
	}
	return td.Name(), pemBytes, nil
}
