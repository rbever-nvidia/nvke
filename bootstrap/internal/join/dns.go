// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package join

import (
	"fmt"
	"math/big"
	"net/netip"
)

// DeriveClusterDNS computes the conventional Kubernetes cluster DNS server IPs
// (the 10th address in each service CIDR, matching kubeadm's default allocation).
func DeriveClusterDNS(serviceCIDRs []string) ([]string, error) {
	if len(serviceCIDRs) == 0 {
		return nil, fmt.Errorf("cluster service CIDR is required to derive clusterDNS")
	}

	dnsIPs := make([]string, 0, len(serviceCIDRs))
	for _, cidr := range serviceCIDRs {
		ip, err := tenthIPFromCIDR(cidr)
		if err != nil {
			return nil, fmt.Errorf("deriving cluster DNS IP from service CIDR %q: %w", cidr, err)
		}
		dnsIPs = append(dnsIPs, ip.String())
	}
	return dnsIPs, nil
}

func tenthIPFromCIDR(cidr string) (netip.Addr, error) {
	prefix, err := netip.ParsePrefix(cidr)
	if err != nil {
		return netip.Addr{}, err
	}
	masked := prefix.Masked()
	base := masked.Addr()

	raw := base.AsSlice()
	n := new(big.Int).SetBytes(raw)
	n.Add(n, big.NewInt(10))

	out := make([]byte, len(raw))
	nBytes := n.Bytes()
	if len(nBytes) > len(out) {
		return netip.Addr{}, fmt.Errorf("CIDR %q is too small for the 10th address", cidr)
	}
	copy(out[len(out)-len(nBytes):], nBytes)

	addr, ok := netip.AddrFromSlice(out)
	if !ok {
		return netip.Addr{}, fmt.Errorf("constructing IP from CIDR %q", cidr)
	}
	if !masked.Contains(addr) {
		return netip.Addr{}, fmt.Errorf("CIDR %q does not contain its 10th address %s", cidr, addr)
	}
	return addr, nil
}
