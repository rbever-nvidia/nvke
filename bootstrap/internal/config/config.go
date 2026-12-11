// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"flag"
	"strings"
	"time"
)

const (
	DefaultSpireAgentConfigPath     = "/etc/spire-agent/agent.conf"
	DefaultSpireClassName           = "spire-mgmt-spire"
	DefaultSpireTrustBundlePath     = "/etc/spire-agent/initial-trust-bundle.pem"
	DefaultSpireExecPluginPath      = "/opt/spiffe/bin/k8s-spiffe-workload-jwt-exec-auth"
	DefaultSpireWorkloadAPIEndpoint = "unix:///tmp/spire-agent/public/api.sock"
	DefaultSpireJWTHint             = "kubelet-bootstrap"
	DefaultSpireTPMPluginCmd        = "/usr/local/lib/spire-agent/tpm_attestor_agent"
	DefaultSpireJoinTokenTTL        = time.Hour
	DefaultSpireJoinTokenSecretKey  = "token"

	DefaultDSXIMDSEndpoint       = "http://169.254.169.254"
	DefaultDSXIMDSExecPluginPath = "/opt/dsx/bin/dsx-imds-credential"

	DefaultDNSDomain                 = "cluster.local"
	DefaultCRISocket                 = "unix:///var/run/containerd/containerd.sock"
	DefaultCertificatesDir           = "/etc/kubernetes/pki"
	DefaultKubeletDropInDir          = "/etc/kubernetes/kubelet.conf.d"
	DefaultBootstrapKubeconfigPath   = "/etc/kubernetes/bootstrap-kubelet.conf"
	DefaultKubeletKubeconfigPath     = "/etc/kubernetes/kubelet.conf"
	DefaultKubeletConfigPath         = "/var/lib/kubelet/config.yaml"
	DefaultKubeletSystemdDropInPath  = "/etc/systemd/system/kubelet.service.d/20-nvke-bootstrap.conf"
	DefaultBootstrapScriptPath       = "/run/nvke/bootstrap-worker.sh"
	DefaultJoinCommand               = "/bin/bash " + DefaultBootstrapScriptPath
	DefaultTLSBootstrapSeconds       = int32(300)
)

// Config holds provider-level defaults for CABPNVKE.
type Config struct {
	SpireServerAddress       string
	SpireTrustDomain         string
	SpireClassName           string
	SpireEndpointSocket      string
	SpireTrustBundleFile     string
	SpireAgentConfigPath     string
	SpireTrustBundlePath     string
	SpireExecPluginPath      string
	SpireWorkloadAPIEndpoint string
	SpireJWTHint             string
	SpireTPMPluginCmd        string
	SpireJoinTokenTTL        time.Duration

	DSXIMDSEndpoint       string
	DSXIMDSExecPluginPath string

	DefaultDNSDomain   string
	ClusterDNSOverride []string
	DefaultCRISocket   string
	CertificatesDir    string
	KubeletDropInDir   string
	JoinCommand        string

	clusterDNSFlag string
}

// Default returns a Config populated with built-in defaults.
func Default() Config {
	return Config{
		SpireClassName:           DefaultSpireClassName,
		SpireAgentConfigPath:     DefaultSpireAgentConfigPath,
		SpireTrustBundlePath:     DefaultSpireTrustBundlePath,
		SpireExecPluginPath:      DefaultSpireExecPluginPath,
		SpireWorkloadAPIEndpoint: DefaultSpireWorkloadAPIEndpoint,
		SpireJWTHint:             DefaultSpireJWTHint,
		SpireTPMPluginCmd:        DefaultSpireTPMPluginCmd,
		SpireJoinTokenTTL:        DefaultSpireJoinTokenTTL,
		DSXIMDSEndpoint:          DefaultDSXIMDSEndpoint,
		DSXIMDSExecPluginPath:    DefaultDSXIMDSExecPluginPath,
		DefaultDNSDomain:         DefaultDNSDomain,
		DefaultCRISocket:         DefaultCRISocket,
		CertificatesDir:          DefaultCertificatesDir,
		KubeletDropInDir:         DefaultKubeletDropInDir,
		JoinCommand:              DefaultJoinCommand,
	}
}

// BindFlags registers CLI flags for provider configuration.
func (c *Config) BindFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.SpireServerAddress, "spire-server-address", c.SpireServerAddress, "Default SPIRE server host:port for worker agents.")
	fs.StringVar(&c.SpireTrustDomain, "spire-trust-domain", c.SpireTrustDomain, "Default SPIFFE trust domain for worker agents.")
	fs.StringVar(&c.SpireClassName, "spire-class-name", c.SpireClassName, "SPIRE className used for bootstrap ClusterStaticEntry objects.")
	fs.StringVar(&c.SpireEndpointSocket, "spiffe-endpoint-socket", c.SpireEndpointSocket, "SPIFFE Workload API socket used to fetch the default SPIRE trust bundle.")
	fs.StringVar(&c.SpireTrustBundleFile, "spire-trust-bundle-file", c.SpireTrustBundleFile, "Optional PEM file path providing the default SPIRE trust bundle when no Workload API socket is set.")
	fs.StringVar(&c.SpireAgentConfigPath, "spire-agent-config-path", c.SpireAgentConfigPath, "Default path on workers for SPIRE agent.conf.")
	fs.StringVar(&c.SpireTrustBundlePath, "spire-trust-bundle-path", c.SpireTrustBundlePath, "Default path on workers for the initial SPIRE trust bundle.")
	fs.StringVar(&c.SpireExecPluginPath, "spire-exec-plugin-path", c.SpireExecPluginPath, "Default SPIRE exec plugin binary path on workers.")
	fs.StringVar(&c.SpireWorkloadAPIEndpoint, "spire-workload-api-endpoint", c.SpireWorkloadAPIEndpoint, "Default SPIRE Workload API socket on workers.")
	fs.StringVar(&c.SpireJWTHint, "spire-jwt-hint", c.SpireJWTHint, "Default SPIRE JWT-SVID hint.")
	fs.StringVar(&c.SpireTPMPluginCmd, "spire-tpm-plugin-cmd", c.SpireTPMPluginCmd, "Default TPM node attestor binary path on workers.")
	fs.DurationVar(&c.SpireJoinTokenTTL, "spire-join-token-ttl", c.SpireJoinTokenTTL, "Default TTL for SPIRE join tokens.")

	fs.StringVar(&c.DSXIMDSEndpoint, "dsx-imds-endpoint", c.DSXIMDSEndpoint, "Default DSX IMDS base URL.")
	fs.StringVar(&c.DSXIMDSExecPluginPath, "dsx-imds-exec-plugin-path", c.DSXIMDSExecPluginPath, "Default direct DSX IMDS exec plugin binary path on workers.")

	fs.StringVar(&c.DefaultDNSDomain, "default-dns-domain", c.DefaultDNSDomain, "Default Kubernetes cluster DNS domain.")
	fs.StringVar(&c.clusterDNSFlag, "cluster-dns", "", "Optional comma-separated cluster DNS resolver IPs overriding service CIDR derivation.")
	fs.StringVar(&c.DefaultCRISocket, "default-cri-socket", c.DefaultCRISocket, "Default container runtime socket path.")
	fs.StringVar(&c.CertificatesDir, "certificates-dir", c.CertificatesDir, "Default Kubernetes PKI certificates directory on workers.")
	fs.StringVar(&c.KubeletDropInDir, "kubelet-dropin-dir", c.KubeletDropInDir, "Kubelet drop-in configuration directory on workers.")
	fs.StringVar(&c.JoinCommand, "join-command", c.JoinCommand, "Worker join command executed by cloud-init.")
}

// Finalize normalizes flag values after flag.Parse.
func (c *Config) Finalize() {
	if c.clusterDNSFlag == "" {
		return
	}
	var ips []string
	for _, raw := range strings.Split(c.clusterDNSFlag, ",") {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			ips = append(ips, trimmed)
		}
	}
	c.ClusterDNSOverride = ips
}
