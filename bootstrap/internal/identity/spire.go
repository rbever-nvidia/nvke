// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package identity

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"net"
	"strings"
	"text/template"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	clientcmdv1 "k8s.io/client-go/tools/clientcmd/api/v1"
	"k8s.io/utils/ptr"

	bootstrapv1alpha1 "github.com/dsx-ai-factory/nvke/bootstrap/api/v1alpha1"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/config"
)

const (
	spireEndpointSocketEnv = "SPIFFE_ENDPOINT_SOCKET"
	spireJWTAudienceEnv    = "SPIFFE_JWT_AUDIENCE"
	spireJWTHintEnv        = "SPIFFE_JWT_HINT"
)

//go:embed spire-agent.conf.tmpl
var spireAgentConfigTemplate string

// SPIREConfig holds the effective SPIRE bootstrap settings resolved from
// NVKEConfig.spec.bootstrapIdentity.spire and provider defaults.
type SPIREConfig struct {
	AgentConfigPath     string
	ServerAddress       string
	TrustDomain         string
	TrustBundlePath     string
	TrustBundleRef      *bootstrapv1alpha1.SecretKeyRef
	ExecPluginPath      string
	WorkloadAPIEndpoint string
	Audience            string
	JWTHint             string
	NodeAttestorType    bootstrapv1alpha1.SPIRENodeAttestorType
	TPMPluginCmd        string
}

// ResolveSPIREConfig merges per-NVKEConfig SPIRE settings with provider defaults.
func ResolveSPIREConfig(spec *bootstrapv1alpha1.SPIREBootstrapIdentity, defaults config.Config, clusterName string) SPIREConfig {
	if spec == nil {
		spec = &bootstrapv1alpha1.SPIREBootstrapIdentity{}
	}

	var jwtAudience, jwtHint string
	if spec.JWT != nil {
		jwtAudience = spec.JWT.Audience
		jwtHint = spec.JWT.Hint
	}

	var attestorType bootstrapv1alpha1.SPIRENodeAttestorType
	var pluginCmd string
	if spec.NodeAttestor != nil {
		attestorType = spec.NodeAttestor.Type
		pluginCmd = spec.NodeAttestor.PluginCmd
	}

	return SPIREConfig{
		AgentConfigPath:     firstNonEmpty(spec.AgentConfigPath, defaults.SpireAgentConfigPath),
		ServerAddress:       firstNonEmpty(spec.ServerAddress, defaults.SpireServerAddress),
		TrustDomain:         firstNonEmpty(spec.TrustDomain, defaults.SpireTrustDomain),
		TrustBundlePath:     firstNonEmpty(spec.TrustBundlePath, defaults.SpireTrustBundlePath),
		TrustBundleRef:      spec.TrustBundleRef,
		ExecPluginPath:      firstNonEmpty(spec.ExecPluginPath, defaults.SpireExecPluginPath),
		WorkloadAPIEndpoint: firstNonEmpty(spec.WorkloadAPIEndpoint, defaults.SpireWorkloadAPIEndpoint),
		Audience:            firstNonEmpty(jwtAudience, clusterName),
		JWTHint:             firstNonEmpty(jwtHint, defaults.SpireJWTHint),
		NodeAttestorType:    attestorType,
		TPMPluginCmd:        firstNonEmpty(pluginCmd, defaults.SpireTPMPluginCmd),
	}
}

// SPIREAgentConfigInput holds values rendered into a node's SPIRE agent.conf.
type SPIREAgentConfigInput struct {
	ServerAddress    string
	TrustDomain      string
	TrustBundlePath  string
	NodeAttestorType bootstrapv1alpha1.SPIRENodeAttestorType
	PluginCmd        string
	JoinToken        string
}

type spireAgentTemplateData struct {
	ServerHost       string
	ServerPort       string
	TrustDomain      string
	TrustBundlePath  string
	NodeAttestorType string
	PluginCmd        string
	JoinToken        string
}

// RenderSPIREAgentConfig renders a SPIRE agent HCL configuration file.
func RenderSPIREAgentConfig(in SPIREAgentConfigInput) (string, error) {
	host, port, err := net.SplitHostPort(in.ServerAddress)
	if err != nil {
		return "", fmt.Errorf("splitting SPIRE serverAddress %q into host and port: %w", in.ServerAddress, err)
	}
	if host == "" || port == "" {
		return "", fmt.Errorf("SPIRE serverAddress %q must contain both host and port", in.ServerAddress)
	}

	data := spireAgentTemplateData{
		ServerHost:       host,
		ServerPort:       port,
		TrustDomain:      in.TrustDomain,
		TrustBundlePath:  in.TrustBundlePath,
		NodeAttestorType: string(in.NodeAttestorType),
		PluginCmd:        in.PluginCmd,
		JoinToken:        in.JoinToken,
	}

	tmpl, err := template.New("spire-agent.conf").Parse(spireAgentConfigTemplate)
	if err != nil {
		return "", fmt.Errorf("parsing SPIRE agent config template: %w", err)
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("rendering SPIRE agent config template: %w", err)
	}
	return buf.String(), nil
}

func resolveSPIRE(ctx context.Context, in ResolveInput) (BootstrapCredential, error) {
	spireCfg := ResolveSPIREConfig(in.NVKEConfig.Spec.BootstrapIdentity.SPIRE, in.Config, in.ClusterName)

	if spireCfg.ServerAddress == "" {
		return BootstrapCredential{}, errors.New("SPIRE serverAddress must be set in spec.bootstrapIdentity.spire.serverAddress or --spire-server-address")
	}
	if spireCfg.NodeAttestorType == "" {
		return BootstrapCredential{}, errors.New("spec.bootstrapIdentity.spire.nodeAttestor.type is required")
	}

	trustDomain, trustBundlePEM, err := resolveSPIRETrustBundle(ctx, in, spireCfg)
	if err != nil {
		return BootstrapCredential{}, err
	}

	pluginCmd, joinToken, err := resolveSPIREAttestor(ctx, in, spireCfg)
	if err != nil {
		return BootstrapCredential{}, err
	}

	agentConf, err := RenderSPIREAgentConfig(SPIREAgentConfigInput{
		ServerAddress:    spireCfg.ServerAddress,
		TrustDomain:      trustDomain,
		TrustBundlePath:  spireCfg.TrustBundlePath,
		NodeAttestorType: spireCfg.NodeAttestorType,
		PluginCmd:        pluginCmd,
		JoinToken:        joinToken,
	})
	if err != nil {
		return BootstrapCredential{}, err
	}

	execEnv := []clientcmdv1.ExecEnvVar{
		{Name: spireEndpointSocketEnv, Value: spireCfg.WorkloadAPIEndpoint},
		{Name: spireJWTAudienceEnv, Value: spireCfg.Audience},
	}
	if spireCfg.JWTHint != "" {
		execEnv = append(execEnv, clientcmdv1.ExecEnvVar{Name: spireJWTHintEnv, Value: spireCfg.JWTHint})
	}

	agentConfPermissions := "0644"
	preJoinCommands := []string{"systemctl daemon-reload", "systemctl restart spire-agent"}
	if spireCfg.NodeAttestorType == bootstrapv1alpha1.SPIRENodeAttestorTypeJoinToken {
		agentConfPermissions = "0640"
		preJoinCommands = []string{
			fmt.Sprintf("if getent group spire >/dev/null 2>&1; then chgrp spire %q; fi", spireCfg.AgentConfigPath),
			"systemctl daemon-reload",
			"systemctl restart spire-agent",
		}
	}
	if socketPath := unixSocketPath(spireCfg.WorkloadAPIEndpoint); socketPath != "" {
		timeoutSeconds := ptr.Deref(in.NVKEConfig.Spec.Timeouts.TLSBootstrapSeconds, config.DefaultTLSBootstrapSeconds)
		preJoinCommands = append(preJoinCommands, spireWaitForSocketCommand(socketPath, timeoutSeconds))
	}

	kubeconfigFile, err := renderDiscoveryKubeconfigFile(in.ControlPlaneEndpoint, in.CACertPEM, spireCfg.ExecPluginPath, execEnv)
	if err != nil {
		return BootstrapCredential{}, err
	}

	return BootstrapCredential{
		KubeconfigPath:    kubeconfigFile.Path,
		CleanupKubeconfig: true,
		Files: []bootstrapv1alpha1.File{
			{
				Path:        spireCfg.TrustBundlePath,
				Owner:       "root:root",
				Permissions: "0644",
				Content:     string(trustBundlePEM),
			},
			{
				Path:        spireCfg.AgentConfigPath,
				Owner:       "root:root",
				Permissions: agentConfPermissions,
				Content:     agentConf,
			},
			{
				Path:        "/etc/systemd/system/spire-agent.service.d/10-workload-path.conf",
				Owner:       "root:root",
				Permissions: "0644",
				Content:     "[Service]\nAmbientCapabilities=CAP_SYS_PTRACE\n",
			},
			kubeconfigFile,
		},
		PreJoinCommands: preJoinCommands,
	}, nil
}

func resolveSPIRETrustBundle(ctx context.Context, in ResolveInput, spireCfg SPIREConfig) (string, []byte, error) {
	trustDomain := spireCfg.TrustDomain
	var trustBundlePEM []byte
	var err error

	if spireCfg.TrustBundleRef != nil {
		trustBundlePEM, err = readSecretKey(ctx, in.Client, in.NVKEConfig.Namespace, spireCfg.TrustBundleRef.Name, spireCfg.TrustBundleRef.Key)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return "", nil, &WaitingError{
					Reason:  bootstrapv1alpha1.WaitingForBootstrapIdentityReason,
					Message: fmt.Sprintf("Waiting for SPIRE trust bundle Secret %s/%s", in.NVKEConfig.Namespace, spireCfg.TrustBundleRef.Name),
				}
			}
			return "", nil, fmt.Errorf("reading SPIRE trustBundleRef: %w", err)
		}
	} else {
		if in.TrustBundleProvider == nil {
			return "", nil, errors.New("SPIRE trustBundleRef not set and no TrustBundleProvider configured")
		}
		var resolvedTD string
		resolvedTD, trustBundlePEM, err = in.TrustBundleProvider.GetTrustBundle(ctx, trustDomain)
		if err != nil {
			return "", nil, fmt.Errorf("fetching default SPIRE trust bundle: %w", err)
		}
		trustDomain = firstNonEmpty(trustDomain, resolvedTD)
	}

	if trustDomain == "" {
		return "", nil, errors.New("SPIRE trustDomain must be set in spec.bootstrapIdentity.spire.trustDomain or --spire-trust-domain")
	}
	return trustDomain, trustBundlePEM, nil
}

func resolveSPIREAttestor(ctx context.Context, in ResolveInput, spireCfg SPIREConfig) (string, string, error) {
	switch spireCfg.NodeAttestorType {
	case bootstrapv1alpha1.SPIRENodeAttestorTypeTPM:
		return spireCfg.TPMPluginCmd, "", nil
	case bootstrapv1alpha1.SPIRENodeAttestorTypeJoinToken:
		secretName := in.MachineName + "-spire-join-token"
		tokenBytes, err := readSecretKey(ctx, in.Client, in.NVKEConfig.Namespace, secretName, config.DefaultSpireJoinTokenSecretKey)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return "", "", &WaitingError{
					Reason:  bootstrapv1alpha1.WaitingForBootstrapIdentityReason,
					Message: fmt.Sprintf("Waiting for SPIRE join token Secret %s/%s", in.NVKEConfig.Namespace, secretName),
				}
			}
			return "", "", fmt.Errorf("reading SPIRE join token secret %s: %w", secretName, err)
		}
		joinToken := strings.TrimSpace(string(tokenBytes))
		if joinToken == "" {
			return "", "", &WaitingError{
				Reason:  bootstrapv1alpha1.WaitingForBootstrapIdentityReason,
				Message: fmt.Sprintf("SPIRE join token Secret %s/%s has empty %q key", in.NVKEConfig.Namespace, secretName, config.DefaultSpireJoinTokenSecretKey),
			}
		}
		return "", joinToken, nil
	default:
		return "", "", fmt.Errorf("unsupported SPIRE nodeAttestor.type %q", spireCfg.NodeAttestorType)
	}
}

func unixSocketPath(endpoint string) string {
	if strings.HasPrefix(endpoint, "unix://") {
		return strings.TrimPrefix(endpoint, "unix://")
	}
	if strings.HasPrefix(endpoint, "/") {
		return endpoint
	}
	return ""
}

func spireWaitForSocketCommand(socketPath string, timeoutSeconds int32) string {
	quoted := "'" + strings.ReplaceAll(socketPath, "'", `'\''`) + "'"
	return fmt.Sprintf(
		`i=0; while [ ! -S %s ]; do if [ "$i" -ge %d ]; then journalctl -u spire-agent -n 50 --no-pager >&2 || true; printf 'timed out waiting %ds for SPIRE Workload API socket %%s\n' %s >&2; exit 1; fi; sleep 1; i=$((i + 1)); done`,
		quoted,
		timeoutSeconds,
		timeoutSeconds,
		quoted,
	)
}
