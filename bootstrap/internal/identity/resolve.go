// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package identity

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	clientcmdv1 "k8s.io/client-go/tools/clientcmd/api/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	bootstrapv1alpha1 "github.com/dsx-ai-factory/nvke/bootstrap/api/v1alpha1"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/config"
)

const (
	dsxIMDSEndpointEnv = "DSX_IMDS_ENDPOINT"
	dsxIMDSAudienceEnv = "DSX_IMDS_AUDIENCE"
)

// WaitingError indicates that a required identity dependency (such as a Secret)
// is not yet ready and the caller should requeue.
type WaitingError struct {
	Reason  string
	Message string
}

func (e *WaitingError) Error() string { return e.Message }

// BootstrapCredential describes how kubelet authenticates its initial TLS
// bootstrap CSR, plus any node-side files and commands required before kubelet starts.
type BootstrapCredential struct {
	KubeconfigPath    string
	CleanupKubeconfig bool
	Files             []bootstrapv1alpha1.File
	PreJoinCommands   []string
}

// ResolveInput holds all inputs needed to resolve a node's bootstrap credential.
type ResolveInput struct {
	Client               client.Reader
	Config               config.Config
	TrustBundleProvider  TrustBundleProvider
	NVKEConfig           *bootstrapv1alpha1.NVKEConfig
	ClusterName          string
	MachineName          string
	ControlPlaneEndpoint string
	CACertPEM            []byte
}

// Resolve translates NVKEConfig.spec.bootstrapIdentity into the kubelet bootstrap
// credential and any host-agent setup needed before kubelet starts.
func Resolve(ctx context.Context, in ResolveInput) (BootstrapCredential, error) {
	switch in.NVKEConfig.Spec.BootstrapIdentity.Type {
	case bootstrapv1alpha1.BootstrapIdentityTypeSPIRE:
		return resolveSPIRE(ctx, in)
	case bootstrapv1alpha1.BootstrapIdentityTypeDSXIMDS:
		return resolveDSXIMDS(in)
	case bootstrapv1alpha1.BootstrapIdentityTypeExternal:
		return resolveExternal(in.NVKEConfig)
	default:
		return BootstrapCredential{}, fmt.Errorf("unsupported bootstrapIdentity.type %q", in.NVKEConfig.Spec.BootstrapIdentity.Type)
	}
}

func resolveDSXIMDS(in ResolveInput) (BootstrapCredential, error) {
	spec := in.NVKEConfig.Spec.BootstrapIdentity.DSXIMDS
	if spec == nil {
		spec = &bootstrapv1alpha1.DSXIMDSBootstrapIdentity{}
	}

	endpoint := firstNonEmpty(spec.Endpoint, in.Config.DSXIMDSEndpoint)
	execPluginPath := firstNonEmpty(spec.ExecPluginPath, in.Config.DSXIMDSExecPluginPath)
	audience := firstNonEmpty(spec.Audience, in.ClusterName)

	kubeconfigFile, err := renderDiscoveryKubeconfigFile(
		in.ControlPlaneEndpoint,
		in.CACertPEM,
		execPluginPath,
		[]clientcmdv1.ExecEnvVar{
			{Name: dsxIMDSEndpointEnv, Value: endpoint},
			{Name: dsxIMDSAudienceEnv, Value: audience},
		},
	)
	if err != nil {
		return BootstrapCredential{}, err
	}

	return BootstrapCredential{
		KubeconfigPath:    kubeconfigFile.Path,
		CleanupKubeconfig: true,
		Files:             []bootstrapv1alpha1.File{kubeconfigFile},
	}, nil
}

func resolveExternal(cfg *bootstrapv1alpha1.NVKEConfig) (BootstrapCredential, error) {
	ext := cfg.Spec.BootstrapIdentity.External
	if ext == nil || ext.BootstrapKubeconfigPath == "" {
		return BootstrapCredential{}, errors.New("spec.bootstrapIdentity.external.bootstrapKubeconfigPath is required when type is External")
	}
	if !path.IsAbs(ext.BootstrapKubeconfigPath) {
		return BootstrapCredential{}, fmt.Errorf("spec.bootstrapIdentity.external.bootstrapKubeconfigPath %q must be an absolute path", ext.BootstrapKubeconfigPath)
	}
	return BootstrapCredential{
		KubeconfigPath: ext.BootstrapKubeconfigPath,
	}, nil
}

func renderDiscoveryKubeconfigFile(server string, caCertPEM []byte, execCommand string, execEnv []clientcmdv1.ExecEnvVar) (bootstrapv1alpha1.File, error) {
	if server == "" {
		return bootstrapv1alpha1.File{}, errors.New("discovery kubeconfig server must not be empty")
	}
	if len(caCertPEM) == 0 {
		return bootstrapv1alpha1.File{}, errors.New("discovery kubeconfig CA certificate must not be empty")
	}
	if execCommand == "" {
		return bootstrapv1alpha1.File{}, errors.New("discovery kubeconfig exec command must not be empty")
	}

	serverURL := server
	if !strings.HasPrefix(serverURL, "https://") && !strings.HasPrefix(serverURL, "http://") {
		serverURL = "https://" + serverURL
	}

	cfg := clientcmdv1.Config{
		APIVersion:     "v1",
		Kind:           "Config",
		CurrentContext: "default",
		Clusters: []clientcmdv1.NamedCluster{
			{
				Name: "default",
				Cluster: clientcmdv1.Cluster{
					Server:                   serverURL,
					CertificateAuthorityData: caCertPEM,
				},
			},
		},
		Contexts: []clientcmdv1.NamedContext{
			{
				Name: "default",
				Context: clientcmdv1.Context{
					Cluster:  "default",
					AuthInfo: "default",
				},
			},
		},
		AuthInfos: []clientcmdv1.NamedAuthInfo{
			{
				Name: "default",
				AuthInfo: clientcmdv1.AuthInfo{
					Exec: &clientcmdv1.ExecConfig{
						APIVersion:      "client.authentication.k8s.io/v1",
						Command:         execCommand,
						Env:             execEnv,
						InteractiveMode: clientcmdv1.NeverExecInteractiveMode,
					},
				},
			},
		},
	}

	content, err := yaml.Marshal(cfg)
	if err != nil {
		return bootstrapv1alpha1.File{}, fmt.Errorf("marshaling bootstrap kubeconfig: %w", err)
	}
	return bootstrapv1alpha1.File{
		Path:        config.DefaultBootstrapKubeconfigPath,
		Owner:       "root:root",
		Permissions: "0640",
		Content:     string(content),
	}, nil
}

func readSecretKey(ctx context.Context, reader client.Reader, namespace, name, key string) ([]byte, error) {
	s := &corev1.Secret{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, s); err != nil {
		return nil, err
	}
	data, ok := s.Data[key]
	if !ok {
		return nil, fmt.Errorf("secret %s/%s missing key %q", namespace, name, key)
	}
	return data, nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
