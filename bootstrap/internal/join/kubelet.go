// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package join

import (
	_ "embed"
	"fmt"
	"path"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/version"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/yaml"

	bootstrapv1alpha1 "github.com/dsx-ai-factory/nvke/bootstrap/api/v1alpha1"
)

const (
	kubeletAPIVersion = "kubelet.config.k8s.io/v1beta1"

	defaultMaxParallelImagePulls = int32(4)
	defaultPodPidsLimit          = int64(16384)
	defaultKubeReservedMemory    = "2Gi"
	defaultSystemReservedMemory  = "16Gi"
	imageVolumeFeatureGate       = "ImageVolume"
)

type kubeletX509Authentication struct {
	ClientCAFile string `json:"clientCAFile,omitempty"`
}

type kubeletWebhookAuthentication struct {
	Enabled *bool `json:"enabled,omitempty"`
}

type kubeletAnonymousAuthentication struct {
	Enabled *bool `json:"enabled,omitempty"`
}

type kubeletAuthentication struct {
	X509      kubeletX509Authentication      `json:"x509,omitempty"`
	Webhook   kubeletWebhookAuthentication   `json:"webhook,omitempty"`
	Anonymous kubeletAnonymousAuthentication `json:"anonymous,omitempty"`
}

type kubeletAuthorization struct {
	Mode string `json:"mode,omitempty"`
}

// kubeletConfiguration is the subset of kubelet.config.k8s.io/v1beta1
// KubeletConfiguration rendered by CABPNVKE. Defining the fields locally avoids
// marshaling upstream KubeletConfiguration's non-omitted zero-valued fields
// (which would override kubelet defaults) and avoids maintaining a full forked
// copy of k8s.io/kubelet/config/v1beta1.
type kubeletConfiguration struct {
	metav1.TypeMeta `json:",inline"`

	Authentication           kubeletAuthentication `json:"authentication,omitempty"`
	Authorization            kubeletAuthorization  `json:"authorization,omitempty"`
	CgroupDriver             string                `json:"cgroupDriver,omitempty"`
	ClusterDNS               []string              `json:"clusterDNS,omitempty"`
	ClusterDomain            string                `json:"clusterDomain,omitempty"`
	ContainerRuntimeEndpoint string                `json:"containerRuntimeEndpoint,omitempty"`
	RegisterWithTaints       []corev1.Taint        `json:"registerWithTaints,omitempty"`
	RotateCertificates       bool                  `json:"rotateCertificates,omitempty"`
	ServerTLSBootstrap       bool                  `json:"serverTLSBootstrap,omitempty"`
	SerializeImagePulls      *bool                 `json:"serializeImagePulls,omitempty"`
	MaxParallelImagePulls    *int32                `json:"maxParallelImagePulls,omitempty"`
	TLSCipherSuites          []string              `json:"tlsCipherSuites,omitempty"`
	PodPidsLimit             *int64                `json:"podPidsLimit,omitempty"`
	SeccompDefault           *bool                 `json:"seccompDefault,omitempty"`
	KubeReserved             map[string]string     `json:"kubeReserved,omitempty"`
	SystemReserved           map[string]string     `json:"systemReserved,omitempty"`
	FeatureGates             map[string]bool       `json:"featureGates,omitempty"`
}

// KubeletConfigInput holds inputs for rendering NVKE's baseline KubeletConfiguration.
type KubeletConfigInput struct {
	KubernetesVersion string
	CertificatesDir   string
	ClusterDomain     string
	ClusterDNS        []string
	CRISocket         string
}

// RenderKubeletConfiguration marshals NVKE's worker baseline KubeletConfiguration.
func RenderKubeletConfiguration(in KubeletConfigInput) ([]byte, error) {
	if len(in.ClusterDNS) == 0 {
		return nil, fmt.Errorf("clusterDNS must not be empty")
	}
	if in.ClusterDomain == "" {
		return nil, fmt.Errorf("clusterDomain must not be empty")
	}

	cfg := kubeletConfiguration{
		TypeMeta: metav1.TypeMeta{
			APIVersion: kubeletAPIVersion,
			Kind:       "KubeletConfiguration",
		},
		Authentication: kubeletAuthentication{
			Anonymous: kubeletAnonymousAuthentication{Enabled: ptr.To(false)},
			Webhook:   kubeletWebhookAuthentication{Enabled: ptr.To(true)},
			X509: kubeletX509Authentication{
				ClientCAFile: path.Join(in.CertificatesDir, "ca.crt"),
			},
		},
		Authorization: kubeletAuthorization{
			Mode: "Webhook",
		},
		CgroupDriver:             "systemd",
		ClusterDNS:               in.ClusterDNS,
		ClusterDomain:            in.ClusterDomain,
		ContainerRuntimeEndpoint: in.CRISocket,
		RegisterWithTaints:       []corev1.Taint{clusterv1.NodeUninitializedTaint},
		RotateCertificates:       true,
		ServerTLSBootstrap:       true,
		SerializeImagePulls:      ptr.To(false),
		MaxParallelImagePulls:    ptr.To(defaultMaxParallelImagePulls),
		TLSCipherSuites: []string{
			"TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
			"TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
			"TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
			"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
			"TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305",
			"TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305",
		},
		PodPidsLimit:   ptr.To(defaultPodPidsLimit),
		SeccompDefault: ptr.To(true),
		KubeReserved: map[string]string{
			"cpu":               "1000m",
			"memory":            defaultKubeReservedMemory,
			"ephemeral-storage": "1Gi",
		},
		SystemReserved: map[string]string{
			"memory": defaultSystemReservedMemory,
		},
		FeatureGates: kubeletFeatureGates(in.KubernetesVersion),
	}

	return yaml.Marshal(cfg)
}

// KubeletDropInInput holds inputs for rendering the kubelet systemd drop-in
// (/etc/systemd/system/kubelet.service.d/20-nvke-bootstrap.conf).
type KubeletDropInInput struct {
	BootstrapKubeconfigPath string
	KubeletKubeconfigPath   string
	KubeletConfigPath       string
	KubeletDropInDir        string
	NodeName                string
	KubeletExtraArgs        []bootstrapv1alpha1.Arg
}

// RenderKubeletSystemdDropIn formats a self-contained systemd drop-in for
// kubelet.service so worker bootstrap does not depend on 10-kubeadm.conf.
func RenderKubeletSystemdDropIn(in KubeletDropInInput) string {
	var (
		hasBootstrapKubeconfig bool
		hasKubeconfig          bool
		hasConfig              bool
		hasConfigDir           bool
		hasHostnameOverride    bool
	)
	for _, a := range in.KubeletExtraArgs {
		switch a.Name {
		case "bootstrap-kubeconfig":
			hasBootstrapKubeconfig = true
		case "kubeconfig":
			hasKubeconfig = true
		case "config":
			hasConfig = true
		case "config-dir":
			hasConfigDir = true
		case "hostname-override":
			hasHostnameOverride = true
		}
	}

	var kubeconfigArgs []string
	if !hasBootstrapKubeconfig && in.BootstrapKubeconfigPath != "" {
		kubeconfigArgs = append(kubeconfigArgs, formatKubeletFlag("bootstrap-kubeconfig", in.BootstrapKubeconfigPath))
	}
	if !hasKubeconfig && in.KubeletKubeconfigPath != "" {
		kubeconfigArgs = append(kubeconfigArgs, formatKubeletFlag("kubeconfig", in.KubeletKubeconfigPath))
	}

	var configArgs []string
	if !hasConfig && in.KubeletConfigPath != "" {
		configArgs = append(configArgs, formatKubeletFlag("config", in.KubeletConfigPath))
	}

	var nvkeArgs []string
	if !hasConfigDir && in.KubeletDropInDir != "" {
		nvkeArgs = append(nvkeArgs, formatKubeletFlag("config-dir", in.KubeletDropInDir))
	}
	if !hasHostnameOverride && in.NodeName != "" {
		nvkeArgs = append(nvkeArgs, formatKubeletFlag("hostname-override", in.NodeName))
	}
	for _, a := range in.KubeletExtraArgs {
		if a.Name == "" {
			continue
		}
		nvkeArgs = append(nvkeArgs, formatKubeletFlag(a.Name, ptr.Deref(a.Value, "")))
	}

	var b strings.Builder
	b.WriteString("[Service]\n")
	fmt.Fprintf(&b, "Environment=\"KUBELET_KUBECONFIG_ARGS=%s\"\n", escapeSystemdDoubleQuoted(strings.Join(kubeconfigArgs, " ")))
	fmt.Fprintf(&b, "Environment=\"KUBELET_CONFIG_ARGS=%s\"\n", escapeSystemdDoubleQuoted(strings.Join(configArgs, " ")))
	fmt.Fprintf(&b, "Environment=\"KUBELET_NVKE_ARGS=%s\"\n", escapeSystemdDoubleQuoted(strings.Join(nvkeArgs, " ")))
	b.WriteString("EnvironmentFile=-/etc/default/kubelet\n")
	b.WriteString("ExecStart=\n")
	b.WriteString("ExecStart=/usr/bin/kubelet $KUBELET_KUBECONFIG_ARGS $KUBELET_CONFIG_ARGS $KUBELET_NVKE_ARGS $KUBELET_EXTRA_ARGS\n")
	return b.String()
}

const bootstrapScriptVarsSentinel = "# __NVKE_BOOTSTRAP_VARS__"

//go:embed bootstrap-worker.sh
var bootstrapWorkerScript string

// BootstrapScriptInput holds inputs for rendering the worker join script.
type BootstrapScriptInput struct {
	CACertPath                 string
	BootstrapKubeconfigPath    string
	KubeletKubeconfigPath      string
	KubeletConfigPath          string
	KubeletDropInDir           string
	CRISocket                  string
	TLSBootstrapSeconds        int32
	CleanupBootstrapKubeconfig bool
}

// RenderBootstrapScript renders the worker bootstrap shell script executed by cloud-init.
func RenderBootstrapScript(in BootstrapScriptInput) (string, error) {
	if !strings.Contains(bootstrapWorkerScript, bootstrapScriptVarsSentinel) {
		return "", fmt.Errorf("embedded bootstrap-worker.sh missing %q sentinel", bootstrapScriptVarsSentinel)
	}

	vars := []string{
		"CA_CERT_PATH=" + shellSingleQuote(in.CACertPath),
		"BOOTSTRAP_KUBECONFIG=" + shellSingleQuote(in.BootstrapKubeconfigPath),
		"KUBELET_KUBECONFIG=" + shellSingleQuote(in.KubeletKubeconfigPath),
		"KUBELET_CONFIG=" + shellSingleQuote(in.KubeletConfigPath),
		"KUBELET_DROPIN_DIR=" + shellSingleQuote(in.KubeletDropInDir),
		"CRI_SOCKET_PATH=" + shellSingleQuote(unixSocketPath(in.CRISocket)),
		"TLS_BOOTSTRAP_TIMEOUT=" + strconv.Itoa(int(in.TLSBootstrapSeconds)),
		"CLEANUP_BOOTSTRAP_KUBECONFIG=" + strconv.FormatBool(in.CleanupBootstrapKubeconfig),
	}

	return strings.Replace(bootstrapWorkerScript, bootstrapScriptVarsSentinel, strings.Join(vars, "\n"), 1), nil
}

func kubeletFeatureGates(kubernetesVersion string) map[string]bool {
	parsed, err := version.ParseGeneric(kubernetesVersion)
	if err != nil {
		return nil
	}
	if parsed.LessThan(version.MustParseGeneric("1.36.0")) {
		return map[string]bool{imageVolumeFeatureGate: true}
	}
	return nil
}

func formatKubeletFlag(name, value string) string {
	token := "--" + name
	if value != "" {
		token += "=" + value
	}
	if strings.ContainsAny(token, " \t'\"\\") {
		return "'" + strings.ReplaceAll(token, "'", `'\''`) + "'"
	}
	return token
}

func escapeSystemdDoubleQuoted(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return s
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func unixSocketPath(endpoint string) string {
	if endpoint == "" {
		return ""
	}
	if strings.HasPrefix(endpoint, "unix://") {
		return strings.TrimPrefix(endpoint, "unix://")
	}
	if strings.HasPrefix(endpoint, "/") {
		return endpoint
	}
	return ""
}
