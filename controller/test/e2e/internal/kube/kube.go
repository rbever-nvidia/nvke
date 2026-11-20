// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package kube contains helpers to interact with the kube-api server of
// NVKE clusters.
package kube

import (
	"fmt"
	"strings"

	nicov1 "github.com/dsx-ai-factory/cluster-api-provider-nico/api/v1alpha1"
	spirev1alpha1 "github.com/spiffe/spire-controller-manager/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	kubeadmv1 "sigs.k8s.io/cluster-api/api/bootstrap/kubeadm/v1beta2"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// RESTConfig builds a *rest.Config for the management cluster. If kubeconfig or
// context are set they pin the explicit path / current-context; otherwise the
// default loading rules apply (honoring KUBECONFIG and ~/.kube/config).
func RESTConfig(kubeconfig, context string) (*rest.Config, error) {
	clientConfig := clientConfig(kubeconfig, context)
	restConfig, err := clientConfig.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("building REST config: %w", err)
	}
	return restConfig, nil
}

// RESTConfigWithInClusterFallback builds a management-cluster REST config and,
// when no kubeconfig or context was explicitly selected, falls back to the
// pod's in-cluster configuration.
func RESTConfigWithInClusterFallback(kubeconfig, context string) (*rest.Config, error) {
	restConfig, kubeconfigErr := RESTConfig(kubeconfig, context)
	if kubeconfigErr == nil {
		return restConfig, nil
	}
	if kubeconfig != "" || context != "" {
		return nil, fmt.Errorf("load Kubernetes configuration: %w", kubeconfigErr)
	}

	restConfig, inClusterErr := rest.InClusterConfig()
	if inClusterErr == nil {
		return restConfig, nil
	}

	return nil, fmt.Errorf("load Kubernetes configuration from kubeconfig/default rules: %w; in-cluster configuration also failed: %w", kubeconfigErr, inClusterErr)
}

// RuntimeClient builds a controller-runtime client for the management cluster.
func RuntimeClient(restConfig *rest.Config) (client.Client, error) {
	scheme := runtime.NewScheme()
	for name, addToScheme := range map[string]func(*runtime.Scheme) error{
		"apps/v1":                                  appsv1.AddToScheme,
		"bootstrap.cluster.x-k8s.io/v1beta2":       kubeadmv1.AddToScheme,
		"certificates.k8s.io/v1":                   certificatesv1.AddToScheme,
		"cluster.x-k8s.io/v1beta2":                 clusterv1.AddToScheme,
		"core/v1":                                  corev1.AddToScheme,
		"infrastructure.cluster.x-k8s.io/v1alpha1": nicov1.AddToScheme,
		"rbac.authorization.k8s.io/v1":             rbacv1.AddToScheme,
		"spire.spiffe.io/v1alpha1":                 spirev1alpha1.AddToScheme,
	} {
		if err := addToScheme(scheme); err != nil {
			return nil, fmt.Errorf("registering %s management scheme: %w", name, err)
		}
	}
	c, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("building controller-runtime client: %w", err)
	}
	return c, nil
}

// TrustDomain derives the SPIRE trust domain from the active kube context name.
// The final "kind-X" segment maps to "X.nvke.local" so remote-sync contexts
// such as "kind-controller-capi" or "colossus-kind-controller-capi" resolve to "controller-capi.nvke.local".
func TrustDomain(kubeconfig, context string) (string, error) {
	raw, err := clientConfig(kubeconfig, context).RawConfig()
	if err != nil {
		return "", fmt.Errorf("loading kube config: %w", err)
	}
	ctx := context
	if ctx == "" {
		ctx = raw.CurrentContext
	}
	kindIndex := strings.LastIndex(ctx, "kind-")
	if kindIndex == -1 {
		return "", fmt.Errorf("context %q is not a kind context; expected name to contain kind-", ctx)
	}
	return ctx[kindIndex+len("kind-"):] + ".nvke.local", nil
}

// clientConfig resolves the file and the context independently; either can be
// set without the other.
//
// ExplicitPath is set on the default rules rather than replacing them. A bare
// ClientConfigLoadingRules has an empty Precedence and loads no file, so naming
// a context without also naming a file fails with `context "X" does not exist`
// against a kubeconfig that contains it.
func clientConfig(kubeconfig, context string) clientcmd.ClientConfig {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig != "" {
		rules.ExplicitPath = kubeconfig
	}
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		rules,
		&clientcmd.ConfigOverrides{CurrentContext: context},
	)
}
