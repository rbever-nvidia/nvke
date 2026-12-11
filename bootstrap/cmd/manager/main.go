// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Command manager runs the NVKE Cluster API bootstrap provider (CABPNVKE).
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"

	nicov1 "github.com/dsx-ai-factory/cluster-api-provider-nico/api/v1alpha1"
	"github.com/go-logr/logr"
	spirev1alpha1 "github.com/spiffe/spire-controller-manager/api/v1alpha1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	bootstrapv1alpha1 "github.com/dsx-ai-factory/nvke/bootstrap/api/v1alpha1"
	"github.com/dsx-ai-factory/nvke/bootstrap/controllers"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/config"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/identity"
)

var version = "dev"

func main() {
	var metricsAddress string
	var probeAddress string
	var watchNamespace string
	var leaderElection bool
	var showVersion bool

	cfg := config.Default()

	flag.StringVar(&metricsAddress, "metrics-bind-address", ":8080", "Address for the metrics endpoint.")
	flag.StringVar(&probeAddress, "health-probe-bind-address", ":8081", "Address for health probes.")
	flag.StringVar(&watchNamespace, "namespace", "", "Namespace to watch (empty watches all namespaces).")
	flag.BoolVar(&leaderElection, "leader-elect", false, "Enable leader election.")
	flag.BoolVar(&showVersion, "version", false, "Print the version and exit.")
	cfg.BindFlags(flag.CommandLine)
	flag.Parse()
	cfg.Finalize()

	if showVersion {
		if _, err := fmt.Fprintf(os.Stdout, "nvke-bootstrap-manager %s\n", version); err != nil {
			os.Exit(1)
		}
		return
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctrllog.SetLogger(logr.FromSlogHandler(logger.Handler()))

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(clusterv1.AddToScheme(scheme))
	utilruntime.Must(bootstrapv1alpha1.AddToScheme(scheme))
	utilruntime.Must(nicov1.AddToScheme(scheme))
	utilruntime.Must(spirev1alpha1.AddToScheme(scheme))

	opts := ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddress},
		HealthProbeBindAddress: probeAddress,
		LeaderElection:         leaderElection,
		LeaderElectionID:       "nvke.bootstrap.cluster.x-k8s.io",
	}
	if watchNamespace != "" {
		opts.Cache = cache.Options{
			DefaultNamespaces: map[string]cache.Config{
				watchNamespace: {},
			},
		}
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), opts)
	exitOnError(logger, err, "create manager")

	trustBundleProvider := &identity.DefaultTrustBundleProvider{
		EndpointSocket: cfg.SpireEndpointSocket,
		BundleFile:     cfg.SpireTrustBundleFile,
	}

	reconciler := &controllers.NVKEConfigReconciler{
		Client:              mgr.GetClient(),
		Config:              cfg,
		TrustBundleProvider: trustBundleProvider,
		Logger:              logger.With("controller", "nvkeconfig"),
	}
	exitOnError(logger, reconciler.SetupWithManager(mgr), "register nvkeconfig controller")

	exitOnError(logger, mgr.AddHealthzCheck("healthz", healthz.Ping), "register health check")
	exitOnError(logger, mgr.AddReadyzCheck("readyz", healthz.Ping), "register readiness check")

	logger.Info("Starting NVKE bootstrap controller manager", "version", version)
	exitOnError(logger, mgr.Start(ctrl.SetupSignalHandler()), "run manager")
}

func exitOnError(logger *slog.Logger, err error, action string) {
	if err == nil {
		return
	}
	logger.Error("NVKE bootstrap controller manager failed", "action", action, "error", err)
	os.Exit(1)
}
