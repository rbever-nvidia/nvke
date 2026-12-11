// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	bootstrapv1alpha1 "github.com/dsx-ai-factory/nvke/bootstrap/api/v1alpha1"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/cloudinit"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/config"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/identity"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/join"
)

const (
	requeueWaitInterval    = 10 * time.Second
	fieldManagerNVKEConfig = "nvkeconfig-controller"
	capiSentinelCommand    = "mkdir -p /run/cluster-api && echo success > /run/cluster-api/bootstrap-success.complete"
)

// +kubebuilder:rbac:groups=bootstrap.cluster.x-k8s.io,resources=nvkeconfigs;nvkeconfigs/status;nvkeconfigs/finalizers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=clusters;clusters/status;machines;machines/status,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update;patch;delete

// NVKEConfigReconciler reconciles NVKEConfig objects into worker cloud-init
// bootstrap Secrets per the Cluster API v1beta2 bootstrap contract.
type NVKEConfigReconciler struct {
	Client              client.Client
	Config              config.Config
	TrustBundleProvider identity.TrustBundleProvider
	Logger              *slog.Logger
}

// SetupWithManager registers the reconciler and watches for Machine and Cluster changes.
func (r *NVKEConfigReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&bootstrapv1alpha1.NVKEConfig{}).
		Watches(
			&clusterv1.Machine{},
			handler.EnqueueRequestsFromMapFunc(r.machineToNVKEConfig),
		).
		Watches(
			&clusterv1.Cluster{},
			handler.EnqueueRequestsFromMapFunc(r.clusterToNVKEConfigs),
		).
		Named("nvkeconfig").
		Complete(r)
}

// Reconcile renders worker cloud-init bootstrap data for an NVKEConfig.
func (r *NVKEConfigReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, retErr error) {
	logger := r.Logger.With("namespace", req.Namespace, "nvkeConfig", req.Name)

	cfg := &bootstrapv1alpha1.NVKEConfig{}
	if err := r.Client.Get(ctx, req.NamespacedName, cfg); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("getting NVKEConfig: %w", err)
	}

	machine, err := getOwningMachine(ctx, r.Client, cfg)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if machine == nil {
		logger.Debug("Waiting for owning Machine reference on NVKEConfig")
		return ctrl.Result{}, nil
	}

	cluster := &clusterv1.Cluster{}
	if err := r.Client.Get(ctx, types.NamespacedName{Namespace: machine.Namespace, Name: machine.Spec.ClusterName}, cluster); err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("Waiting for Cluster to exist", "cluster", machine.Spec.ClusterName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("getting Cluster %s/%s: %w", machine.Namespace, machine.Spec.ClusterName, err)
	}

	original := cfg.DeepCopy()
	defer func() {
		cfg.Status.ObservedGeneration = cfg.Generation
		summarizeReadyCondition(cfg)
		if !apiequality.Semantic.DeepEqual(original.Status, cfg.Status) {
			if patchErr := r.Client.Status().Patch(ctx, cfg, client.MergeFrom(original)); patchErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("patching NVKEConfig status: %w", patchErr))
			}
		}
	}()

	if isPaused(cluster, cfg) {
		setCondition(cfg, bootstrapv1alpha1.PausedCondition, metav1.ConditionTrue, bootstrapv1alpha1.PausedReason, "Reconciliation is paused")
		return ctrl.Result{}, nil
	}
	setCondition(cfg, bootstrapv1alpha1.PausedCondition, metav1.ConditionFalse, bootstrapv1alpha1.NotPausedReason, "")

	if isControlPlaneMachine(machine) {
		setCondition(
			cfg,
			bootstrapv1alpha1.DataSecretAvailableCondition,
			metav1.ConditionFalse,
			bootstrapv1alpha1.ControlPlaneNotSupportedReason,
			"NVKEConfig only supports worker Machines",
		)
		return ctrl.Result{}, nil
	}

	if ptr.Deref(cfg.Status.Initialization.DataSecretCreated, false) && cfg.Status.DataSecretName != "" {
		existing := &corev1.Secret{}
		err := r.Client.Get(ctx, types.NamespacedName{Namespace: cfg.Namespace, Name: cfg.Status.DataSecretName}, existing)
		if err == nil {
			return ctrl.Result{}, nil
		}
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("checking existing bootstrap secret %s: %w", cfg.Status.DataSecretName, err)
		}
	}

	if !cluster.Spec.ControlPlaneEndpoint.IsValid() {
		setCondition(
			cfg,
			bootstrapv1alpha1.DataSecretAvailableCondition,
			metav1.ConditionFalse,
			bootstrapv1alpha1.WaitingForControlPlaneEndpoint,
			"Waiting for Cluster.spec.controlPlaneEndpoint",
		)
		return ctrl.Result{RequeueAfter: requeueWaitInterval}, nil
	}

	caCertPEM, err := r.getClusterCA(ctx, cluster)
	if err != nil {
		if errors.Is(err, errClusterCANotReady) {
			setCondition(
				cfg,
				bootstrapv1alpha1.CertificatesAvailableCondition,
				metav1.ConditionFalse,
				bootstrapv1alpha1.WaitingForClusterCAReason,
				err.Error(),
			)
			return ctrl.Result{RequeueAfter: requeueWaitInterval}, nil
		}
		setCondition(
			cfg,
			bootstrapv1alpha1.CertificatesAvailableCondition,
			metav1.ConditionFalse,
			bootstrapv1alpha1.CertificatesFailedReason,
			err.Error(),
		)
		return ctrl.Result{}, err
	}
	setCondition(
		cfg,
		bootstrapv1alpha1.CertificatesAvailableCondition,
		metav1.ConditionTrue,
		bootstrapv1alpha1.CertificatesAvailableReason,
		"",
	)

	bootstrapCred, err := identity.Resolve(ctx, identity.ResolveInput{
		Client:               r.Client,
		Config:               r.Config,
		TrustBundleProvider:  r.TrustBundleProvider,
		NVKEConfig:           cfg,
		ClusterName:          cluster.Name,
		MachineName:          machine.Name,
		ControlPlaneEndpoint: cluster.Spec.ControlPlaneEndpoint.String(),
		CACertPEM:            caCertPEM,
	})
	if err != nil {
		var waitErr *identity.WaitingError
		if errors.As(err, &waitErr) {
			setCondition(cfg, bootstrapv1alpha1.DataSecretAvailableCondition, metav1.ConditionFalse, waitErr.Reason, waitErr.Message)
			return ctrl.Result{RequeueAfter: requeueWaitInterval}, nil
		}
		setCondition(cfg, bootstrapv1alpha1.DataSecretAvailableCondition, metav1.ConditionFalse, bootstrapv1alpha1.InvalidConfigurationReason, err.Error())
		return ctrl.Result{}, err
	}

	userData, err := r.renderWorkerUserData(ctx, cfg, machine, cluster, caCertPEM, bootstrapCred)
	if err != nil {
		var invalidErr *invalidConfigError
		if errors.As(err, &invalidErr) {
			setCondition(cfg, bootstrapv1alpha1.DataSecretAvailableCondition, metav1.ConditionFalse, bootstrapv1alpha1.InvalidConfigurationReason, invalidErr.Error())
			return ctrl.Result{}, nil
		}
		setCondition(cfg, bootstrapv1alpha1.DataSecretAvailableCondition, metav1.ConditionFalse, bootstrapv1alpha1.DataSecretGenerationFailedReason, err.Error())
		return ctrl.Result{}, err
	}

	if err := r.applyBootstrapDataSecret(ctx, cfg, cluster, userData); err != nil {
		setCondition(cfg, bootstrapv1alpha1.DataSecretAvailableCondition, metav1.ConditionFalse, bootstrapv1alpha1.DataSecretGenerationFailedReason, err.Error())
		return ctrl.Result{}, err
	}

	cfg.Status.DataSecretName = cfg.Name
	cfg.Status.Initialization.DataSecretCreated = ptr.To(true)
	setCondition(
		cfg,
		bootstrapv1alpha1.DataSecretAvailableCondition,
		metav1.ConditionTrue,
		bootstrapv1alpha1.DataSecretAvailableReason,
		"",
	)

	logger.Info("Applied worker bootstrap data secret", "secret", cfg.Status.DataSecretName, "cluster", cluster.Name, "machine", machine.Name)
	return ctrl.Result{}, nil
}

var errClusterCANotReady = errors.New("cluster CA secret not ready")

type invalidConfigError struct {
	err error
}

func (e *invalidConfigError) Error() string { return e.err.Error() }
func (e *invalidConfigError) Unwrap() error { return e.err }

func (r *NVKEConfigReconciler) renderWorkerUserData(
	ctx context.Context,
	cfg *bootstrapv1alpha1.NVKEConfig,
	machine *clusterv1.Machine,
	cluster *clusterv1.Cluster,
	caCertPEM []byte,
	bootstrapCred identity.BootstrapCredential,
) ([]byte, error) {
	operatorFiles, err := r.resolveFiles(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("resolving spec.files: %w", err)
	}

	users, err := r.resolveUsers(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("resolving spec.users: %w", err)
	}

	dnsDomain := cluster.Spec.ClusterNetwork.ServiceDomain
	if dnsDomain == "" {
		dnsDomain = r.Config.DefaultDNSDomain
	}
	clusterDNS := r.Config.ClusterDNSOverride
	if len(clusterDNS) == 0 {
		clusterDNS, err = join.DeriveClusterDNS(cluster.Spec.ClusterNetwork.Services.CIDRBlocks)
		if err != nil {
			return nil, &invalidConfigError{err: err}
		}
	}

	criSocket := cfg.Spec.NodeRegistration.CRISocket
	if criSocket == "" {
		criSocket = r.Config.DefaultCRISocket
	}

	kubeletConfigYAML, err := join.RenderKubeletConfiguration(join.KubeletConfigInput{
		KubernetesVersion: machine.Spec.Version,
		CertificatesDir:   r.Config.CertificatesDir,
		ClusterDomain:     dnsDomain,
		ClusterDNS:        clusterDNS,
		CRISocket:         criSocket,
	})
	if err != nil {
		return nil, fmt.Errorf("rendering KubeletConfiguration: %w", err)
	}

	kubeletSystemdDropIn := join.RenderKubeletSystemdDropIn(join.KubeletDropInInput{
		BootstrapKubeconfigPath: bootstrapCred.KubeconfigPath,
		KubeletKubeconfigPath:   config.DefaultKubeletKubeconfigPath,
		KubeletConfigPath:       config.DefaultKubeletConfigPath,
		KubeletDropInDir:        r.Config.KubeletDropInDir,
		NodeName:                cfg.Spec.NodeRegistration.Name,
		KubeletExtraArgs:        cfg.Spec.NodeRegistration.KubeletExtraArgs,
	})

	tlsBootstrapSeconds := ptr.Deref(cfg.Spec.Timeouts.TLSBootstrapSeconds, config.DefaultTLSBootstrapSeconds)
	caCertPath := path.Join(r.Config.CertificatesDir, "ca.crt")

	bootstrapScript, err := join.RenderBootstrapScript(join.BootstrapScriptInput{
		CACertPath:                 caCertPath,
		BootstrapKubeconfigPath:    bootstrapCred.KubeconfigPath,
		KubeletKubeconfigPath:      config.DefaultKubeletKubeconfigPath,
		KubeletConfigPath:          config.DefaultKubeletConfigPath,
		KubeletDropInDir:           r.Config.KubeletDropInDir,
		CRISocket:                  criSocket,
		TLSBootstrapSeconds:        tlsBootstrapSeconds,
		CleanupBootstrapKubeconfig: bootstrapCred.CleanupKubeconfig,
	})
	if err != nil {
		return nil, fmt.Errorf("rendering worker bootstrap script: %w", err)
	}

	writeFiles := slices.Concat(
		bootstrapCred.Files,
		[]bootstrapv1alpha1.File{
			{
				Path:        caCertPath,
				Owner:       "root:root",
				Permissions: "0644",
				Content:     string(caCertPEM),
			},
			{
				Path:        config.DefaultKubeletConfigPath,
				Owner:       "root:root",
				Permissions: "0640",
				Content:     string(kubeletConfigYAML),
			},
			{
				Path:        config.DefaultKubeletSystemdDropInPath,
				Owner:       "root:root",
				Permissions: "0600",
				Content:     kubeletSystemdDropIn,
			},
			{
				Path:        config.DefaultBootstrapScriptPath,
				Owner:       "root:root",
				Permissions: "0750",
				Content:     bootstrapScript,
			},
		},
		operatorFiles,
	)

	runCommands := slices.Concat(
		[]string{"mkdir -p " + r.Config.KubeletDropInDir},
		cfg.Spec.PreBootstrapCommands,
		bootstrapCred.PreJoinCommands,
		[]string{r.Config.JoinCommand + " && " + capiSentinelCommand},
		cfg.Spec.PostBootstrapCommands,
	)

	userData, err := cloudinit.Render(cloudinit.Input{
		ClusterName:  cluster.Name,
		MachineName:  machine.Name,
		WriteFiles:   writeFiles,
		BootCommands: cfg.Spec.BootCommands,
		RunCommands:  runCommands,
		Users:        users,
		NTP:          cfg.Spec.NTP,
		DiskSetup:    cfg.Spec.DiskSetup,
		Mounts:       cfg.Spec.Mounts,
	})
	if err != nil {
		return nil, fmt.Errorf("rendering worker cloud-init: %w", err)
	}
	return userData, nil
}

func (r *NVKEConfigReconciler) getClusterCA(ctx context.Context, cluster *clusterv1.Cluster) ([]byte, error) {
	secretName := cluster.Name + "-ca"
	s := &corev1.Secret{}
	if err := r.Client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: secretName}, s); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("%w: Secret %s/%s not found", errClusterCANotReady, cluster.Namespace, secretName)
		}
		return nil, fmt.Errorf("getting cluster CA Secret %s/%s: %w", cluster.Namespace, secretName, err)
	}
	caCert := s.Data["tls.crt"]
	if len(caCert) == 0 {
		return nil, fmt.Errorf("%w: Secret %s/%s has empty tls.crt", errClusterCANotReady, cluster.Namespace, secretName)
	}
	return caCert, nil
}

func (r *NVKEConfigReconciler) resolveFiles(ctx context.Context, cfg *bootstrapv1alpha1.NVKEConfig) ([]bootstrapv1alpha1.File, error) {
	out := make([]bootstrapv1alpha1.File, 0, len(cfg.Spec.Files))
	for _, f := range cfg.Spec.Files {
		if f.ContentFrom.IsDefined() {
			data, err := r.readSecretKey(ctx, cfg.Namespace, f.ContentFrom.Secret.Name, f.ContentFrom.Secret.Key)
			if err != nil {
				return nil, fmt.Errorf("resolving file %q: %w", f.Path, err)
			}
			f.Content = string(data)
			f.ContentFrom = bootstrapv1alpha1.FileSource{}
		}
		out = append(out, f)
	}
	return out, nil
}

func (r *NVKEConfigReconciler) resolveUsers(ctx context.Context, cfg *bootstrapv1alpha1.NVKEConfig) ([]bootstrapv1alpha1.User, error) {
	out := make([]bootstrapv1alpha1.User, 0, len(cfg.Spec.Users))
	for _, u := range cfg.Spec.Users {
		if u.PasswdFrom.IsDefined() {
			data, err := r.readSecretKey(ctx, cfg.Namespace, u.PasswdFrom.Secret.Name, u.PasswdFrom.Secret.Key)
			if err != nil {
				return nil, fmt.Errorf("resolving password for user %q: %w", u.Name, err)
			}
			u.Passwd = string(data)
			u.PasswdFrom = bootstrapv1alpha1.PasswdSource{}
		}
		out = append(out, u)
	}
	return out, nil
}

func (r *NVKEConfigReconciler) readSecretKey(ctx context.Context, namespace, name, key string) ([]byte, error) {
	s := &corev1.Secret{}
	if err := r.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, s); err != nil {
		return nil, err
	}
	data, ok := s.Data[key]
	if !ok {
		return nil, fmt.Errorf("secret %s/%s missing key %q", namespace, name, key)
	}
	return data, nil
}

func (r *NVKEConfigReconciler) applyBootstrapDataSecret(
	ctx context.Context,
	cfg *bootstrapv1alpha1.NVKEConfig,
	cluster *clusterv1.Cluster,
	data []byte,
) error {
	secret := &corev1.Secret{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "v1",
			Kind:       "Secret",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      cfg.Name,
			Namespace: cfg.Namespace,
			Labels: map[string]string{
				clusterv1.ClusterNameLabel: cluster.Name,
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: bootstrapv1alpha1.GroupVersion.String(),
					Kind:       "NVKEConfig",
					Name:       cfg.Name,
					UID:        cfg.UID,
					Controller: ptr.To(true),
				},
			},
		},
		Type: clusterv1.ClusterSecretType,
		Data: map[string][]byte{
			"value":  data,
			"format": []byte(bootstrapv1alpha1.CloudConfigFormat),
		},
	}

	if err := r.Client.Patch(
		ctx,
		secret,
		client.Apply,
		client.FieldOwner(fieldManagerNVKEConfig),
		client.ForceOwnership,
	); err != nil {
		return fmt.Errorf("applying bootstrap data Secret %s/%s: %w", cfg.Namespace, cfg.Name, err)
	}
	return nil
}

func (r *NVKEConfigReconciler) machineToNVKEConfig(_ context.Context, obj client.Object) []reconcile.Request {
	machine, ok := obj.(*clusterv1.Machine)
	if !ok {
		return nil
	}
	if !isNVKEConfigRef(machine.Spec.Bootstrap.ConfigRef) {
		return nil
	}
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{
			Namespace: machine.Namespace,
			Name:      machine.Spec.Bootstrap.ConfigRef.Name,
		},
	}}
}

func (r *NVKEConfigReconciler) clusterToNVKEConfigs(ctx context.Context, obj client.Object) []reconcile.Request {
	cluster, ok := obj.(*clusterv1.Cluster)
	if !ok {
		return nil
	}
	machineList := &clusterv1.MachineList{}
	if err := r.Client.List(ctx, machineList,
		client.InNamespace(cluster.Namespace),
		client.MatchingLabels{clusterv1.ClusterNameLabel: cluster.Name},
	); err != nil {
		return nil
	}

	var reqs []reconcile.Request
	for i := range machineList.Items {
		ref := machineList.Items[i].Spec.Bootstrap.ConfigRef
		if isNVKEConfigRef(ref) {
			reqs = append(reqs, reconcile.Request{
				NamespacedName: types.NamespacedName{
					Namespace: machineList.Items[i].Namespace,
					Name:      ref.Name,
				},
			})
		}
	}
	return reqs
}

func isPaused(cluster *clusterv1.Cluster, cfg *bootstrapv1alpha1.NVKEConfig) bool {
	if ptr.Deref(cluster.Spec.Paused, false) {
		return true
	}
	_, ok := cfg.Annotations[clusterv1.PausedAnnotation]
	return ok
}

func isControlPlaneMachine(machine *clusterv1.Machine) bool {
	_, ok := machine.Labels[clusterv1.MachineControlPlaneLabel]
	return ok
}

func setCondition(cfg *bootstrapv1alpha1.NVKEConfig, condType string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&cfg.Status.Conditions, metav1.Condition{
		Type:               condType,
		Status:             status,
		ObservedGeneration: cfg.Generation,
		Reason:             reason,
		Message:            message,
	})
}

func summarizeReadyCondition(cfg *bootstrapv1alpha1.NVKEConfig) {
	dataCond := meta.FindStatusCondition(cfg.Status.Conditions, bootstrapv1alpha1.DataSecretAvailableCondition)
	certCond := meta.FindStatusCondition(cfg.Status.Conditions, bootstrapv1alpha1.CertificatesAvailableCondition)

	if dataCond != nil && dataCond.Status == metav1.ConditionTrue &&
		certCond != nil && certCond.Status == metav1.ConditionTrue {
		setCondition(cfg, bootstrapv1alpha1.ReadyCondition, metav1.ConditionTrue, bootstrapv1alpha1.ReadyReason, "")
		return
	}

	if certCond != nil && certCond.Status == metav1.ConditionFalse {
		setCondition(cfg, bootstrapv1alpha1.ReadyCondition, metav1.ConditionFalse, certCond.Reason, certCond.Message)
		return
	}
	if dataCond != nil && dataCond.Status == metav1.ConditionFalse {
		setCondition(cfg, bootstrapv1alpha1.ReadyCondition, metav1.ConditionFalse, dataCond.Reason, dataCond.Message)
		return
	}
	setCondition(cfg, bootstrapv1alpha1.ReadyCondition, metav1.ConditionFalse, bootstrapv1alpha1.NotReadyReason, "Waiting for bootstrap data")
}
