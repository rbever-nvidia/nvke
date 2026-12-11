// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	nicov1 "github.com/dsx-ai-factory/cluster-api-provider-nico/api/v1alpha1"
	spirev1alpha1 "github.com/spiffe/spire-controller-manager/api/v1alpha1"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	bootstrapv1alpha1 "github.com/dsx-ai-factory/nvke/bootstrap/api/v1alpha1"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/config"
)

const (
	testTrustDomain = "example.org"
	testSpireClass  = "spire-mgmt-spire"
)

func TestSpireNicoTPMBootstrapIdentityControllerCreatesClusterStaticEntryAndPublishesIdentity(t *testing.T) {
	t.Parallel()

	machine := newMachineForSpireNicoTPMBootstrapIdentityTest()
	nvkeConfig := newNVKEConfigForSpireNicoTPMBootstrapIdentityTest(nil)
	nicoMachine := newNicoMachineForSpireNicoTPMBootstrapIdentityTest("hash-current")
	controller := newSpireNicoTPMBootstrapIdentityControllerForTest(t, machine, nvkeConfig, nicoMachine)

	_, err := controller.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(machine)})
	require.NoError(t, err)

	gotMachine := &clusterv1.Machine{}
	require.NoError(t, controller.Client.Get(t.Context(), client.ObjectKeyFromObject(machine), gotMachine))
	require.Equal(t, "spiffe://example.org/bootstrap/machine-uid", bootstrapIdentityAnnotationValue(gotMachine.Annotations))
	require.Contains(t, gotMachine.Finalizers, spireNicoTPMBootstrapIdentityFinalizer)
	assertBootstrapIdentityCondition(t, gotMachine, metav1.ConditionTrue, BootstrapIdentityResolvedReason)

	cse := &spirev1alpha1.ClusterStaticEntry{}
	require.NoError(t, controller.Client.Get(t.Context(), types.NamespacedName{Name: clusterStaticEntryName(machine.UID)}, cse))
	require.Equal(t, testSpireClass, cse.Spec.ClassName)
	require.Equal(t, "spiffe://example.org/spire/agent/tpm/hash-current", cse.Spec.ParentID)
	require.Equal(t, "spiffe://example.org/bootstrap/machine-uid", cse.Spec.SPIFFEID)
	require.Equal(t, []string{"unix:path:" + config.DefaultSpireExecPluginPath}, cse.Spec.Selectors)
	require.Equal(t, config.DefaultSpireJWTHint, cse.Spec.Hint)
	require.Equal(t, FieldManagerSpireNicoTPMBootstrapIdentity, cse.Labels[ManagedByLabel])
}

func TestSpireNicoTPMBootstrapIdentityControllerUsesNVKEConfigOverrides(t *testing.T) {
	t.Parallel()

	machine := newMachineForSpireNicoTPMBootstrapIdentityTest()
	nvkeConfig := newNVKEConfigForSpireNicoTPMBootstrapIdentityTest(func(s *bootstrapv1alpha1.SPIREBootstrapIdentity) {
		s.TrustDomain = "custom.example.org"
		s.ExecPluginPath = "/usr/local/bin/custom-exec-auth"
		s.JWT = &bootstrapv1alpha1.SPIREJWTConfig{Hint: "custom-hint"}
	})
	nicoMachine := newNicoMachineForSpireNicoTPMBootstrapIdentityTest("hash-current")
	controller := newSpireNicoTPMBootstrapIdentityControllerForTest(t, machine, nvkeConfig, nicoMachine)

	_, err := controller.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(machine)})
	require.NoError(t, err)

	gotMachine := &clusterv1.Machine{}
	require.NoError(t, controller.Client.Get(t.Context(), client.ObjectKeyFromObject(machine), gotMachine))
	require.Equal(t, "spiffe://custom.example.org/bootstrap/machine-uid", bootstrapIdentityAnnotationValue(gotMachine.Annotations))

	cse := &spirev1alpha1.ClusterStaticEntry{}
	require.NoError(t, controller.Client.Get(t.Context(), types.NamespacedName{Name: clusterStaticEntryName(machine.UID)}, cse))
	require.Equal(t, "spiffe://custom.example.org/spire/agent/tpm/hash-current", cse.Spec.ParentID)
	require.Equal(t, "spiffe://custom.example.org/bootstrap/machine-uid", cse.Spec.SPIFFEID)
	require.Equal(t, []string{"unix:path:/usr/local/bin/custom-exec-auth"}, cse.Spec.Selectors)
	require.Equal(t, "custom-hint", cse.Spec.Hint)
}

func TestSpireNicoTPMBootstrapIdentityControllerSkipsUnselectedMachines(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		identity bootstrapv1alpha1.BootstrapIdentity
	}{
		{
			name: "SPIRE JoinToken attestor",
			identity: bootstrapv1alpha1.BootstrapIdentity{
				Type: bootstrapv1alpha1.BootstrapIdentityTypeSPIRE,
				SPIRE: &bootstrapv1alpha1.SPIREBootstrapIdentity{
					NodeAttestor: &bootstrapv1alpha1.SPIRENodeAttestor{
						Type: bootstrapv1alpha1.SPIRENodeAttestorTypeJoinToken,
					},
				},
			},
		},
		{
			name: "DSXIMDS identity",
			identity: bootstrapv1alpha1.BootstrapIdentity{
				Type: bootstrapv1alpha1.BootstrapIdentityTypeDSXIMDS,
			},
		},
		{
			name: "External identity",
			identity: bootstrapv1alpha1.BootstrapIdentity{
				Type: bootstrapv1alpha1.BootstrapIdentityTypeExternal,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			machine := newMachineForSpireNicoTPMBootstrapIdentityTest()
			nvkeConfig := &bootstrapv1alpha1.NVKEConfig{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "nvke-config-a",
					Namespace:       "tenant-a",
					OwnerReferences: []metav1.OwnerReference{machineOwnerRefForSpireNicoTPMBootstrapIdentityTest()},
				},
				Spec: bootstrapv1alpha1.NVKEConfigSpec{
					BootstrapIdentity: test.identity,
				},
			}
			nicoMachine := newNicoMachineForSpireNicoTPMBootstrapIdentityTest("hash-current")
			controller := newSpireNicoTPMBootstrapIdentityControllerForTest(t, machine, nvkeConfig, nicoMachine)

			_, err := controller.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(machine)})
			require.NoError(t, err)

			gotMachine := &clusterv1.Machine{}
			require.NoError(t, controller.Client.Get(t.Context(), client.ObjectKeyFromObject(machine), gotMachine))
			require.False(t, hasBootstrapIdentityAnnotation(gotMachine.Annotations))
			require.NotContains(t, gotMachine.Finalizers, spireNicoTPMBootstrapIdentityFinalizer)

			err = controller.Client.Get(t.Context(), types.NamespacedName{Name: clusterStaticEntryName(machine.UID)}, &spirev1alpha1.ClusterStaticEntry{})
			require.True(t, apierrors.IsNotFound(err), "error: %v", err)
		})
	}
}

func TestSpireNicoTPMBootstrapIdentityControllerCleansUpOnDeletion(t *testing.T) {
	t.Parallel()

	machine := newMachineForSpireNicoTPMBootstrapIdentityTest()
	machine.Annotations[MachineBootstrapIdentityAnnotation] = "spiffe://example.org/bootstrap/machine-uid"
	machine.Finalizers = []string{spireNicoTPMBootstrapIdentityFinalizer}
	machine.DeletionTimestamp = &metav1.Time{Time: metav1.Now().Time}
	cse := newClusterStaticEntryForSpireNicoTPMBootstrapIdentityTest(machine)
	controller := newSpireNicoTPMBootstrapIdentityControllerForTest(t, machine, cse)

	_, err := controller.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(machine)})
	require.NoError(t, err)

	err = controller.Client.Get(t.Context(), types.NamespacedName{Name: clusterStaticEntryName(machine.UID)}, &spirev1alpha1.ClusterStaticEntry{})
	require.True(t, apierrors.IsNotFound(err), "error: %v", err)

	gotMachine := &clusterv1.Machine{}
	err = controller.Client.Get(t.Context(), client.ObjectKeyFromObject(machine), gotMachine)
	require.True(t, apierrors.IsNotFound(err), "error: %v", err)
}

func TestSpireNicoTPMBootstrapIdentityControllerCleansUpWhenNodeRefIsSet(t *testing.T) {
	t.Parallel()

	machine := newMachineForSpireNicoTPMBootstrapIdentityTest()
	machine.Annotations[MachineBootstrapIdentityAnnotation] = "spiffe://example.org/bootstrap/machine-uid"
	machine.Finalizers = []string{spireNicoTPMBootstrapIdentityFinalizer}
	machine.Status.NodeRef = clusterv1.MachineNodeReference{Name: "node-a"}
	nvkeConfig := newNVKEConfigForSpireNicoTPMBootstrapIdentityTest(nil)
	cse := newClusterStaticEntryForSpireNicoTPMBootstrapIdentityTest(machine)
	controller := newSpireNicoTPMBootstrapIdentityControllerForTest(t, machine, nvkeConfig, cse)

	_, err := controller.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(machine)})
	require.NoError(t, err)

	err = controller.Client.Get(t.Context(), types.NamespacedName{Name: clusterStaticEntryName(machine.UID)}, &spirev1alpha1.ClusterStaticEntry{})
	require.True(t, apierrors.IsNotFound(err), "error: %v", err)

	gotMachine := &clusterv1.Machine{}
	require.NoError(t, controller.Client.Get(t.Context(), client.ObjectKeyFromObject(machine), gotMachine))
	require.False(t, hasBootstrapIdentityAnnotation(gotMachine.Annotations))
	require.NotContains(t, gotMachine.Finalizers, spireNicoTPMBootstrapIdentityFinalizer)
}

func TestSpireNicoTPMBootstrapIdentityControllerSkipsCleanupForAnotherResolver(t *testing.T) {
	t.Parallel()

	machine := newMachineForSpireNicoTPMBootstrapIdentityTest()
	machine.Annotations[MachineBootstrapIdentityAnnotation] = "dsx-imds://bootstrap/machine-uid"
	machine.Status.NodeRef = clusterv1.MachineNodeReference{Name: "node-a"}
	nvkeConfig := newNVKEConfigForSpireNicoTPMBootstrapIdentityTest(nil)
	cse := newClusterStaticEntryForSpireNicoTPMBootstrapIdentityTest(machine)
	cse.Labels[ManagedByLabel] = "other-bootstrap-identity-controller"
	controller := newSpireNicoTPMBootstrapIdentityControllerForTest(t, machine, nvkeConfig, cse)

	_, err := controller.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(machine)})
	require.NoError(t, err)

	require.NoError(t, controller.Client.Get(t.Context(), types.NamespacedName{Name: clusterStaticEntryName(machine.UID)}, &spirev1alpha1.ClusterStaticEntry{}))
	gotMachine := &clusterv1.Machine{}
	require.NoError(t, controller.Client.Get(t.Context(), client.ObjectKeyFromObject(machine), gotMachine))
	require.Equal(t, "dsx-imds://bootstrap/machine-uid", bootstrapIdentityAnnotationValue(gotMachine.Annotations))
}

func TestSpireNicoTPMBootstrapIdentityControllerReportsUnresolvedNicoMachine(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		infraKind       string
		includeNico     bool
		includeOwnerRef bool
		tpmHash         string
		wantReason      string
	}{
		{
			name:        "non-NicoMachine infrastructure",
			infraKind:   "DockerMachine",
			includeNico: false,
			wantReason:  BootstrapIdentityInfrastructureInvalidReason,
		},
		{
			name:        "missing NicoMachine",
			infraKind:   "NicoMachine",
			includeNico: false,
			wantReason:  BootstrapIdentityWaitingForInfrastructureReason,
		},
		{
			name:            "NicoMachine not controlled by Machine",
			infraKind:       "NicoMachine",
			includeNico:     true,
			includeOwnerRef: false,
			tpmHash:         "hash-current",
			wantReason:      BootstrapIdentityInfrastructureInvalidReason,
		},
		{
			name:            "empty TPM EK hash",
			infraKind:       "NicoMachine",
			includeNico:     true,
			includeOwnerRef: true,
			tpmHash:         "",
			wantReason:      BootstrapIdentityWaitingForIdentityDataReason,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			machine := newMachineForSpireNicoTPMBootstrapIdentityTest()
			machine.Spec.InfrastructureRef.Kind = test.infraKind
			nvkeConfig := newNVKEConfigForSpireNicoTPMBootstrapIdentityTest(nil)
			objects := []client.Object{machine, nvkeConfig}
			if test.includeNico {
				nico := newNicoMachineForSpireNicoTPMBootstrapIdentityTest(test.tpmHash)
				if !test.includeOwnerRef {
					nico.OwnerReferences = nil
				}
				objects = append(objects, nico)
			}
			controller := newSpireNicoTPMBootstrapIdentityControllerForTest(t, objects...)

			_, err := controller.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(machine)})
			require.NoError(t, err)

			gotMachine := &clusterv1.Machine{}
			require.NoError(t, controller.Client.Get(t.Context(), client.ObjectKeyFromObject(machine), gotMachine))
			assertBootstrapIdentityCondition(t, gotMachine, metav1.ConditionFalse, test.wantReason)
		})
	}
}

func TestSpireNicoTPMBootstrapIdentityControllerKeepsPublishedIdentityOnNVKEConfigGetError(t *testing.T) {
	t.Parallel()

	machine := newMachineForSpireNicoTPMBootstrapIdentityTest()
	machine.Annotations[MachineBootstrapIdentityAnnotation] = "spiffe://example.org/bootstrap/machine-uid"
	machine.Finalizers = []string{spireNicoTPMBootstrapIdentityFinalizer}
	nvkeConfig := newNVKEConfigForSpireNicoTPMBootstrapIdentityTest(nil)
	cse := newClusterStaticEntryForSpireNicoTPMBootstrapIdentityTest(machine)
	controller := newSpireNicoTPMBootstrapIdentityControllerForTestWithInterceptor(
		t,
		interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*bootstrapv1alpha1.NVKEConfig); ok {
					return errors.New("api server unavailable")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		},
		machine, nvkeConfig, cse,
	)

	_, err := controller.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(machine)})
	require.ErrorContains(t, err, "api server unavailable")

	require.NoError(t, controller.Client.Get(t.Context(), types.NamespacedName{Name: clusterStaticEntryName(machine.UID)}, &spirev1alpha1.ClusterStaticEntry{}))
}

func TestSpireNicoTPMBootstrapIdentityControllerWatchMappingAndPredicate(t *testing.T) {
	t.Parallel()

	nvkeConfig := newNVKEConfigForSpireNicoTPMBootstrapIdentityTest(nil)
	requests := machineRequestForNVKEConfig(t.Context(), nvkeConfig)
	require.Equal(t, []ctrl.Request{{NamespacedName: types.NamespacedName{Namespace: "tenant-a", Name: "machine-a"}}}, requests)

	nicoMachine := newNicoMachineForSpireNicoTPMBootstrapIdentityTest("hash-a")
	requests = machineRequestForNicoMachine(t.Context(), nicoMachine)
	require.Equal(t, []ctrl.Request{{NamespacedName: types.NamespacedName{Namespace: "tenant-a", Name: "machine-a"}}}, requests)

	pred := nicoMachineTPMHashChanged()
	oldNico := newNicoMachineForSpireNicoTPMBootstrapIdentityTest("")
	newNico := newNicoMachineForSpireNicoTPMBootstrapIdentityTest("hash-a")
	require.True(t, pred.Update(event.UpdateEvent{ObjectOld: oldNico, ObjectNew: newNico}))
	require.False(t, pred.Update(event.UpdateEvent{ObjectOld: newNico, ObjectNew: newNico.DeepCopy()}))
}

func TestCRDInstalled(t *testing.T) {
	t.Parallel()

	installed := meta.NewDefaultRESTMapper([]schema.GroupVersion{nicov1.GroupVersion})
	installed.Add(nicov1.GroupVersion.WithKind("NicoMachine"), meta.RESTScopeNamespace)

	got, err := CRDInstalled(installed, nicov1.GroupVersion, "NicoMachine")
	require.NoError(t, err)
	require.True(t, got)

	got, err = CRDInstalled(meta.NewDefaultRESTMapper(nil), nicov1.GroupVersion, "NicoMachine")
	require.NoError(t, err)
	require.False(t, got)
}

func newMachineForSpireNicoTPMBootstrapIdentityTest() *clusterv1.Machine {
	return &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "machine-a",
			Namespace:   "tenant-a",
			UID:         types.UID("machine-uid"),
			Annotations: map[string]string{},
		},
		Spec: clusterv1.MachineSpec{
			ClusterName: "cluster-a",
			Bootstrap: clusterv1.Bootstrap{
				ConfigRef: clusterv1.ContractVersionedObjectReference{
					APIGroup: bootstrapv1alpha1.GroupVersion.Group,
					Kind:     "NVKEConfig",
					Name:     "nvke-config-a",
				},
			},
			InfrastructureRef: clusterv1.ContractVersionedObjectReference{
				APIGroup: nicov1.GroupVersion.Group,
				Kind:     "NicoMachine",
				Name:     "nico-machine-a",
			},
		},
	}
}

func newNVKEConfigForSpireNicoTPMBootstrapIdentityTest(mutate func(*bootstrapv1alpha1.SPIREBootstrapIdentity)) *bootstrapv1alpha1.NVKEConfig {
	spireSpec := &bootstrapv1alpha1.SPIREBootstrapIdentity{
		NodeAttestor: &bootstrapv1alpha1.SPIRENodeAttestor{
			Type: bootstrapv1alpha1.SPIRENodeAttestorTypeTPM,
		},
	}
	if mutate != nil {
		mutate(spireSpec)
	}
	return &bootstrapv1alpha1.NVKEConfig{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "nvke-config-a",
			Namespace:       "tenant-a",
			OwnerReferences: []metav1.OwnerReference{machineOwnerRefForSpireNicoTPMBootstrapIdentityTest()},
		},
		Spec: bootstrapv1alpha1.NVKEConfigSpec{
			BootstrapIdentity: bootstrapv1alpha1.BootstrapIdentity{
				Type:  bootstrapv1alpha1.BootstrapIdentityTypeSPIRE,
				SPIRE: spireSpec,
			},
		},
	}
}

func newNicoMachineForSpireNicoTPMBootstrapIdentityTest(tpmHash string) *nicov1.NicoMachine {
	return &nicov1.NicoMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "nico-machine-a",
			Namespace:       "tenant-a",
			OwnerReferences: []metav1.OwnerReference{machineOwnerRefForSpireNicoTPMBootstrapIdentityTest()},
		},
		Status: nicov1.NicoMachineStatus{
			TpmEkPubHash: tpmHash,
		},
	}
}

func newClusterStaticEntryForSpireNicoTPMBootstrapIdentityTest(machine *clusterv1.Machine) *spirev1alpha1.ClusterStaticEntry {
	return &spirev1alpha1.ClusterStaticEntry{
		ObjectMeta: metav1.ObjectMeta{
			Name: clusterStaticEntryName(machine.UID),
			Labels: map[string]string{
				ManagedByLabel: FieldManagerSpireNicoTPMBootstrapIdentity,
			},
		},
		Spec: spirev1alpha1.ClusterStaticEntrySpec{
			ClassName: testSpireClass,
			ParentID:  "spiffe://example.org/spire/agent/tpm/hash-current",
			SPIFFEID:  "spiffe://example.org/bootstrap/machine-uid",
			Selectors: []string{"unix:path:" + config.DefaultSpireExecPluginPath},
			Hint:      config.DefaultSpireJWTHint,
		},
	}
}

func machineOwnerRefForSpireNicoTPMBootstrapIdentityTest() metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: clusterv1.GroupVersion.String(),
		Kind:       "Machine",
		Name:       "machine-a",
		UID:        types.UID("machine-uid"),
		Controller: ptr.To(true),
	}
}

func newSpireNicoTPMBootstrapIdentityControllerForTest(t *testing.T, objects ...client.Object) *SpireNicoTPMBootstrapIdentityController {
	t.Helper()
	return newSpireNicoTPMBootstrapIdentityControllerForTestWithInterceptor(t, interceptor.Funcs{}, objects...)
}

func newSpireNicoTPMBootstrapIdentityControllerForTestWithInterceptor(t *testing.T, funcs interceptor.Funcs, objects ...client.Object) *SpireNicoTPMBootstrapIdentityController {
	t.Helper()

	scheme := runtime.NewScheme()
	require.NoError(t, clusterv1.AddToScheme(scheme))
	require.NoError(t, bootstrapv1alpha1.AddToScheme(scheme))
	require.NoError(t, nicov1.AddToScheme(scheme))
	require.NoError(t, spirev1alpha1.AddToScheme(scheme))

	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&clusterv1.Machine{}, &nicov1.NicoMachine{}).
		WithInterceptorFuncs(funcs).
		WithObjects(objects...).
		Build()

	cfg := config.Default()
	cfg.SpireTrustDomain = testTrustDomain
	cfg.SpireClassName = testSpireClass

	return &SpireNicoTPMBootstrapIdentityController{
		Client: k8sClient,
		Config: cfg,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func assertBootstrapIdentityCondition(t *testing.T, machine *clusterv1.Machine, status metav1.ConditionStatus, reason string) {
	t.Helper()
	condition := meta.FindStatusCondition(machine.Status.Conditions, BootstrapIdentityResolvedCondition)
	require.NotNil(t, condition)
	require.Equal(t, status, condition.Status)
	require.Equal(t, reason, condition.Reason)
}
