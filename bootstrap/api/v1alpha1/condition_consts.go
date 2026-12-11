// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

// Condition types and reasons reported on NVKEConfig.
const (
	// ReadyCondition summarizes overall readiness of the NVKEConfig.
	ReadyCondition = clusterv1.ReadyCondition
	ReadyReason    = clusterv1.ReadyReason
	NotReadyReason = clusterv1.NotReadyReason

	// PausedCondition reflects whether reconciliation is paused.
	PausedCondition    = clusterv1.PausedCondition
	PausedReason       = clusterv1.PausedReason
	NotPausedReason    = clusterv1.NotPausedReason

	// CertificatesAvailableCondition reports whether required cluster CA
	// certificates are available.
	CertificatesAvailableCondition = "CertificatesAvailable"
	CertificatesAvailableReason    = clusterv1.AvailableReason
	WaitingForClusterCAReason      = "WaitingForClusterCA"
	CertificatesFailedReason       = "CertificatesFailed"

	// DataSecretAvailableCondition reports whether the bootstrap data Secret
	// has been created.
	DataSecretAvailableCondition       = "DataSecretAvailable"
	DataSecretAvailableReason          = clusterv1.AvailableReason
	ControlPlaneNotSupportedReason     = "ControlPlaneNotSupported"
	WaitingForControlPlaneEndpoint     = "WaitingForControlPlaneEndpoint"
	WaitingForBootstrapIdentityReason  = "WaitingForBootstrapIdentity"
	InvalidConfigurationReason         = "InvalidConfiguration"
	DataSecretGenerationFailedReason   = "DataSecretGenerationFailed"
)
