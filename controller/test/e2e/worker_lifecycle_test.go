// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"

	"github.com/dsx-ai-factory/nvke/controller/test/e2e/internal/nvke"
)

var _ = Describe("NVKE worker lifecycle", Label("worker-lifecycle"), func() {
	Describe("nico-containers", Ordered, ContinueOnFailure, Label("nico-containers"), func() {
		var (
			clusterSpec = testSpec{
				buildSpec: nicoSpec,
				shape: clusterShape{
					controlPlaneConfig:     &nvke.ControlPlaneConfigSpec{DesiredCount: 1},
					withoutControlPlaneVIP: true,
				},
				options: nvke.Options{Provision: 15 * time.Minute, Delete: 10 * time.Minute, Poll: 5 * time.Second},
			}

			tenant tenantTest
			failed bool
		)

		BeforeAll(func(ctx context.Context) {
			tenant = expectSucceed(setupTenantTest(ctx, expectSucceed(configuredManagement()), clusterSpec.options))
			tenant.initCluster(ctx, clusterSpec)
		}, NodeTimeout(45*time.Minute))

		BeforeEach(func() {
			if tenant.cluster == nil {
				Skip("Cluster creation failed")
			}
		})

		AfterEach(func() { failed = failed || CurrentSpecReport().Failed() })

		AfterAll(func(ctx context.Context) {
			keepCluster := tenant.cfg.Lifecycle.ReuseCluster != "" || tenant.cfg.Lifecycle.SkipDelete || (tenant.cfg.Lifecycle.PreserveOnFailure && failed)
			if tenant.cluster == nil || keepCluster {
				return
			}
			tenant.deleteClusterAndWait(ctx, nil)
		}, NodeTimeout(15*time.Minute))

		It("joins a CABPK worker through SPIRE bootstrap identity", func(ctx context.Context) {
			assertCABPKContainerWorkerJoinsWithSpireBootstrapIdentity(ctx, &tenant)
		}, Label("lifecycle", "tpm-attestation", bootstrapIdentityLabel), NodeTimeout(45*time.Minute))
	})
})
