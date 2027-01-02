package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/config"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := config.Load()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(2)
	}
	// Build the pipeline before Open so every deployment mode configures the
	// same direct-settlement names before any request worker starts. Steps
	// that need the opened store should receive it through a lazy dependency.
	toolSnapshotStep, artifactImportStep, harvestSteps := newHarvestSteps(cfg)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	db, err := store.Open(ctx, cfg.DatabaseURL,
		store.WithMaxConns(cfg.DatabaseMaxConns),
		store.WithSubagentLimits(cfg.SubagentLimits()),
		store.WithTenantQuotaDefaults(cfg.TenantQuotaLimits()),
		store.WithHarvestStepNames(worker.HarvestStepNames(harvestSteps)),
		store.WithBusinessAudit(cfg.AuditEventsEnabled),
		store.WithToolAuditCollection(cfg.AuditEventsEnabled && cfg.ToolAuditCollectionEnabled),
		store.WithLogger(logger))
	if err != nil {
		logger.Error("open store", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	toolSnapshotStep.Store = db
	var resolver *actor.Resolver
	var profiles map[string]actor.Profile
	var routerTLS *actor.RouterTLS
	credentialEnvMetrics := actor.NewCredentialEnvMetrics()
	metrics.Default().Registry.MustRegister(credentialEnvMetrics)
	if cfg.Mode == "all" || cfg.Mode == "api" || cfg.Mode == "dispatcher" || cfg.Mode == "reconciler" || cfg.BootstrapFile != "" {
		profiles, err = actor.LoadProfiles(cfg.ProfilesFile)
		if err != nil {
			logger.Error("load actor profiles", "error", err)
			os.Exit(1)
		}
		var exemptions actor.CredentialEnvExemptions
		if cfg.CredentialEnvExemptionsFile != "" {
			exemptions, err = actor.LoadCredentialEnvExemptions(cfg.CredentialEnvExemptionsFile)
			if err != nil {
				logger.Error("load credentialEnv exemptions", "error", err)
				os.Exit(1)
			}
		}
		inventory := exemptions.Inventory(profiles, time.Now())
		inventory.Log(ctx, logger)
		credentialEnvMetrics.Observe(inventory)
		routerTLS, err = actor.LoadRouterTLS(cfg.ActorClientCert, cfg.ActorServerCA)
		if err != nil {
			logger.Error("load router TLS material", "error", err)
			os.Exit(1)
		}
		resolver, err = actor.NewResolver(db, profiles, cfg.ActorRequestTimeout, routerTLS,
			actor.WithResponseMaxBytes(cfg.ActorResponseMaxBytes),
			actor.WithCredentialEnvExemptions(exemptions))
		if err != nil {
			logger.Error("create resolver", "error", err)
			os.Exit(1)
		}
		defer resolver.Close()
		// Subagent child admission resolves the child's default model from its
		// own revision, gated on the target runtime's declared capabilities.
		// The store invokes this probe outside its observation transactions.
		db.SetModelSelectionCapability(func(ctx context.Context, request domain.Request) (bool, error) {
			runtime, resolveErr := resolver.Resolve(ctx, request)
			if resolveErr != nil {
				return false, resolveErr
			}
			provider, ok := runtime.(interface {
				Capabilities(context.Context) (actor.Capabilities, error)
			})
			if !ok {
				return false, nil
			}
			capabilities, capErr := provider.Capabilities(ctx)
			if capErr != nil {
				return false, capErr
			}
			return capabilities.Features.ModelSelection, nil
		})
	}
	if cfg.Mode == "migrate" {
		var mappings []domain.Bootstrap
		if cfg.BootstrapFile != "" {
			data, err := os.ReadFile(cfg.BootstrapFile)
			if err != nil {
				logger.Error("cannot read bootstrap mappings")
				os.Exit(1)
			}
			if err := json.Unmarshal(data, &mappings); err != nil {
				logger.Error("invalid bootstrap mappings")
				os.Exit(1)
			}
			for i := range mappings {
				binding, err := resolver.Probe(ctx, mappings[i].Registration)
				if err != nil {
					logger.Error("bootstrap identity probe failed", "error", err)
					os.Exit(1)
				}
				mappings[i].Binding = binding
			}
		}
		if err := db.MigrateWithBootstrap(ctx, mappings); err != nil {
			logger.Error("migration failed", "error", err)
			os.Exit(1)
		}
		logger.Info("schema migration complete")
		return
	}
	if err := db.CheckSchema(ctx); err != nil {
		logger.Error("check schema", "error", err)
		os.Exit(1)
	}
	if cfg.AuditEventsEnabled {
		privileged, err := db.AuditStorePrivilegedRuntime(ctx)
		if err != nil {
			logger.Warn("check audit store privileges", "error", err)
		} else if privileged {
			logger.Warn("control-plane database role can modify audit events")
			metrics.Default().AuditStorePrivilegedRuntime.Set(1)
		}
	}

	var redisStream *stream.Redis
	if cfg.Mode == "all" || cfg.Mode == "relay" || cfg.Mode == "dispatcher" {
		redisStream, err = stream.Open(ctx, cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB,
			cfg.Stream, cfg.ConsumerGroup, cfg.ConsumerName)
		if err != nil {
			logger.Error("open stream", "error", err)
			os.Exit(1)
		}
		defer redisStream.Close()
	}
	var provisioner *provision.Provisioner
	if cfg.Mode == "all" || cfg.Mode == "api" || cfg.Mode == "dispatcher" || cfg.Mode == "reconciler" {
		ateClient, err := ateapi.NewClient(cfg.AteAPIAddr, cfg.AteAPIServerName, routerTLS)
		if err != nil {
			logger.Error("create ate-api client", "error", err)
			os.Exit(1)
		}
		defer ateClient.Close()
		provisioner = &provision.Provisioner{
			Store: db, Ate: ateClient, Prober: resolver, Resolver: resolver, Profiles: profiles, Logger: logger,
			Lease: cfg.ProvisionLease, WaitPoll: cfg.ProvisionWaitPoll,
			PrepareTimeout:         cfg.SuspendPrepareTimeout,
			MaxAggregatesPerAgent:  cfg.MaxAggregatesPerAgent,
			RetryBase:              cfg.FailedRetryBase,
			RetryMax:               cfg.FailedRetryMax,
			ToolSnapshotMaxRecords: cfg.ToolSnapshotMaxRecords,
			ToolSnapshotMaxBytes:   cfg.ToolSnapshotMaxBytes,
			DefaultAteAddr:         cfg.AteAPIAddr,
			NewAte: func(addr string) (provision.AteAPI, error) {
				return ateapi.NewClient(addr, cfg.AteAPIServerName, routerTLS)
			},
		}
		defer provisioner.Close()
	}
	var policyKeyRing *policy.KeyRing
	if cfg.Mode == "all" || cfg.Mode == "api" || cfg.Mode == "reconciler" {
		if strings.TrimSpace(cfg.PolicySecretKey) != "" || strings.TrimSpace(cfg.PolicySecretKeyPrevious) != "" {
			ring, keyErr := policy.ParseKeyRing(cfg.PolicySecretKey, cfg.PolicySecretKeyPrevious, cfg.PolicySecretKeyVersion)
			if keyErr != nil {
				logger.Error("invalid policy secret key configuration")
				os.Exit(2)
			}
			policyKeyRing = ring
		}
	}
	var wg sync.WaitGroup
	run := func(name string, fn func(context.Context) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(ctx); err != nil && ctx.Err() == nil {
				logger.Error("component stopped", "component", name, "error", err)
				stop()
			}
		}()
	}
	artifactService, artifactStoreErr := newArtifactService(cfg, db)
	if artifactStoreErr != nil {
		if cfg.ArtifactKeys != nil {
			logger.Error("invalid artifact storage configuration")
			os.Exit(2)
		}
		logger.Warn("artifact storage unavailable; artifact endpoints, Agent imports, and maintenance disabled")
	}
	artifactImportStep.Importer = artifactService
	var auditCollector *worker.ToolAuditCollector
	if cfg.AuditEventsEnabled && cfg.ToolAuditCollectionEnabled && resolver != nil {
		auditCollector = &worker.ToolAuditCollector{
			Store: db, Resolver: resolver, Interval: cfg.ReconcileInterval,
			Timeout: cfg.ActorRequestTimeout, Logger: logger, WriteFailures: metrics.AddAuditWriteFailures,
		}
		if provisioner != nil {
			provisioner.DrainToolAudit = auditCollector.DrainBinding
		}
	}
	if artifactService != nil {
		artifactService.Logger = logger
		run("artifact-maintenance", func(ctx context.Context) error {
			artifactService.RunMaintenance(ctx, artifacts.DefaultMaintenanceInterval)
			return nil
		})
	}
	if cfg.MetricsEnabled && cfg.MetricsListenAddr != "" {
		metricsServer := &http.Server{
			Addr:              cfg.MetricsListenAddr,
			Handler:           metrics.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		run("metrics", func(context.Context) error {
			err := metricsServer.ListenAndServe()
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		})
		go func() {
			<-ctx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = metricsServer.Shutdown(shutdownCtx)
		}()
	}
	if cfg.Mode == "all" || cfg.Mode == "relay" {
		relay := &worker.Relay{Store: db, Stream: redisStream, Interval: cfg.PollInterval, Logger: logger}
		run("relay", relay.Run)
		queuedRecovery := &worker.QueuedRecovery{Store: db, Stream: redisStream, Interval: cfg.ReconcileInterval, Logger: logger}
		run("queued-recovery", queuedRecovery.Run)
	}
	canceler := &worker.Canceler{
		Store: db, Resolver: resolver, Resumer: provisioner, Logger: logger,
		Interval: cfg.CancelInterval, Batch: cfg.CancelBatch, Lease: cfg.CancelLease,
		MaxAttempts: cfg.CancelMaxAttempts, RetryBase: cfg.CancelRetryBase, RetryMax: cfg.CancelRetryMax,
	}
	if cfg.Mode == "all" || cfg.Mode == "dispatcher" {
		dispatcher := &worker.Dispatcher{Canceler: canceler, Store: db, Stream: redisStream, Resolver: resolver, Resumer: provisioner, MinIdle: cfg.PendingMinIdle, Logger: logger, MaxAttempts: cfg.DispatchMaxAttempts, RetryBase: cfg.DispatchRetryBase, RetryMax: cfg.DispatchRetryMax}
		run("dispatcher", dispatcher.Run)
	}
	var materializer *skills.Materializer
	var publisher *registry.Publisher
	if cfg.Mode == "all" || cfg.Mode == "api" || cfg.Mode == "reconciler" {
		materializer = skills.NewMaterializer(cfg.SkillCacheDir)
		materializer.RegistryAllowlist = cfg.SkillRegistryAllowlist
		credentials, credErr := skills.LoadCredentials(cfg.SkillCredentialsFile, cfg.SkillCredentials)
		if credErr != nil {
			logger.Error("invalid skill registry credentials configuration")
			os.Exit(2)
		}
		materializer.Credentials = credentials
		runsReconciler := cfg.Mode == "all" || cfg.Mode == "reconciler"
		needsPusher := cfg.ConfigBundleActivationEnabled || (runsReconciler && cfg.ConfigBundleRegistry != "")
		if needsPusher || cfg.ConfigBundleSkillLicenseEnforcementEnabled {
			publisher = &registry.Publisher{
				Store: db, ApprovedSkills: cfg.ConfigBundleApprovedSkills,
				EnforceSkillLicense:      cfg.ConfigBundleSkillLicenseEnforcementEnabled,
				TrustedSkillRepositories: cfg.ConfigBundleTrustedSkillRepositories,
			}
			if needsPusher {
				pusher, err := registry.NewPusher(cfg)
				if err != nil {
					logger.Error("configure config bundle publisher", "error", err)
					os.Exit(2)
				}
				publisher.Pusher = pusher
			}
		}
	}
	if cfg.Mode == "all" || cfg.Mode == "reconciler" {
		if cfg.AuditEventsEnabled {
			run("audit-outbox", func(ctx context.Context) error {
				return runAuditOutbox(ctx, db, cfg.ReconcileInterval, logger)
			})
		}
		maintainer := &provision.Maintainer{
			Store: db, Provisioner: provisioner, Resolver: resolver, Logger: logger,
			IdleSuspendAfter:     cfg.IdleSuspendAfter,
			AggregateDeleteAfter: cfg.AggregateDeleteAfter,
			RetryMaxAttempts:     cfg.FailedRetryMaxAttempts,
			PrepareTimeout:       cfg.SuspendPrepareTimeout,
			ProvisionTimeout:     cfg.ProvisionTimeout,
		}
		reconciler := &worker.Reconciler{
			Canceler: canceler,
			Config: &worker.ConfigReconciler{Store: db, Publisher: publisher, Switch: provisioner, Skills: materializer, Logger: logger,
				Profiles: profiles, CheckTemplate: provisioner.ConfigTemplateCompatible, BaseStale: provisioner.ConfigBaseStale,
				TemplateRecheckInterval: cfg.ConfigTemplateRecheckInterval},
			Store: db, Resolver: resolver, Lifecycle: maintainer, Interval: cfg.ReconcileInterval, Logger: logger,
			HarvestTimeout: cfg.HarvestTimeout, HarvestSteps: harvestSteps,
			ToolCalls: &worker.ToolCallEvaluator{Store: db, Keys: policyKeyRing, Client: policy.NewHTTPClient(cfg.PolicyAllowlist)},
		}
		run("reconciler", reconciler.Run)
		harvester := &worker.Harvester{
			Store: db, Resolver: resolver, Steps: harvestSteps,
			Interval: cfg.ReconcileInterval, Concurrency: cfg.HarvestConcurrency,
			Timeout: cfg.HarvestTimeout, Owner: cfg.ConsumerName, Logger: logger,
		}
		if auditCollector != nil {
			run("tool-audit-collection", auditCollector.Run)
			harvester.DrainToolAudit = auditCollector.Drain
		}
		run("request-harvester", harvester.Run)
		handlers := worker.NewResolutionHandlers(db, resolver, provisioner, logger)
		deliverer := &worker.WaitDeliverer{
			Store: db, Handlers: handlers, Logger: logger,
			Interval: cfg.WaitDeliveryInterval, Batch: cfg.WaitDeliveryBatch, Lease: cfg.WaitDeliveryLease,
			MaxAttempts: cfg.WaitDeliveryMaxAttempts, RetryBase: cfg.WaitDeliveryRetryBase, RetryMax: cfg.WaitDeliveryRetryMax,
		}
		run("wait-deliverer", deliverer.Run)
		timeoutScanner := &worker.WaitTimeoutScanner{
			Store: db, Logger: logger, Interval: cfg.WaitTimeoutInterval, Batch: cfg.WaitTimeoutBatch,
		}
		run("wait-timeout", timeoutScanner.Run)
		run("canceler", canceler.Run)
		if provisioner != nil {
			stops := &provision.EmergencyStops{
				Store: db, Provisioner: provisioner, Grace: cfg.EmergencyStopGrace,
				Interval: cfg.CancelInterval, Batch: cfg.CancelBatch,
				MaxFailures: cfg.EmergencyStopMaxFailures, FailureTimeout: cfg.EmergencyStopFailureTimeout,
			}
			run("emergency-stops", stops.Run)
			run("emergency-orphans", stops.RunOrphans)
		}
		callbackDeliverer := &worker.CallbackDeliverer{
			Store: db, KeyRing: policyKeyRing, Allowlist: cfg.CallbackAllowlist,
			Logger: logger, PerEndpointConcurrency: cfg.CallbackPerEndpointConcurrency,
		}
		run("callback-deliverer", callbackDeliverer.Run)
	}
	if cfg.Mode == "all" || cfg.Mode == "api" {
		var activation *api.ConfigBundleActivation
		if cfg.ConfigBundleActivationEnabled || (cfg.ConfigBundleSkillLicenseEnforcementEnabled && publisher != nil) {
			activation = &api.ConfigBundleActivation{Publisher: publisher, Timeout: cfg.ConfigBundleActivationTimeout}
			if cfg.ConfigBundleActivationEnabled {
				for id, profile := range profiles {
					if profile.SubstrateVersion == domain.ConfigImageVolumeVersion {
						activation.Clusters = append(activation.Clusters, id)
					}
				}
			}
		}
		server := &http.Server{
			Addr: cfg.ListenAddr,
			Handler: api.API{
				Store: db, Health: db, AdminToken: cfg.AdminToken, PolicyKeyRing: policyKeyRing,
				PolicyAllowlist: cfg.PolicyAllowlist, CallbackAllowlist: cfg.CallbackAllowlist,
				Prober: resolver, Resolver: resolver,
				Provisioner: provisioner, ProvisionTimeout: cfg.ProvisionTimeout, Logger: logger,
				Skills: materializer, ConfigBundles: activation, Artifacts: artifactService,
				SessionTTL: cfg.SessionTTL, SessionCookieSecure: cfg.SessionCookieSecure,
				MetricsDisabled: cfg.APIMetricsDisabled(),
				RateLimitRPS:    cfg.RateLimitRPS, RateLimitBurst: cfg.RateLimitBurst,
				AuthRateLimitRPS: cfg.AuthRateLimitRPS, AuthRateLimitBurst: cfg.AuthRateLimitBurst,
				AuthSessionRateLimitRPS: cfg.AuthSessionRateLimitRPS, AuthSessionRateLimitBurst: cfg.AuthSessionRateLimitBurst,
				TrustedProxies:     cfg.TrustedProxies,
				AuditEventsEnabled: cfg.AuditEventsEnabled,
			}.Router(),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       15 * time.Second,
			// SSE responses intentionally outlive normal request timeouts.
			WriteTimeout: 0,
			IdleTimeout:  60 * time.Second,
		}
		run("api", func(context.Context) error {
			err := server.ListenAndServe()
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		})
		go func() {
			<-ctx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = server.Shutdown(shutdownCtx)
		}()
	}
	<-ctx.Done()
	wg.Wait()
}

func runAuditOutbox(ctx context.Context, db *store.Store, interval time.Duration, logger *slog.Logger) error {
	tick, m := time.Tick(interval), metrics.Default()
	for ctx.Err() == nil {
		_, appendErr := db.AppendPendingAuditEvents(ctx, 100)
		if appendErr != nil && ctx.Err() == nil {
			metrics.AddAuditWriteFailures("ledger", 1)
		}
		count, age, backlogErr := db.AuditOutboxBacklog(ctx)
		if backlogErr == nil {
			m.AuditOutboxPending.Set(float64(count))
			m.AuditOutboxOldestAgeSeconds.Set(age)
		}
		if err := errors.Join(appendErr, backlogErr); err != nil && ctx.Err() == nil {
			logger.WarnContext(ctx, "process audit outbox", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-tick:
		}
	}
	return nil
}
