package createdephandler

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/pkg/errors"

	"github.com/stellwerk-labs/golib/hmessaging"
	"github.com/stellwerk-labs/golib/hmessaging/reliableoutbox"
	"github.com/stellwerk-labs/golib/hstandardoutbox"
	platformorchestratorcp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"

	mockplatformorchestratorcp "github.com/stellwerk-labs/platform-orchestrator-dp/internal/clients/platformorchestratorcp/mocks"
	usererrors "github.com/stellwerk-labs/platform-orchestrator-dp/internal/errors"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/events"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/kubernetes"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
	mockmodel "github.com/stellwerk-labs/platform-orchestrator-dp/internal/model/mocks"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/opt"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/runners"
	mockrunners "github.com/stellwerk-labs/platform-orchestrator-dp/internal/runners/mocks"

	"github.com/stellwerk-labs/platform-orchestrator-dp/shared/v3/genevents"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap/zaptest"
)

const (
	runnerImage           = "ghcr.io/stellwerk-labs/platform-orchestrator-runner:v1.8.3"
	orgId                 = "test-org"
	projectId             = "test-app"
	envId                 = "test-env"
	runnerId              = "default"
	runnerCfgVaultPath    = "/platform-orchestrator/orgs/test-org/runners/default"
	runnerCfgVaultVersion = 1
	externalDataplaneUrl  = "http://platform-orchestrator-dp:8080"
)

type ClientFactoryMock struct {
	K8s kubernetes.KubernetesInterface
}

var depId = uuid.New()

type recordingBundleStore struct {
	name    string
	payload []byte
}

func (s *recordingBundleStore) Put(_ context.Context, metadata jetstream.ObjectMeta, reader io.Reader) (*jetstream.ObjectInfo, error) {
	s.name = metadata.Name
	payload, err := io.ReadAll(reader)
	s.payload = payload
	return &jetstream.ObjectInfo{ObjectMeta: metadata}, err
}

func prepUnitTest(t *testing.T) (*CreateDepHandler, *mockmodel.MockDatabaser, *mockplatformorchestratorcp.MockClientWithResponsesInterface, *mockrunners.MockRunnerFactory, *hmessaging.RecordingPublisher) {
	ctrl := gomock.NewController(t)
	t.Cleanup(func() {
		ctrl.Finish()
	})
	db := mockmodel.NewMockDatabaser(ctrl)
	db.EXPECT().FreezeDeploymentCostPolicy(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	db.EXPECT().ReserveRunnerDispatch(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	var firstAttempt sql.NullTime
	db.EXPECT().BeginDeploymentDispatch(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, dep *model.DeploymentSummary) (time.Time, error) {
		first := dep.CreatedAt
		if first.IsZero() {
			first = time.Now()
		}
		firstAttempt = sql.NullTime{Time: first, Valid: true}
		return first.Add(model.RunnerExecutionBudget), nil
	}).AnyTimes()
	tx := mockmodel.NewMockTxWithCommit(ctrl)
	db.EXPECT().BeginTx(gomock.Any(), gomock.Any()).Return(tx, nil).AnyTimes()
	db.EXPECT().GetDeploymentDispatchBudget(gomock.Any(), nil, depId).DoAndReturn(func(context.Context, model.Tx, uuid.UUID) (model.DeploymentDispatchBudget, error) {
		return model.DeploymentDispatchBudget{FirstAttemptAt: firstAttempt}, nil
	}).AnyTimes()
	db.EXPECT().GetDeploymentDispatchBudget(gomock.Any(), tx, depId).DoAndReturn(func(context.Context, model.Tx, uuid.UUID) (model.DeploymentDispatchBudget, error) {
		return model.DeploymentDispatchBudget{FirstAttemptAt: firstAttempt}, nil
	}).AnyTimes()
	tx.EXPECT().ExecContext(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	tx.EXPECT().Commit().Return(nil).AnyTimes()
	tx.EXPECT().Rollback().Return(nil).AnyTimes()
	pub := new(hmessaging.RecordingPublisher)
	store := new(reliableoutbox.InMemoryStorage[*hstandardoutbox.PendingEventMessage])
	db.EXPECT().AsReliableOutboxStore().Return(store).AnyTimes()
	db.EXPECT().InsertPendingEventMessages(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ model.Tx, m []*hstandardoutbox.PendingEventMessage) ([]*hstandardoutbox.PendingEventMessage, error) {
		store.Put(m)
		return m, nil
	}).AnyTimes()

	cp := mockplatformorchestratorcp.NewMockClientWithResponsesInterface(ctrl)
	mockRunnerFactory := mockrunners.NewMockRunnerFactory(ctrl)

	// Create handler with mock runner factory
	h := &CreateDepHandler{
		db:                 db,
		publisher:          pub,
		controlPlaneClient: cp,
		runnerFactory:      mockRunnerFactory,
	}

	return h, db, cp, mockRunnerFactory, pub
}

func buildDepEvent(t *testing.T, orgId string, depId uuid.UUID) []byte {
	out, err := json.Marshal(events.CloudEvent[genevents.DeploymentChangedData]{
		Data: genevents.DeploymentChangedData{
			OrgId:        orgId,
			ProjectId:    projectId,
			EnvId:        envId,
			DeploymentId: depId,
		},
	})
	require.NoError(t, err)
	return out
}

func TestHandle_dep_not_found(t *testing.T) {
	h, db, _, _, _ := prepUnitTest(t)
	db.EXPECT().GetDeployment(gomock.Any(), nil, orgId, depId, model.GetModeDefault).Return(nil, nil, nil, nil, model.NewErrNotFound("deployment not found"))
	require.NoError(t, h.Handle(t.Context(), zaptest.NewLogger(t), hmessaging.Delivery{Message: hmessaging.Message{Data: buildDepEvent(t, orgId, depId)}}))
}

func TestHandle_runner_not_found(t *testing.T) {
	h, db, cp, _, _ := prepUnitTest(t)
	db.EXPECT().GetDeployment(gomock.Any(), nil, orgId, depId, model.GetModeDefault).Return(&model.DeploymentSummary{
		OrgId:     orgId,
		ProjectId: projectId,
		EnvId:     envId,
		Id:        depId,
		RunnerId:  runnerId,
		Status:    model.DeploymentStatusExecuting,
	}, nil, nil, nil, nil)
	cp.EXPECT().GetInternalRunnerWithResponse(gomock.Any(), orgId, runnerId).
		Return(&platformorchestratorcp.GetInternalRunnerResponse{HTTPResponse: &http.Response{StatusCode: http.StatusNotFound}, JSON404: &platformorchestratorcp.Error{Error: "HTTP-404", Message: "runner not found"}}, nil).Times(1)
	db.EXPECT().UpdateDeploymentStatusAndOutputs(gomock.Any(), gomock.Not(nil), depId, model.UpdateDeploymentStatusAndOutputsParams{
		Status:           model.DeploymentStatusFailed,
		StatusMessage:    "no runner has been configured with id 'default'",
		ExpectedRevision: opt.Of(int64(0)),
	}).Return(&model.DeploymentSummary{}, nil).Times(1)

	db.EXPECT().CreateDeploymentHistoryRecord(gomock.Any(), gomock.Not(nil), gomock.Not(nil)).Return(nil)

	require.NoError(t, h.Handle(t.Context(), zaptest.NewLogger(t), hmessaging.Delivery{Message: hmessaging.Message{Data: buildDepEvent(t, orgId, depId)}}))
}

func TestHandle_runner_already_running(t *testing.T) {
	h, db, cp, mockRunnerFactory, publisher := prepUnitTest(t)

	deploymentSummary := &model.DeploymentSummary{
		OrgId:     orgId,
		ProjectId: projectId,
		EnvId:     envId,
		Id:        depId,
		RunnerId:  runnerId,
		Status:    model.DeploymentStatusExecuting,
	}

	db.EXPECT().GetDeployment(gomock.Any(), nil, orgId, depId, model.GetModeDefault).Return(deploymentSummary, nil, nil, nil, nil)

	cfg := new(platformorchestratorcp.RunnerConfiguration)
	require.NoError(t, cfg.FromK8sRunnerConfiguration(platformorchestratorcp.K8sRunnerConfiguration{
		Cluster: platformorchestratorcp.K8sRunnerK8sCluster{
			ClusterData: platformorchestratorcp.K8sRunnerK8sClusterClusterData{
				Server: "my-server",
			},
		},
		Job: platformorchestratorcp.K8sRunnerJobConfig{
			Namespace:      "platform-orchestrator-runner",
			ServiceAccount: "platform-orchestrator-runner",
		},
	}))

	internalRunner := platformorchestratorcp.InternalRunner{
		RunnerConfigurationSecret: platformorchestratorcp.ConfigurationSecret{Path: runnerCfgVaultPath, Version: runnerCfgVaultVersion},
		RunnerConfiguration:       *cfg,
	}

	cp.EXPECT().GetInternalRunnerWithResponse(gomock.Any(), orgId, runnerId).Return(
		&platformorchestratorcp.GetInternalRunnerResponse{
			HTTPResponse: &http.Response{StatusCode: http.StatusOK},
			JSON200:      &internalRunner,
		}, nil).Times(1)

	// Mock runner that returns true for IsRunning
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockRunner := mockrunners.NewMockRunnerInterface(ctrl)
	mockRunner.EXPECT().IsRunning(gomock.Any()).Return(true, nil)

	mockRunnerFactory.EXPECT().CreateRunner(gomock.Any(), internalRunner, deploymentSummary).Return(mockRunner, nil)

	require.NoError(t, h.Handle(t.Context(), zaptest.NewLogger(t), hmessaging.Delivery{Message: hmessaging.Message{Data: buildDepEvent(t, orgId, depId)}}))
	require.Len(t, publisher.Messages(), 1)
	assert.Equal(t, string(genevents.IoPlatformOrchestratorRunnerCheckStatus), publisher.Messages()[0].Subject)
}

func TestHandle_start_runner_error(t *testing.T) {
	h, db, cp, mockRunnerFactory, _ := prepUnitTest(t)

	deploymentSummary := &model.DeploymentSummary{
		OrgId:     orgId,
		ProjectId: projectId,
		EnvId:     envId,
		Id:        depId,
		RunnerId:  runnerId,
		Status:    model.DeploymentStatusExecuting,
	}

	db.EXPECT().GetDeployment(gomock.Any(), nil, orgId, depId, model.GetModeDefault).Return(deploymentSummary, nil, nil, nil, nil)

	cfg := new(platformorchestratorcp.RunnerConfiguration)
	require.NoError(t, cfg.FromK8sRunnerConfiguration(platformorchestratorcp.K8sRunnerConfiguration{
		Cluster: platformorchestratorcp.K8sRunnerK8sCluster{
			ClusterData: platformorchestratorcp.K8sRunnerK8sClusterClusterData{
				Server: "my-server",
			},
		},
		Job: platformorchestratorcp.K8sRunnerJobConfig{
			Namespace:      "platform-orchestrator-runner",
			ServiceAccount: "platform-orchestrator-runner",
		},
	}))

	internalRunner := platformorchestratorcp.InternalRunner{
		RunnerConfigurationSecret: platformorchestratorcp.ConfigurationSecret{Path: runnerCfgVaultPath, Version: runnerCfgVaultVersion},
		RunnerConfiguration:       *cfg,
	}

	cp.EXPECT().GetInternalRunnerWithResponse(gomock.Any(), orgId, runnerId).Return(
		&platformorchestratorcp.GetInternalRunnerResponse{
			HTTPResponse: &http.Response{StatusCode: http.StatusOK},
			JSON200:      &internalRunner,
		}, nil).Times(1)

	// Mock runner that fails on Start
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockRunner := mockrunners.NewMockRunnerInterface(ctrl)
	mockRunnerFactory.EXPECT().CreateRunner(gomock.Any(), internalRunner, deploymentSummary).Return(mockRunner, nil)
	mockRunner.EXPECT().IsRunning(gomock.Any()).Return(false, nil)
	mockRunner.EXPECT().Start(gomock.Any()).Return(errors.New("failed to create job"))

	err := h.Handle(t.Context(), zaptest.NewLogger(t), hmessaging.Delivery{Message: hmessaging.Message{Data: buildDepEvent(t, orgId, depId)}})
	_, retry := hmessaging.AsRetryError(err)
	require.True(t, retry)
	require.ErrorContains(t, err, "Runner dispatch outcome is unresolved")
}

func TestHandle_start_runner_user_error(t *testing.T) {
	h, db, cp, mockRunnerFactory, _ := prepUnitTest(t)

	deploymentSummary := &model.DeploymentSummary{
		OrgId:     orgId,
		ProjectId: projectId,
		EnvId:     envId,
		Id:        depId,
		RunnerId:  runnerId,
		Status:    model.DeploymentStatusExecuting,
	}

	db.EXPECT().GetDeployment(gomock.Any(), nil, orgId, depId, model.GetModeDefault).Return(deploymentSummary, nil, nil, nil, nil)

	cfg := new(platformorchestratorcp.RunnerConfiguration)
	require.NoError(t, cfg.FromK8sRunnerConfiguration(platformorchestratorcp.K8sRunnerConfiguration{
		Cluster: platformorchestratorcp.K8sRunnerK8sCluster{
			ClusterData: platformorchestratorcp.K8sRunnerK8sClusterClusterData{
				Server: "my-server",
			},
		},
		Job: platformorchestratorcp.K8sRunnerJobConfig{
			Namespace:      "platform-orchestrator-runner",
			ServiceAccount: "platform-orchestrator-runner",
		},
	}))

	internalRunner := platformorchestratorcp.InternalRunner{
		RunnerConfigurationSecret: platformorchestratorcp.ConfigurationSecret{Path: runnerCfgVaultPath, Version: runnerCfgVaultVersion},
		RunnerConfiguration:       *cfg,
	}

	cp.EXPECT().GetInternalRunnerWithResponse(gomock.Any(), orgId, runnerId).Return(
		&platformorchestratorcp.GetInternalRunnerResponse{
			HTTPResponse: &http.Response{StatusCode: http.StatusOK},
			JSON200:      &internalRunner,
		}, nil).Times(1)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockRunner := mockrunners.NewMockRunnerInterface(ctrl)
	mockRunnerFactory.EXPECT().CreateRunner(gomock.Any(), internalRunner, deploymentSummary).Return(mockRunner, nil)
	mockRunner.EXPECT().IsRunning(gomock.Any()).Return(false, nil)
	mockRunner.EXPECT().Start(gomock.Any()).Return(usererrors.NewUserError("a user error occurred"))

	err := h.Handle(t.Context(), zaptest.NewLogger(t), hmessaging.Delivery{Message: hmessaging.Message{Data: buildDepEvent(t, orgId, depId)}})
	_, retry := hmessaging.AsRetryError(err)
	require.True(t, retry)
	require.ErrorContains(t, err, "Runner dispatch outcome is unresolved")
}

func TestHandle_success(t *testing.T) {
	ctrl := gomock.NewController(t)
	t.Cleanup(func() {
		ctrl.Finish()
	})

	h, db, cp, mockRunnerFactory, publisher := prepUnitTest(t)
	bundleStore := new(recordingBundleStore)
	h.bundleStore = bundleStore
	deploymentSummary := &model.DeploymentSummary{
		OrgId:                     orgId,
		ProjectId:                 projectId,
		EnvId:                     envId,
		Id:                        depId,
		RunnerId:                  runnerId,
		Status:                    model.DeploymentStatusExecuting,
		EncryptedOutputsRecipient: opt.Of("outputs-key"),
		EncryptedLogsRecipient:    opt.Of("logs-key"),
	}

	db.EXPECT().GetDeployment(gomock.Any(), nil, orgId, depId, model.GetModeDefault).Return(deploymentSummary, nil, nil, nil, nil)
	db.EXPECT().GetDeployment(gomock.Any(), nil, orgId, depId, model.GetModeDefault).
		Return(deploymentSummary, nil, model.RawTofu("terraform {}"), model.EncodedDeploymentGraph(`{"nodes":{}}`), nil)

	cfg := new(platformorchestratorcp.RunnerConfiguration)
	require.NoError(t, cfg.FromK8sRunnerConfiguration(platformorchestratorcp.K8sRunnerConfiguration{
		Cluster: platformorchestratorcp.K8sRunnerK8sCluster{
			ClusterData: platformorchestratorcp.K8sRunnerK8sClusterClusterData{
				Server: "my-server",
			},
		},
		Job: platformorchestratorcp.K8sRunnerJobConfig{
			Namespace:      "platform-orchestrator-runner",
			ServiceAccount: "platform-orchestrator-runner",
		},
	}))

	internalRunner := platformorchestratorcp.InternalRunner{
		RunnerConfigurationSecret: platformorchestratorcp.ConfigurationSecret{Path: runnerCfgVaultPath, Version: runnerCfgVaultVersion},
		RunnerConfiguration:       *cfg,
	}

	cp.EXPECT().GetInternalRunnerWithResponse(gomock.Any(), orgId, runnerId).Return(
		&platformorchestratorcp.GetInternalRunnerResponse{
			HTTPResponse: &http.Response{StatusCode: http.StatusOK},
			JSON200:      &internalRunner,
		}, nil).Times(1)

	// Mock runner that succeeds
	mockRunner := mockrunners.NewMockRunnerInterface(ctrl)
	mockRunner.EXPECT().IsRunning(gomock.Any()).Return(false, nil)
	mockRunner.EXPECT().Start(gomock.Any()).DoAndReturn(func(context.Context) error {
		require.Len(t, publisher.Messages(), 1, "watchdog must exist before Start")
		assert.Equal(t, orgId+"/"+depId.String(), bundleStore.name)
		assert.NotEmpty(t, bundleStore.payload)
		return nil
	})

	mockRunnerFactory.EXPECT().CreateRunner(gomock.Any(), internalRunner, deploymentSummary).Return(mockRunner, nil)

	require.NoError(t, h.Handle(t.Context(), zaptest.NewLogger(t), hmessaging.Delivery{Message: hmessaging.Message{Data: buildDepEvent(t, orgId, depId)}}))
	require.Len(t, publisher.Messages(), 1)
	assert.Equal(t, depId.String()+":runner-status-check", publisher.Messages()[0].ID)
	var statusEvent events.CloudEvent[genevents.RunnerStatusCheckData]
	require.NoError(t, json.Unmarshal(publisher.Messages()[0].Data, &statusEvent))
	assert.Equal(t, depId, statusEvent.Data.DeploymentId)
	assert.Equal(t, orgId, statusEvent.Data.OrgId)
	assert.Equal(t, runnerId, statusEvent.Data.RunnerId)
}

func TestHandle_start_runner_kubernetes_agent_not_reachable_retry(t *testing.T) {
	h, db, cp, mockRunnerFactory, _ := prepUnitTest(t)

	deploymentSummary := &model.DeploymentSummary{
		OrgId:     orgId,
		ProjectId: projectId,
		EnvId:     envId,
		Id:        depId,
		RunnerId:  runnerId,
		Status:    model.DeploymentStatusExecuting,
		CreatedAt: time.Now(), // Recent deployment to be within tolerance
	}

	db.EXPECT().GetDeployment(gomock.Any(), nil, orgId, depId, model.GetModeDefault).Return(deploymentSummary, nil, nil, nil, nil)

	cfg := new(platformorchestratorcp.RunnerConfiguration)
	require.NoError(t, cfg.FromK8sRunnerConfiguration(platformorchestratorcp.K8sRunnerConfiguration{
		Cluster: platformorchestratorcp.K8sRunnerK8sCluster{
			ClusterData: platformorchestratorcp.K8sRunnerK8sClusterClusterData{
				Server: "my-server",
			},
		},
		Job: platformorchestratorcp.K8sRunnerJobConfig{
			Namespace:      "platform-orchestrator-runner",
			ServiceAccount: "platform-orchestrator-runner",
		},
	}))

	internalRunner := platformorchestratorcp.InternalRunner{
		RunnerConfigurationSecret: platformorchestratorcp.ConfigurationSecret{Path: runnerCfgVaultPath, Version: runnerCfgVaultVersion},
		RunnerConfiguration:       *cfg,
	}

	cp.EXPECT().GetInternalRunnerWithResponse(gomock.Any(), orgId, runnerId).Return(
		&platformorchestratorcp.GetInternalRunnerResponse{
			HTTPResponse: &http.Response{StatusCode: http.StatusOK},
			JSON200:      &internalRunner,
		}, nil).Times(1)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockRunner := mockrunners.NewMockRunnerInterface(ctrl)
	mockRunnerFactory.EXPECT().CreateRunner(gomock.Any(), internalRunner, deploymentSummary).Return(mockRunner, nil)
	mockRunner.EXPECT().IsRunning(gomock.Any()).Return(false, nil)
	mockRunner.EXPECT().Start(gomock.Any()).Return(runners.ErrKubernetesAgentNotReachableRetry)

	err := h.Handle(t.Context(), zaptest.NewLogger(t), hmessaging.Delivery{Message: hmessaging.Message{Data: buildDepEvent(t, orgId, depId)}})

	require.Error(t, err)

	assert.Contains(t, err.Error(), "kubernetes agent temporary not reachable, will retry")
}

func TestHandle_start_runner_kubernetes_agent_not_reachable_tolerance_exceeded(t *testing.T) {
	h, db, cp, mockRunnerFactory, _ := prepUnitTest(t)

	// Deployment created 3 minutes ago (exceeds 120 second tolerance)
	deploymentSummary := &model.DeploymentSummary{
		OrgId:     orgId,
		ProjectId: projectId,
		EnvId:     envId,
		Id:        depId,
		RunnerId:  runnerId,
		Status:    model.DeploymentStatusExecuting,
		CreatedAt: time.Now().Add(-3 * time.Minute),
	}

	db.EXPECT().GetDeployment(gomock.Any(), nil, orgId, depId, model.GetModeDefault).Return(deploymentSummary, nil, nil, nil, nil)

	cfg := new(platformorchestratorcp.RunnerConfiguration)
	require.NoError(t, cfg.FromK8sRunnerConfiguration(platformorchestratorcp.K8sRunnerConfiguration{
		Cluster: platformorchestratorcp.K8sRunnerK8sCluster{
			ClusterData: platformorchestratorcp.K8sRunnerK8sClusterClusterData{
				Server: "my-server",
			},
		},
		Job: platformorchestratorcp.K8sRunnerJobConfig{
			Namespace:      "platform-orchestrator-runner",
			ServiceAccount: "platform-orchestrator-runner",
		},
	}))

	internalRunner := platformorchestratorcp.InternalRunner{
		Id:                        runnerId,
		RunnerConfigurationSecret: platformorchestratorcp.ConfigurationSecret{Path: runnerCfgVaultPath, Version: runnerCfgVaultVersion},
		RunnerConfiguration:       *cfg,
	}

	cp.EXPECT().GetInternalRunnerWithResponse(gomock.Any(), orgId, runnerId).Return(
		&platformorchestratorcp.GetInternalRunnerResponse{
			HTTPResponse: &http.Response{StatusCode: http.StatusOK},
			JSON200:      &internalRunner,
		}, nil).Times(1)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockRunner := mockrunners.NewMockRunnerInterface(ctrl)
	mockRunnerFactory.EXPECT().CreateRunner(gomock.Any(), internalRunner, deploymentSummary).Return(mockRunner, nil)
	mockRunner.EXPECT().IsRunning(gomock.Any()).Return(false, nil)
	mockRunner.EXPECT().Start(gomock.Any()).Return(runners.ErrKubernetesAgentNotReachableRetry)

	// An expired connectivity tolerance does not prove that the earlier launch failed.

	err := h.Handle(t.Context(), zaptest.NewLogger(t), hmessaging.Delivery{Message: hmessaging.Message{Data: buildDepEvent(t, orgId, depId)}})
	_, retry := hmessaging.AsRetryError(err)
	require.True(t, retry)
	require.ErrorContains(t, err, "Runner dispatch outcome is unresolved")
}

func TestRetainedDispatchFailsClosedWhenFeatureDisabled(t *testing.T) {
	for _, mode := range []model.DeploymentMode{model.DeploymentModeDeployPlan, model.DeploymentModeDeploy} {
		t.Run(string(mode), func(t *testing.T) {
			handler, _, _, _, _ := prepUnitTest(t)
			err := handler.handleInner(t.Context(), zaptest.NewLogger(t), &model.DeploymentSummary{Id: depId, Mode: mode, HasRetainedPlan: true})
			require.ErrorContains(t, err, "retained plan execution is disabled")
		})
	}
}

func TestNativeTargetRefusesAllV1WorkerBranchesBeforeEffects(t *testing.T) {
	for _, dep := range []model.DeploymentSummary{{}, {HasPipeline: true}, {HasNativeObservation: true}, {HasPipeline: true, HasNativeObservation: true}} {
		dep.NativeTarget = &platformorchestratorcp.NativeExecutionTargetReference{}
		handler := &CreateDepHandler{
			PipelineDispatch: func(context.Context, *model.DeploymentSummary) error {
				t.Fatal("must not invoke v1 pipeline")
				return nil
			},
			ObservationDispatch: func(context.Context, *model.DeploymentSummary) error {
				t.Fatal("must not invoke v1 observer")
				return nil
			},
		}
		require.ErrorContains(t, handler.handleInner(t.Context(), zaptest.NewLogger(t), &dep), "requires v2 dispatch")
	}
}

func TestNativePipelineRoutesOnlyToV2Dispatcher(t *testing.T) {
	for _, mode := range []model.DeploymentMode{model.DeploymentModeDeploy, model.DeploymentModeDeployPlan, model.DeploymentModeRollback, model.DeploymentModeDestroy} {
		t.Run(string(mode), func(t *testing.T) {
			dep := &model.DeploymentSummary{HasPipeline: true, Mode: mode, RunnerId: "site", NativeTarget: &platformorchestratorcp.NativeExecutionTargetReference{
				RunnerId: "site", RunnerUuid: uuid.New(), RuntimeVersion: platformorchestratorcp.NativeTargetRuntimeV2,
				PipelineVersion: platformorchestratorcp.NativeTargetPipelineV2, ToolsDigest: strings.Repeat("a", 64),
				StateBackendType: platformorchestratorcp.StateStorageTypeKubernetes, StateConfigurationDigest: strings.Repeat("b", 64),
			}}
			called := false
			handler := &CreateDepHandler{PipelineDispatch: func(_ context.Context, actual *model.DeploymentSummary) error {
				require.Same(t, dep, actual)
				called = true
				return nil
			}}
			require.NoError(t, handler.handleInner(t.Context(), zaptest.NewLogger(t), dep))
			require.True(t, called, "Native cannot reach the nil legacy factory")
		})
	}
}

func TestCreateReplayDoesNotConsultRunnerForDispatchWithNoRecordedVersion(t *testing.T) {
	controller := gomock.NewController(t)
	db := mockmodel.NewMockDatabaser(controller)
	publisher := new(hmessaging.RecordingPublisher)
	handler := &CreateDepHandler{db: db, publisher: publisher}
	deployment := &model.DeploymentSummary{Id: depId, OrgId: orgId, RunnerId: runnerId}
	db.EXPECT().GetDeploymentDispatchBudget(gomock.Any(), nil, depId).Return(model.DeploymentDispatchBudget{
		FirstAttemptAt: sql.NullTime{Time: time.Now(), Valid: true},
	}, nil)
	require.NoError(t, handler.handleInner(t.Context(), zaptest.NewLogger(t), deployment))
	require.Len(t, publisher.Messages(), 1)
	require.Equal(t, string(genevents.IoPlatformOrchestratorRunnerCheckStatus), publisher.Messages()[0].Subject)
}

func TestCreateReplayWithChangedRunnerConfigurationDoesNotLaunch(t *testing.T) {
	controller := gomock.NewController(t)
	db := mockmodel.NewMockDatabaser(controller)
	cp := mockplatformorchestratorcp.NewMockClientWithResponsesInterface(controller)
	publisher := new(hmessaging.RecordingPublisher)
	handler := &CreateDepHandler{db: db, publisher: publisher, controlPlaneClient: cp}
	deployment := &model.DeploymentSummary{Id: depId, OrgId: orgId, RunnerId: runnerId}
	id := uuid.New()
	runner := platformorchestratorcp.InternalRunner{Id: runnerId, Uuid: &id, UpdatedAt: time.Now()}
	db.EXPECT().GetDeploymentDispatchBudget(gomock.Any(), nil, depId).Return(model.DeploymentDispatchBudget{
		FirstAttemptAt:             sql.NullTime{Time: time.Now(), Valid: true},
		RunnerConfigurationVersion: sql.NullString{String: "previous:version", Valid: true},
	}, nil)
	cp.EXPECT().GetInternalRunnerWithResponse(gomock.Any(), orgId, runnerId).Return(&platformorchestratorcp.GetInternalRunnerResponse{
		HTTPResponse: &http.Response{StatusCode: http.StatusOK}, JSON200: &runner,
	}, nil)
	require.NoError(t, handler.handleInner(t.Context(), zaptest.NewLogger(t), deployment))
	require.Len(t, publisher.Messages(), 1)
	require.Equal(t, string(genevents.IoPlatformOrchestratorRunnerCheckStatus), publisher.Messages()[0].Subject)
}
