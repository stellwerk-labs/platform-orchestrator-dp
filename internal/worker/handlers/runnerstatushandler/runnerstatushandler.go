package runnerstatushandler

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/pkg/errors"
	"github.com/stellwerk-labs/golib/hlogger"
	"github.com/stellwerk-labs/golib/hmessaging"
	"github.com/stellwerk-labs/golib/hmessaging/reliableoutbox"
	"github.com/stellwerk-labs/golib/hstandardoutbox"
	platformorchestratorcp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	"go.uber.org/zap"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/events"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/opt"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/runners"

	"github.com/stellwerk-labs/platform-orchestrator-dp/shared/v3/genevents"
)

const (
	RetryInterval = 30 * time.Second
	// A dispatch deadline is a stop request, not proof of stop. Give the
	// reconciler time to outlive a long credential or control-plane outage.
	MaxDeliveries = int(24*time.Hour/RetryInterval) + 2
)

type RunnerStatusHandler struct {
	db                 model.Databaser
	publisher          hmessaging.Publisher
	controlPlaneClient platformorchestratorcp.ClientWithResponsesInterface
	runnerFactory      runners.RunnerFactory
}

func New(
	db model.Databaser,
	publisher hmessaging.Publisher,
	controlPlaneClient platformorchestratorcp.ClientWithResponsesInterface,
	runnerFactory runners.RunnerFactory,
) *RunnerStatusHandler {
	return &RunnerStatusHandler{
		db:                 db,
		publisher:          publisher,
		controlPlaneClient: controlPlaneClient,
		runnerFactory:      runnerFactory,
	}
}

func (h *RunnerStatusHandler) Handle(ctx context.Context, logger *zap.Logger, delivery hmessaging.Delivery) error {
	var body events.CloudEvent[genevents.RunnerStatusCheckData]
	if err := json.Unmarshal(delivery.Data, &body); err != nil {
		return hmessaging.NewTerminalError(errors.Wrap(err, "failed to unmarshal runner status check event"))
	}

	ids, ctx := hlogger.EnsurePlatformOrchestratorIdsOnCtx(ctx)
	ids.OrgId = body.Data.OrgId
	ids.DeployId = body.Data.DeploymentId.String()
	ids.RunnerId = body.Data.RunnerId
	logger = hlogger.TraceScopedLoggerFromCtx(logger, ctx).WithLazy(ids.AsLogField())

	deployment, _, _, _, err := h.db.GetDeployment(ctx, nil, body.Data.OrgId, body.Data.DeploymentId, model.GetModeDefault)
	if err != nil {
		if _, ok := model.IsErrNotFound(err); ok {
			logger.Info("deployment no longer exists, stopping status checks")
			return nil
		}
		return hmessaging.NewRetryErrorWithDelay(errors.Wrap(err, "failed to get deployment"), RetryInterval)
	}
	if deployment.Status == model.DeploymentStatusSucceeded || deployment.HasPipeline || deployment.HasNativeObservation {
		return nil
	}
	if deployment.RunnerId != body.Data.RunnerId {
		return hmessaging.NewTerminalError(errors.New("status check does not match the Deployment Runner"))
	}
	budget, err := h.db.GetDeploymentDispatchBudget(ctx, nil, deployment.Id)
	if err != nil {
		return retryStatusCheck("cannot read Runner dispatch budget")
	}
	if budget.CompletionReceivedAt.Valid || budget.RunnerStoppedAt.Valid {
		return nil
	}
	if !budget.FirstAttemptAt.Valid {
		if deployment.Status == model.DeploymentStatusExecuting {
			return retryStatusCheck("Runner dispatch has not started")
		}
		return nil
	}
	if !budget.Deadline.Valid {
		return hmessaging.NewTerminalError(errors.New("status check has no durable Runner dispatch budget"))
	}
	deployment.DispatchDeadline = budget.Deadline.Time
	executing := deployment.Status == model.DeploymentStatusExecuting
	if executing && model.RequiresEnvironmentLease(deployment.Mode) {
		if err := h.db.RenewDeploymentLease(ctx, nil, deployment.Id, model.DefaultEnvironmentLeaseTTL); err != nil {
			if _, conflict := model.IsErrConflict(err); !conflict {
				return retryStatusCheck("cannot renew deployment lease")
			}
			// A lost lease does not prove that the Runner stopped. Continue
			// reconciling; the executing Deployment itself prevents replacement.
			logger.Warn("deployment no longer owns its Environment lease")
		}
	}

	response, err := h.controlPlaneClient.GetInternalRunnerWithResponse(ctx, deployment.OrgId, deployment.RunnerId)
	if err != nil {
		return retryStatusCheck("cannot read Runner configuration")
	}
	if response.StatusCode() != http.StatusOK || response.JSON200 == nil {
		return retryStatusCheck(fmt.Sprintf("cannot read Runner configuration: HTTP %d", response.StatusCode()))
	}
	if !budget.RunnerConfigurationVersion.Valid || budget.RunnerConfigurationVersion.String != runners.ConfigurationVersion(*response.JSON200) {
		return retryStatusCheck("Runner configuration changed or was not recorded at dispatch")
	}
	runner, err := h.runnerFactory.CreateRunner(ctx, *response.JSON200, deployment)
	if err != nil {
		return retryStatusCheck("cannot initialize Runner status client")
	}
	status, err := runner.CheckStatus(ctx)
	if err != nil || status == nil {
		// Vault and upstream transport errors may include response payloads.
		return retryStatusCheck("cannot verify whether Runner has stopped")
	}
	if !status.StopConfirmed {
		return retryStatusCheck("Runner stop not confirmed")
	}
	if !executing {
		// A system force-failure is recorded separately from transport stop.
		// Confirming stop releases the retained fence/capacity without
		// rewriting the status or claiming an authenticated Runner result.
		tx, err := h.db.BeginTx(ctx, nil)
		if err != nil {
			return retryStatusCheck("cannot start Runner stop transaction")
		}
		defer func() { _ = tx.Rollback() }()
		if err := model.RecordRunnerTransportStop(ctx, tx, deployment.Id); err != nil {
			return retryStatusCheck("cannot record confirmed Runner stop")
		}
		if err := tx.Commit(); err != nil {
			return retryStatusCheck("cannot commit Runner stop transaction")
		}
		return nil
	}
	if !time.Now().Before(budget.Deadline.Time) {
		return h.failDeployment(ctx, logger, deployment, "deployment timeout - runner stopped without reporting results")
	}
	if status.IsStuck {
		return h.failDeployment(ctx, logger, deployment, "runner stopped unexpectedly")
	}
	return retryStatusCheck("Runner stopped, waiting for its result")
}

func retryStatusCheck(message string) error {
	return hmessaging.NewRetryErrorWithDelay(errors.New(message), RetryInterval)
}

func (h *RunnerStatusHandler) failDeployment(ctx context.Context, logger *zap.Logger, deployment *model.DeploymentSummary, statusMessage string) error {
	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return errors.Wrap(err, "failed to begin transaction")
	}
	defer func() {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			logger.Error("failed to rollback transaction", zap.Error(rollbackErr))
		}
	}()

	deployment, err = h.db.UpdateDeploymentStatusAndOutputs(ctx, tx, deployment.Id, model.UpdateDeploymentStatusAndOutputsParams{
		Status:           model.DeploymentStatusFailed,
		StatusMessage:    statusMessage,
		Metrics:          deployment.Metrics,
		ExpectedRevision: opt.Of(int64(deployment.Revision)),
	})
	if err != nil {
		return errors.Wrap(err, "failed to update deployment status")
	}
	if err := model.RecordRunnerTransportStop(ctx, tx, deployment.Id); err != nil {
		return errors.Wrap(err, "failed to record confirmed Runner stop")
	}
	if err := h.db.CreateDeploymentHistoryRecord(ctx, tx, deployment); err != nil {
		return errors.Wrap(err, "failed to create deployment history record")
	}
	messages, err := h.db.InsertPendingEventMessages(ctx, tx, []*hstandardoutbox.PendingEventMessage{{
		Subject: string(genevents.IoPlatformOrchestratorDeploymentUpdated),
		Payload: model.ConvertDeploymentToEventPayload(deployment),
	}})
	if err != nil {
		return errors.Wrap(err, "failed to insert pending event messages")
	}
	if err := tx.Commit(); err != nil {
		return errors.Wrap(err, "failed to commit transaction")
	}
	logger.Info("deployment completed", zap.String("status", string(model.DeploymentStatusFailed)), zap.String("status_message", statusMessage))
	reliableoutbox.OptimisticPublish(ctx, logger, h.db.AsReliableOutboxStore(), h.publisher, messages)
	return nil
}
