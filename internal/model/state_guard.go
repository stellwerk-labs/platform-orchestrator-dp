package model

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"
)

// The state guard is a built-in pipeline step that only a native agent
// announcing StateGuardCapability runs. It holds an apply for a human approval
// when the state the agent is about to write is empty although the platform
// recorded resources for the Environment.
const (
	StateGuardTool       = "state-guard"
	StateGuardCapability = "state.guard.v1"
)

// StateGuardStep finds a pipeline's state guard step.
func StateGuardStep(steps []PipelineStep) (PipelineStep, bool) {
	for _, step := range steps {
		if step.ToolID == StateGuardTool {
			return step, true
		}
	}
	return PipelineStep{}, false
}

// RecordedStateResources reports whether the Environment's most recent
// succeeded deploy, rollback or destroy Deployment, other than current, left
// resource nodes; a destroy records none. A late successful Runner result
// counts as success. Failed attempts do not: their effect is unknown.
func RecordedStateResources(ctx context.Context, tx Tx, environment, current uuid.UUID) (bool, error) {
	var recorded bool
	err := tx.QueryRowContext(ctx, `SELECT d.mode<>'destroy' AND COALESCE((d.metrics->>'resource_nodes')::int,0)>0 FROM deployments d
 WHERE d.de_id=$1 AND d.id<>$2 AND d.mode IN ('deploy','rollback','destroy') AND (d.status='succeeded'
 OR EXISTS(SELECT 1 FROM deployment_late_runner_results l WHERE l.deployment_id=d.id AND l.result_status='success'))
 ORDER BY d.created_at DESC LIMIT 1`, environment, current).Scan(&recorded)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return recorded, err
}
