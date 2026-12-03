package model

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestPipelineStrategiesPreserveExplicitPlan(t *testing.T) {
	for _, mode := range []DeploymentMode{DeploymentModeDeploy, DeploymentModeRollback} {
		definition, err := ResolvePipeline(nil, mode)
		require.NoError(t, err)
		require.Equal(t, "apply", definition.Strategy)
		require.Empty(t, definition.Steps)
	}
	for _, mode := range []DeploymentMode{DeploymentModeDeployPlan, DeploymentModeRollbackPlan} {
		definition, err := ResolvePipeline(nil, mode)
		require.NoError(t, err)
		require.Equal(t, "plan", definition.Strategy)
		_, err = ResolvePipeline(&PipelineSelection{ID: PipelineReviewed, Version: 1}, mode)
		require.ErrorContains(t, err, "manual Plan")
	}
	definition, err := ResolvePipeline(nil, DeploymentModeDestroy)
	require.NoError(t, err)
	require.Equal(t, "destroy", definition.Strategy)
	_, err = ResolvePipeline(nil, DeploymentModeObservation)
	require.ErrorContains(t, err, "observations")
	_, err = ResolvePipeline(&PipelineSelection{ID: PipelineDefault, Version: 3}, DeploymentModeDeploy)
	require.ErrorContains(t, err, "unknown pipeline version")
}

// The guard holds only a direct apply or destroy, which StateGuardHolds
// decides from the strategy, so a Plan keeps the step like a recipe Plan.
func TestDefaultVersionTwoAddsTheStateGuard(t *testing.T) {
	guard := PipelineStep{ID: StateGuardTool, ToolID: StateGuardTool, Phase: "pre_plan", Parameters: []byte(`{}`)}
	for mode, holds := range map[DeploymentMode]bool{
		DeploymentModeDeploy: true, DeploymentModeRollback: true, DeploymentModeDestroy: true,
		DeploymentModeDeployPlan: false, DeploymentModeRollbackPlan: false,
	} {
		definition, err := ResolvePipeline(DefaultPipeline(true), mode)
		require.NoError(t, err)
		require.Equal(t, []PipelineStep{guard}, definition.Steps, mode)
		_, held := StateGuardHolds(*definition)
		require.Equal(t, holds, held, mode)
		unguarded, err := ResolvePipeline(DefaultPipeline(false), mode)
		require.NoError(t, err)
		require.Empty(t, unguarded.Steps, mode)
	}
}
