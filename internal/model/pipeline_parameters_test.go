package model

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPipelineStepParametersCanonicalizeWithoutChangingValues(t *testing.T) {
	for _, test := range []struct {
		input string
		want  json.RawMessage
	}{
		{`{"id":"pre","tool_id":"curl","phase":"pre_plan"}`, nil},
		{`{"id":"pre","tool_id":"curl","phase":"pre_plan","parameters":null}`, json.RawMessage("null")},
		{`{"id":"pre","tool_id":"curl","phase":"pre_plan","parameters":{ }}`, json.RawMessage("{}")},
		{`{"id":"pre","tool_id":"curl","phase":"pre_plan","parameters": {"url":"https://example.test","number":9007199254740993,"timeout_seconds":5,"query":{"z":"/deployment/id","a":"/manifest/workloads"}}}`,
			json.RawMessage(`{"number":9007199254740993,"query":{"a":"/manifest/workloads","z":"/deployment/id"},"timeout_seconds":5,"url":"https://example.test"}`)},
	} {
		var step PipelineStep
		require.NoError(t, json.Unmarshal([]byte(test.input), &step))
		require.Equal(t, "pre", step.ID)
		require.Equal(t, "curl", step.ToolID)
		require.Equal(t, "pre_plan", step.Phase)
		require.Equal(t, test.want, step.Parameters)
	}
}
