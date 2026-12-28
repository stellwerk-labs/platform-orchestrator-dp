package kubernetes

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/pkg/errors"
	platformorchestratorcp "github.com/stellwerk-labs/platform-orchestrator-cp/shared/v3/genclient"
	v1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/model"
	"github.com/stellwerk-labs/platform-orchestrator-dp/internal/runners/runnercommon"
)

const (
	DefaultMemoryRequest = "1Gi"
	RunnerContainerName  = "main"
	DefaultRunnerJobTTL  = time.Minute * 60
	TofuDirMountPath     = "/opt/runner/tofu"
	TofuDirVolumeName    = "tofu"
)

type kubernetesClient struct {
	client kubernetes.Interface
}

func NewKubernetesClient(client kubernetes.Interface) KubernetesInterface {
	return &kubernetesClient{
		client: client,
	}
}

// deploymentJob verifies an immutable part of the Pod template. A Job name by
// itself does not identify its owner, and an unrelated Job's terminal condition
// cannot release this Deployment's Runner ownership.
func (c *kubernetesClient) deploymentJob(ctx context.Context, namespace, deploymentID string) (*v1.Job, error) {
	job, err := c.client.BatchV1().Jobs(namespace).Get(ctx, deploymentID, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to retrieve job")
	}
	for _, container := range job.Spec.Template.Spec.Containers {
		if container.Name != RunnerContainerName {
			continue
		}
		var matches int
		for _, env := range container.Env {
			if env.Name != "DEPLOYMENT_ID" {
				continue
			}
			if env.Value != deploymentID || env.ValueFrom != nil {
				return nil, errors.New("Job Pod template does not identify this Deployment")
			}
			matches++
		}
		if matches == 1 {
			return job, nil
		}
	}
	return nil, errors.New("Job Pod template does not identify this Deployment")
}

func (c *kubernetesClient) IsJobRunning(ctx context.Context, namespace string, jobName string) (bool, error) {
	job, err := c.deploymentJob(ctx, namespace, jobName)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return job != nil, err
}

func (c *kubernetesClient) CreateJob(ctx context.Context, jobCfg platformorchestratorcp.K8sRunnerJobConfig, runnerImage, metadataOutputKey string, d *model.DeploymentSummary, gatewayConfigurations ...runnercommon.GatewayConfiguration) (*v1.Job, error) {
	jobSpec, err := GetJobSpec(ctx, jobCfg, runnerImage, metadataOutputKey, d, gatewayConfigurations...)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get job spec")
	}
	job, err := c.client.BatchV1().Jobs(jobCfg.Namespace).Create(ctx, &v1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      d.Id.String(),
			Namespace: jobCfg.Namespace,
		},
		Spec: *jobSpec,
	}, metav1.CreateOptions{})
	if k8serrors.IsAlreadyExists(err) {
		return c.deploymentJob(ctx, jobCfg.Namespace, d.Id.String())
	}
	return job, err
}

// ExpireJob requests controller-managed termination by shrinking the lifetime
// to the shortest valid value. A subsequent Job condition confirms stop.
func (c *kubernetesClient) ExpireJob(ctx context.Context, namespace, jobName string) error {
	job, err := c.deploymentJob(ctx, namespace, jobName)
	if err != nil {
		return err
	}
	patch, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": job.UID},
		{"op": "add", "path": "/spec/activeDeadlineSeconds", "value": 1},
	})
	if err != nil {
		return err
	}
	_, err = c.client.BatchV1().Jobs(namespace).Patch(ctx, jobName, types.JSONPatchType, patch, metav1.PatchOptions{})
	return err
}

func (c *kubernetesClient) CheckJobStatus(ctx context.Context, namespace string, jobName string) (*v1.JobStatus, error) {
	job, err := c.deploymentJob(ctx, namespace, jobName)
	if err != nil {
		return nil, err
	}
	if TerminalJobCondition(&job.Status) != nil {
		pods, err := c.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: "job-name=" + jobName})
		if err != nil {
			return nil, errors.Wrap(err, "failed to verify Job Pod termination")
		}
		for _, pod := range pods.Items {
			if pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded {
				return nil, errors.New("Runner Job still has a non-terminal Pod")
			}
		}
	}
	return &job.Status, nil
}

func TerminalJobCondition(status *v1.JobStatus) *v1.JobCondition {
	for _, condition := range status.Conditions {
		if condition.Status == corev1.ConditionTrue && (condition.Type == v1.JobComplete || condition.Type == v1.JobFailed) {
			return &condition
		}
	}
	return nil
}

func (c *kubernetesClient) GetObjectWarningEvents(ctx context.Context, namespace string, objName string) ([]string, error) {
	eventList, err := c.client.CoreV1().Events(namespace).List(ctx, metav1.ListOptions{
		FieldSelector: fmt.Sprintf("involvedObject.name=%s", objName),
	})
	if err != nil {
		if k8serrors.IsForbidden(err) {
			return nil, ErrK8sActionForbidden
		}
		return nil, errors.Wrapf(err, "failed to retrieve events for object %q", objName)
	}

	slices.SortFunc(eventList.Items, func(event1, event2 corev1.Event) int {
		return cmp.Compare(event2.CreationTimestamp.Unix(), event1.CreationTimestamp.Unix())
	})
	var warnings []string
	for _, event := range eventList.Items {
		if event.Type == corev1.EventTypeWarning {
			warnings = append(warnings, fmt.Sprintf("%s - %s - %s", event.CreationTimestamp.UTC(), event.Reason, event.Message))
		}
	}
	return warnings, nil
}

func (c *kubernetesClient) GetPodJob(ctx context.Context, namespace, jobName string) (*corev1.Pod, error) {
	if podList, err := c.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("job-name=%s", jobName),
	}); err != nil {
		if k8serrors.IsForbidden(err) {
			return nil, ErrK8sActionForbidden
		} else if k8serrors.IsNotFound(err) {
			return nil, ErrNotFound
		}
		return nil, errors.Wrapf(err, "failed to list pods for job '%s'", jobName)
	} else {
		if podList == nil || len(podList.Items) == 0 {
			return nil, ErrNotFound
		}
		// We expect only one pod per job
		return &podList.Items[0], nil
	}
}
