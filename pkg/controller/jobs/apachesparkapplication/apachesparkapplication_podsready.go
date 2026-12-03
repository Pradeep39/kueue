/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package apachesparkapplication

import (
	"context"
	"slices"
	"strconv"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	sparkv1 "sigs.k8s.io/kueue/pkg/controller/jobs/apachesparkapplication/api/v1"
	"sigs.k8s.io/kueue/pkg/workload"
)

// executorsStartedAttemptAnnotation records the attempt of an elastic application whose executors
// have started (see executorsStartTarget), as the built-in Kubeflow SparkApplication integration
// records the submission in kueue.x-k8s.io/spark-executors-started-submission.
// GetCustomAnnotations writes it; expectedExecutors reads it.
const executorsStartedAttemptAnnotation = "kueue.x-k8s.io/spark-executors-started-attempt"

// driverReadyStates are the states in which the driver of the current attempt runs and is ready.
var driverReadyStates = []sparkv1.ApplicationStateSummary{
	sparkv1.DriverReady,
	sparkv1.InitializedBelowThresholdExecutors,
	sparkv1.RunningHealthy,
	sparkv1.RunningWithPartialCapacity,
	sparkv1.RunningWithBelowThresholdExecutors,
}

var _ jobframework.JobWithCustomAnnotations = (*SparkApplication)(nil)

// PodsReady reports whether the application's pods are ready.
//
// An elastic application with Dynamic Allocation is ready when its driver is ready and at least
// expectedExecutors executors are: status.readyExecutors, the running and ready executor pods of
// the current attempt that are not being deleted, or, from an operator which does not record it,
// the RUNNING entries of status.executorState.
//
// Any other application is ready once the operator reports it running with at least
// instanceConfig.minExecutors ready executors (RunningHealthy or RunningWithPartialCapacity).
func (j *SparkApplication) PodsReady(ctx context.Context, _ client.Client, options ...jobframework.PodsReadyOption) bool {
	if !isAnElasticJob(j.SparkApplication) || !j.dynamicAllocationEnabled() {
		return slices.Contains(healthyStates, j.Status.CurrentState.CurrentStateSummary)
	}
	if !j.driverReady() {
		return false
	}
	expected, err := j.expectedExecutors(jobframework.PodsReadyWorkload(options...))
	if err != nil {
		ctrl.LoggerFrom(ctx).V(2).Info("Cannot resolve the executors PodsReady expects", "error", err)
		return false
	}
	return expected == 0 || j.numReadyExecutors() >= expected
}

// numReadyExecutors returns the ready executors of the current attempt: status.readyExecutors, or a
// count of the RUNNING entries of status.executorState from an operator which does not record it.
func (j *SparkApplication) numReadyExecutors() int32 {
	if j.Status.ReadyExecutors != nil {
		return *j.Status.ReadyExecutors
	}
	var count int32
	for _, st := range j.Status.ExecutorState {
		if st == sparkv1.ExecutorStateRunning {
			count++
		}
	}
	return count
}

// expectedExecutors returns the executors that must be ready for PodsReady in the workload slice
// wl. The driver starts with its initial executors, and they must be ready, capped at the grant: a
// lower target shrinks the slice, and a first slice created while the driver already runs can be
// sized above them. Once they have been in the current attempt (see executorsStarted), Spark can
// scale down to minExecutors, 0 if unset.
func (j *SparkApplication) expectedExecutors(wl *kueue.Workload) (int32, error) {
	if j.executorsStarted() {
		n, _, err := j.dynamicAllocationCount("minExecutors")
		return n, err
	}
	initial, err := j.initialExecutorCount()
	if err != nil {
		return 0, err
	}
	if wl != nil && workload.IsAdmitted(wl) {
		if granted, ok := workload.ExtractGrantedPodSetCounts(wl)[kueue.NewPodSetReference(executorPodSetName)]; ok {
			return min(initial, granted), nil
		}
	}
	return initial, nil
}

// executorsStarted reports whether the executors of the current attempt have started:
// executorsStartedAttemptAnnotation records the attempt. Recording it per attempt, rather than
// reading the workload slices' PodsReady conditions, holds a restarted attempt's driver on the
// executors it starts with, whether it keeps the workload slice or gets a new one.
func (j *SparkApplication) executorsStarted() bool {
	attempt, ok := j.currentAttempt()
	return ok && j.Annotations[executorsStartedAttemptAnnotation] == attempt
}

// currentAttempt returns the ID of the current attempt, once the operator reports it.
func (j *SparkApplication) currentAttempt() (string, bool) {
	if a := j.Status.CurrentAttemptSummary; a != nil && a.AttemptInfo != nil {
		return strconv.FormatInt(a.AttemptInfo.ID, 10), true
	}
	return "", false
}

// GetCustomAnnotations implements jobframework.JobWithCustomAnnotations. For an elastic application
// with Dynamic Allocation, it records in executorsStartedAttemptAnnotation that the executors of
// the current attempt have started, once its driver is ready and executorsStartTarget executors
// are, for PodsReady.
func (j *SparkApplication) GetCustomAnnotations(context.Context, client.Client) (map[string]string, error) {
	if !isAnElasticJob(j.SparkApplication) || !j.dynamicAllocationEnabled() || j.executorsStarted() || !j.driverReady() {
		return nil, nil
	}
	attempt, ok := j.currentAttempt()
	if !ok {
		return nil, nil
	}
	target, err := j.executorsStartTarget()
	if err != nil || j.numReadyExecutors() < target {
		return nil, nil
	}
	return map[string]string{executorsStartedAttemptAnnotation: attempt}, nil
}

// executorsStartTarget returns how many executors of the current attempt must be ready to record
// that they have started: the starting executors (see initialExecutorCount), or fewer once the
// driver has lowered its target before creating them all, as the executor PodSet then follows it.
// The driver creates its starting executors in batches: while it has created fewer than them and
// has stopped none, it is still ramping up. Spark never reuses an executor ID within an attempt, so
// the executor sequence (status.maxExecutorId) is the executors the driver has created, and it
// stops an executor only after lowering its target. So an application running at an upgrade, which
// has no record yet, is recorded once the executors it keeps are ready.
func (j *SparkApplication) executorsStartTarget() (int32, error) {
	starting, err := j.initialExecutorCount()
	if err != nil {
		return 0, err
	}
	if !j.hasExecutors() {
		return starting, nil
	}
	created, active := j.executorSequence(), j.numActiveExecutors()
	if created < int64(starting) && created <= int64(active) {
		return starting, nil
	}
	kept, err := j.clampToDynamicAllocationBounds(active)
	if err != nil {
		return 0, err
	}
	return min(starting, kept), nil
}

// driverReady reports whether the driver of the current attempt runs and is ready, so that the
// status counts belong to it.
func (j *SparkApplication) driverReady() bool {
	return slices.Contains(driverReadyStates, j.Status.CurrentState.CurrentStateSummary)
}
