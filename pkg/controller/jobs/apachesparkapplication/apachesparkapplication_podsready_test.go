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
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	sparkv1 "sigs.k8s.io/kueue/pkg/controller/jobs/apachesparkapplication/api/v1"
	"sigs.k8s.io/kueue/pkg/features"
)

// grantedWorkload returns a workload slice admitted with the given executors, or not admitted when
// granted < 0.
func grantedWorkload(granted int32) *kueue.Workload {
	wl := &kueue.Workload{Spec: kueue.WorkloadSpec{PodSets: []kueue.PodSet{
		{Name: driverPodSetName, Count: 1},
		{Name: executorPodSetName, Count: max(granted, 0)},
	}}}
	if granted >= 0 {
		wl.Status.Conditions = []metav1.Condition{
			{Type: kueue.WorkloadQuotaReserved, Status: metav1.ConditionTrue, Reason: "QuotaReserved"},
			{Type: kueue.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted"},
		}
		wl.Status.Admission = &kueue.Admission{PodSetAssignments: []kueue.PodSetAssignment{
			{Name: driverPodSetName, Count: new(int32(1))},
			{Name: executorPodSetName, Count: new(granted)},
		}}
	}
	return wl
}

// onAttempt puts the application on attempt 1, after one restart, and records startedAttempt in
// executorsStartedAttemptAnnotation unless it is empty.
func onAttempt(job *SparkApplication, startedAttempt string) {
	job.Status.CurrentAttemptSummary = &sparkv1.ApplicationAttemptSummary{AttemptInfo: &sparkv1.AttemptInfo{ID: 1, RestartCounter: 1}}
	if startedAttempt != "" {
		job.Annotations[executorsStartedAttemptAnnotation] = startedAttempt
	}
}

// TestPodsReadyDynamicAllocation covers the PodsReady floor of an elastic application with Dynamic
// Allocation: the initial executors, capped at the grant, until executorsStartedAttemptAnnotation
// records the current attempt, and then minExecutors.
func TestPodsReadyDynamicAllocation(t *testing.T) {
	// initial 4 (initialExecutors), min 1, max 8
	da := map[string]string{
		"spark.executor.instances":                 "2",
		"spark.dynamicAllocation.initialExecutors": "4",
		"spark.dynamicAllocation.minExecutors":     "1",
		"spark.dynamicAllocation.maxExecutors":     "8",
	}
	cases := map[string]struct {
		gateOff    bool
		notElastic bool
		conf       map[string]string
		state      sparkv1.ApplicationStateSummary
		ready      *int32
		running    int // RUNNING entries of status.executorState, for an operator without readyExecutors
		granted    int32
		// started is the attempt recorded in executorsStartedAttemptAnnotation: "1" (this one), "0"
		// (the previous one) or "" (none)
		started string
		want    bool
	}{
		"gate off: the operator's healthy states, as before": {
			gateOff: true, conf: da, state: sparkv1.RunningHealthy, granted: 4, want: true,
		},
		"not elastic: the operator's healthy states, as before": {
			notElastic: true, conf: da, state: sparkv1.DriverReady, ready: new(int32(4)), granted: 4, want: false,
		},
		"driver not ready yet": {
			conf: da, state: sparkv1.DriverStarted, ready: new(int32(4)), granted: 4, want: false,
		},
		"starting: fewer than the initial executors": {
			conf: da, state: sparkv1.RunningHealthy, ready: new(int32(3)), granted: 4, want: false,
		},
		"starting: the initial executors": {
			conf: da, state: sparkv1.RunningHealthy, ready: new(int32(4)), granted: 4, want: true,
		},
		"starting: granted fewer than the initial executors": {
			conf: da, state: sparkv1.RunningHealthy, ready: new(int32(2)), granted: 2, want: true,
		},
		"starting: granted more than the initial executors": {
			conf: da, state: sparkv1.RunningHealthy, ready: new(int32(4)), granted: 6, want: true,
		},
		// The operator reports InitializedBelowThresholdExecutors below its own instanceConfig
		// threshold; Kueue's floor is the grant, so the driver being ready there is enough
		"starting below the operator's threshold, at the grant": {
			conf: da, state: sparkv1.InitializedBelowThresholdExecutors, ready: new(int32(2)), granted: 2, want: true,
		},
		"started in this attempt: minExecutors is the floor": {
			conf: da, state: sparkv1.RunningHealthy, ready: new(int32(1)), granted: 6, started: "1", want: true,
		},
		"started in this attempt: below minExecutors": {
			conf: da, state: sparkv1.RunningWithBelowThresholdExecutors, ready: new(int32(0)), granted: 4, started: "1", want: false,
		},
		"started in a previous attempt: the initial executors again": {
			conf: da, state: sparkv1.RunningHealthy, ready: new(int32(1)), granted: 4, started: "0", want: false,
		},
		"without minExecutors, started: the driver ready is enough": {
			conf: map[string]string{"spark.dynamicAllocation.initialExecutors": "4"}, state: sparkv1.RunningHealthy,
			granted: 4, started: "1", want: true,
		},
		"an operator without readyExecutors: RUNNING executor states": {
			conf: da, state: sparkv1.RunningHealthy, running: 4, granted: 4, want: true,
		},
		"not admitted: the initial executors": {
			conf: da, state: sparkv1.RunningHealthy, ready: new(int32(2)), granted: -1, want: false,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.ElasticJobsViaWorkloadSlicesForApacheSparkApplication, !tc.gateOff)
			states := make([]sparkv1.ExecutorState, tc.running)
			for i := range states {
				states[i] = sparkv1.ExecutorStateRunning
			}
			job := elasticAppWithState(daSpec(tc.conf), tc.state, executors(states...))
			if tc.notElastic {
				job.Annotations = map[string]string{}
			}
			job.Status.ReadyExecutors = tc.ready
			onAttempt(job, tc.started)
			if got := job.PodsReady(t.Context(), nil, jobframework.WithWorkload(grantedWorkload(tc.granted))); got != tc.want {
				t.Errorf("PodsReady() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestGetCustomAnnotations(t *testing.T) {
	da := map[string]string{"spark.dynamicAllocation.initialExecutors": "4", "spark.dynamicAllocation.minExecutors": "1"}
	started := map[string]string{executorsStartedAttemptAnnotation: "1"}
	cases := map[string]struct {
		gateOff    bool
		notElastic bool
		state      sparkv1.ApplicationStateSummary
		ready      *int32
		// conf replaces da; active and maxID are status.activeExecutors and status.maxExecutorId,
		// unset when nil
		conf     map[string]string
		active   *int32
		maxID    *int64
		recorded string
		want     map[string]string
	}{
		"gate off: nothing": {
			gateOff: true, state: sparkv1.RunningHealthy, ready: new(int32(4)),
		},
		"not elastic: nothing": {
			notElastic: true, state: sparkv1.RunningHealthy, ready: new(int32(4)),
		},
		"driver not ready: nothing": {
			state: sparkv1.DriverStarted, ready: new(int32(4)),
		},
		"fewer than the initial executors ready: nothing": {
			state: sparkv1.RunningHealthy, ready: new(int32(3)),
		},
		"the initial executors ready: the attempt": {
			state: sparkv1.RunningHealthy, ready: new(int32(4)), want: started,
		},
		"a previous attempt recorded: the current one once its initial executors are ready": {
			state: sparkv1.RunningHealthy, ready: new(int32(4)), recorded: "0", want: started,
		},
		"a previous attempt recorded, the current one starting: nothing": {
			state: sparkv1.RunningHealthy, ready: new(int32(2)), recorded: "0",
		},
		"the attempt already recorded: nothing": {
			state: sparkv1.RunningHealthy, ready: new(int32(1)), recorded: "1",
		},
		// The driver can lower its target before it creates its starting executors
		"ramping up, fewer created than the starting executors: waits for them": {
			state: sparkv1.RunningHealthy, ready: new(int32(2)), active: new(int32(2)), maxID: new(int64(2)),
		},
		"target lowered before the starting executors were all created: recorded once the executors kept are ready": {
			state: sparkv1.RunningHealthy, ready: new(int32(1)), active: new(int32(1)), maxID: new(int64(2)), want: started,
		},
		"running at an upgrade, scaled below its starting executors: recorded once those it keeps are ready": {
			state: sparkv1.RunningHealthy, ready: new(int32(2)), active: new(int32(2)), maxID: new(int64(4)), want: started,
		},
		"running at an upgrade, one of those it keeps not ready yet: waits": {
			state: sparkv1.RunningHealthy, ready: new(int32(1)), active: new(int32(2)), maxID: new(int64(4)),
		},
		"starting executors above maxExecutors: capped": {
			state: sparkv1.RunningHealthy, ready: new(int32(3)),
			conf: map[string]string{"spark.dynamicAllocation.initialExecutors": "6", "spark.dynamicAllocation.minExecutors": "1", "spark.dynamicAllocation.maxExecutors": "3"},
			want: started,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.ElasticJobsViaWorkloadSlicesForApacheSparkApplication, !tc.gateOff)
			conf := da
			if tc.conf != nil {
				conf = tc.conf
			}
			job := elasticAppWithState(daSpec(conf), tc.state, nil)
			if tc.notElastic {
				job.Annotations = map[string]string{}
			}
			job.Status.ReadyExecutors = tc.ready
			job.Status.ActiveExecutors = tc.active
			job.Status.MaxExecutorID = tc.maxID
			onAttempt(job, tc.recorded)
			got, err := job.GetCustomAnnotations(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tc.want, got, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("GetCustomAnnotations() (-want +got):\n%s", diff)
			}
		})
	}
}
