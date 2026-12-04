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

package preemption

import (
	"context"
	"iter"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/scheduler/preemption/classical"
	"sigs.k8s.io/kueue/pkg/scheduler/preemption/policy"
	"sigs.k8s.io/kueue/pkg/util/priority"
	"sigs.k8s.io/kueue/pkg/workload"
)

type candidateIterator interface {
	Reset()
	Next(borrow bool) (candidate *workload.Info, evictReason string, segment classical.Segment)
}

// classicalPreemptionStrategy implements a heuristic to find a minimal set of Workloads
// to preempt.
// The heuristic first removes candidates, in the input order, while their
// ClusterQueues are still borrowing resources and while the incoming Workload
// doesn't fit in the quota.
func classicalPreemptionStrategy(ctx context.Context, preemptor *Preemptor, preemptionCtx *preemptionCtx) iter.Seq[PreemptionStrategy] {
	log := log.FromContext(ctx)
	hierarchicalReclaimCtx := &classical.HierarchicalPreemptionCtx{
		Log:               log,
		Wl:                preemptionCtx.preemptor.Obj,
		Cq:                preemptionCtx.preemptorCQ,
		FrsNeedPreemption: preemptionCtx.frsNeedPreemption,
		Requests:          preemptionCtx.workloadUsage.Quota.Assigned,
		WorkloadOrdering:  preemptor.workloadOrdering,
	}
	candidatesGenerator := classical.NewCandidateIterator(
		hierarchicalReclaimCtx,
		preemptor.enabledAfs,
		preemptionCtx.frsNeedPreemption,
		preemptionCtx.snapshot,
		preemptor.clock,
		policy.CandidatesOrdering,
	)
	var bands *classicalBands
	var strategyOpts []strategyOption
	if features.Enabled(features.PartialPreemptionPriorityOrder) {
		bands = &classicalBands{log: log, segments: make(map[workload.Reference]classical.Segment)}
		strategyOpts = append(strategyOpts, withBands(&bandOrder{band: bands.band, isValid: bands.isValid}))
	}
	var attemptPossibleOpts []preemptionAttemptOpts
	borrowWithinCohortForbidden, _ := classical.IsBorrowingWithinCohortForbidden(preemptionCtx.preemptorCQ)
	// We have three types of candidates:
	// 1. Hierarchy candidates. Candidates over which the incoming workload has a
	//    hierarchical advantage (it is closer to the quota used by the candidate).
	//    We can preempt such candidates regardless of their priority.
	// 2. Priority candidates. Candidates over which there is no hiearchical advantage
	//    but the possibility to preempt is determined based on priorities.
	//    We respect the BorrowWithinCohort configuration only for these candidates.
	// 3. Same queue candidates.
	// We can only preempt a priority candidate with priority > MaxPriorityThreshold
	// if the target CQ is not borrowing (by the definition of the MaxPriorityThreshold).
	// We sometimes need to consider both options allowBorrowing = true and false
	// (because with false we have more candidates but cannot use borrowing).
	// The order in which the options are considered is arbitrary and the condition
	// in which we try allowBorrowing=false before true is to keep compatibility with
	// previous versions.
	switch {
	case candidatesGenerator.NoCandidateFromOtherQueues() || (borrowWithinCohortForbidden && !queueUnderNominalInResourcesNeedingPreemption(preemptionCtx)):
		attemptPossibleOpts = []preemptionAttemptOpts{{true}}
	case borrowWithinCohortForbidden && candidatesGenerator.NoCandidateForHierarchicalReclaim():
		attemptPossibleOpts = []preemptionAttemptOpts{{false}, {true}}
	default:
		attemptPossibleOpts = []preemptionAttemptOpts{{true}, {false}}
	}

	return func(yieldStrategy func(PreemptionStrategy) bool) {
		for _, opts := range attemptPossibleOpts {
			allowBorrowing := opts.borrowing
			candidateIter := func(yieldCandidate func(*Target) bool) {
				cont := iterateOverCandidates(ctx, preemptionCtx, candidatesGenerator, allowBorrowing, bands, yieldCandidate)
				if cont && features.Enabled(features.ConfigurablePreemptions) {
					preemptionCtx.configurableEvaluator.FindCandidates(
						preemptionCtx.snapshot,
						preemptionCtx.frsNeedPreemption,
						func() bool { return workloadQuotaFits(preemptionCtx, allowBorrowing) },
						yieldCandidate,
					)
				}
			}
			if !yieldStrategy(newPreemptionStrategy(candidateIter, allowBorrowing, preemptionCtx, strategyOpts...)) {
				return
			}
		}
	}
}

// classicalBands splits the classical candidates into bands for partial
// preemption.
//
// The band of a candidate is its segment in the candidate iterator and its
// priority. The iterator sorts each segment by CandidatesOrdering, so in a
// band the order of the candidates comes from the admission time and the UID.
// The Target does not tell the segment: its Reason is the same for a candidate
// with a hierarchical advantage and for a priority candidate that may only be
// preempted without borrowing. So the iterator gives the segment of each
// candidate, and a band never mixes two segments. The band does not use the
// LocalQueue usage of Admission Fair Sharing: it would put each LocalQueue into
// a band of its own.
type classicalBands struct {
	log logr.Logger
	// segments are the segments of the candidates that the iterator offered.
	segments map[workload.Reference]classical.Segment
}

// remember records the segment of a candidate that the iterator offered. It
// does nothing if b is nil.
func (b *classicalBands) remember(wl *workload.Info, segment classical.Segment) {
	if b == nil {
		return
	}
	b.segments[workload.Key(wl.Obj)] = segment
}

// band returns the band of the candidate. The candidates of PreemptionConfig
// rules come after the iterator, in one band.
func (b *classicalBands) band(t *Target) bandKey {
	if t.Reason == kueue.ConfigurablePreemptionReason {
		return bandKey{segment: -1}
	}
	return bandKey{segment: b.segments[workload.Key(t.WorkloadInfo.Obj)].Index, priority: priority.EffectivePriority(b.log, t.WorkloadInfo.Obj)}
}

// isValid tells whether the candidate is still valid in the snapshot as it is
// now, with the check of the iterator. A rule of a PreemptionConfig selects its
// candidates, so they are always valid.
func (b *classicalBands) isValid(t *Target) bool {
	return t.Reason == kueue.ConfigurablePreemptionReason || b.segments[workload.Key(t.WorkloadInfo.Obj)].IsValid()
}

func iterateOverCandidates(
	ctx context.Context,
	preemptionCtx *preemptionCtx,
	iterator candidateIterator,
	allowBorrowing bool,
	bands *classicalBands,
	yield func(*Target) bool,
) (cont bool) {
	yield = policy.YieldFromSnapshot(preemptionCtx.snapshot, yield)
	iterator.Reset()
	for candidateWl, reason, segment := iterator.Next(allowBorrowing); candidateWl != nil; candidateWl, reason, segment = iterator.Next(allowBorrowing) {
		bands.remember(candidateWl, segment)
		candidate := &Target{
			WorkloadInfo: candidateWl,
			Reason:       reason,
			WorkloadCq:   preemptionCtx.snapshot.ClusterQueue(candidateWl.ClusterQueue),
		}
		if !yield(candidate) {
			return
		}
	}
	return true
}
