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

package classical

import (
	"slices"
	"sort"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/resources"
	"sigs.k8s.io/kueue/pkg/workload"
)

// CandidateIterator is the common interface for iterating over preemption
// candidates. Two implementations exist: the flat-list iterator and the
// cache-based segment/bucket iterator.
type CandidateIterator interface {
	NoCandidateFromOtherQueues() bool
	NoCandidateForHierarchicalReclaim() bool
	Reset()
	Next(borrow bool) (*workload.Info, string, Segment)
}

// Segment is the segment of the candidate order in which an iterator found a
// candidate.
type Segment struct {
	// Index is the position of the segment in the order of the iterator.
	Index int
	// cq is the ClusterQueue of the candidate, nil for the ClusterQueue of the
	// preemptor.
	cq                *schdcache.ClusterQueueSnapshot
	lca               *schdcache.CohortSnapshot
	frsNeedPreemption sets.Set[resources.FlavorResource]
}

// IsValid tells whether a candidate of the segment is still valid in the
// snapshot as it is now. It does the check that the iterator does on the
// snapshot when it offers a candidate: a candidate of another ClusterQueue is
// valid while its ClusterQueue, and each cohort between it and the lca,
// borrow.
func (s Segment) IsValid() bool {
	return s.cq == nil || !isAnyNodeBelowAncestorWithinNominal(s.cq, s.lca, s.frsNeedPreemption)
}

type candidateIterator struct {
	candidates                        []*candidateElem
	runIndex                          int
	frsNeedPreemption                 sets.Set[resources.FlavorResource]
	snapshot                          *schdcache.Snapshot
	noCandidateFromOtherQueues        bool
	noCandidateForHierarchicalReclaim bool
	hierarchicalReclaimCtx            *HierarchicalPreemptionCtx
}

func (c *candidateIterator) NoCandidateFromOtherQueues() bool {
	return c.noCandidateFromOtherQueues
}

func (c *candidateIterator) NoCandidateForHierarchicalReclaim() bool {
	return c.noCandidateForHierarchicalReclaim
}

type candidateElem struct {
	wl *workload.Info
	// lca of this queue and cq (queue to which the new workload is submitted)
	lca *schdcache.CohortSnapshot
	// candidates above priority threshold cannot be preempted if at the same time
	// cq would borrow from other queues/cohorts
	preemptionVariant preemptionVariant
	// segment is the index of the segment of the candidate in the order.
	segment int
}

func WorkloadUsesResources(wl *workload.Info, frsNeedPreemption sets.Set[resources.FlavorResource]) bool {
	for _, ps := range wl.TotalRequests {
		for res, flv := range ps.Flavors {
			if frsNeedPreemption.Has(resources.FlavorResource{Flavor: flv, Resource: res}) {
				return true
			}
		}
	}
	return false
}

// assume a prefix of the elements has condition WorkloadEvicted = true
func splitEvicted(workloads []*candidateElem) ([]*candidateElem, []*candidateElem) {
	firstFalse := sort.Search(len(workloads), func(i int) bool {
		return !workload.IsEvicted(workloads[i].wl.Obj)
	})
	return workloads[:firstFalse], workloads[firstFalse:]
}

// NewCandidateIterator creates a new iterator that yields candidate workloads for preemption
// The iterator can be used to perform two independent runs over the list of candidates:
// with and without borrowing. The runs are independent which means that the same candidates
// might be returned for both, but note that the candidates with borrowing are a subset of
// candidates without borrowing.
func NewCandidateIterator(
	hierarchicalReclaimCtx *HierarchicalPreemptionCtx,
	enabledAfs bool,
	frsNeedPreemption sets.Set[resources.FlavorResource],
	snapshot *schdcache.Snapshot,
	clock clock.Clock,
	ordering func(logr.Logger, bool, *workload.Info, *workload.Info, kueue.ClusterQueueReference, time.Time) int,
) CandidateIterator {
	if features.Enabled(features.ClassicalPreemptionCandidateOrderCache) {
		return newCacheCandidateIterator(hierarchicalReclaimCtx, enabledAfs, frsNeedPreemption, snapshot, clock, ordering)
	}
	return newCandidateIterator(hierarchicalReclaimCtx, enabledAfs, frsNeedPreemption, snapshot, clock, ordering)
}

func newCandidateIterator(
	hierarchicalReclaimCtx *HierarchicalPreemptionCtx,
	enabledAfs bool,
	frsNeedPreemption sets.Set[resources.FlavorResource],
	snapshot *schdcache.Snapshot,
	clock clock.Clock,
	ordering func(logr.Logger, bool, *workload.Info, *workload.Info, kueue.ClusterQueueReference, time.Time) int,
) *candidateIterator {
	sameQueueCandidates := collectSameQueueCandidates(hierarchicalReclaimCtx)
	hierarchyCandidates, priorityCandidates := collectCandidatesForHierarchicalReclaim(hierarchicalReclaimCtx)
	slices.SortFunc(sameQueueCandidates, func(a, b *candidateElem) int {
		return ordering(hierarchicalReclaimCtx.Log, enabledAfs, a.wl, b.wl, hierarchicalReclaimCtx.Cq.Name, clock.Now())
	})
	slices.SortFunc(priorityCandidates, func(a, b *candidateElem) int {
		return ordering(hierarchicalReclaimCtx.Log, enabledAfs, a.wl, b.wl, hierarchicalReclaimCtx.Cq.Name, clock.Now())
	})
	slices.SortFunc(hierarchyCandidates, func(a, b *candidateElem) int {
		return ordering(hierarchicalReclaimCtx.Log, enabledAfs, a.wl, b.wl, hierarchicalReclaimCtx.Cq.Name, clock.Now())
	})

	evictedHierarchicalReclaimCandidates, nonEvictedHierarchicalReclaimCandidates := splitEvicted(hierarchyCandidates)
	evictedSTCandidates, nonEvictedSTCandidates := splitEvicted(priorityCandidates)
	evictedSameQueueCandidates, nonEvictedSameQueueCandidates := splitEvicted(sameQueueCandidates)
	allCandidates := make([]*candidateElem, 0, len(hierarchyCandidates)+len(priorityCandidates)+len(sameQueueCandidates))
	for segment, candidates := range [numSegments][]*candidateElem{
		evictedHierarchicalReclaimCandidates, evictedSTCandidates, evictedSameQueueCandidates,
		nonEvictedHierarchicalReclaimCandidates, nonEvictedSTCandidates, nonEvictedSameQueueCandidates,
	} {
		for _, candidate := range candidates {
			candidate.segment = segment
		}
		allCandidates = append(allCandidates, candidates...)
	}
	return &candidateIterator{
		runIndex:                          0,
		frsNeedPreemption:                 frsNeedPreemption,
		snapshot:                          snapshot,
		candidates:                        allCandidates,
		noCandidateFromOtherQueues:        len(hierarchyCandidates) == 0 && len(priorityCandidates) == 0,
		noCandidateForHierarchicalReclaim: len(hierarchyCandidates) == 0,
		hierarchicalReclaimCtx:            hierarchicalReclaimCtx,
	}
}

// Next allows to iterate over the ordered sequence of candidates, with the reason
// for eviction and the segment returned together with a candidate.
func (c *candidateIterator) Next(borrow bool) (*workload.Info, string, Segment) {
	if c.runIndex >= len(c.candidates) {
		return nil, "", Segment{}
	}
	candidate := c.candidates[c.runIndex]
	c.runIndex++
	segment := c.segment(candidate)
	if !c.candidateIsValid(candidate, segment, borrow) {
		return c.Next(borrow)
	}
	return candidate.wl, candidate.preemptionVariant.PreemptionReason(), segment
}

// segment returns the segment of the candidate.
func (c *candidateIterator) segment(candidate *candidateElem) Segment {
	segment := Segment{Index: candidate.segment, lca: candidate.lca, frsNeedPreemption: c.frsNeedPreemption}
	if c.hierarchicalReclaimCtx.Cq.Name != candidate.wl.ClusterQueue {
		segment.cq = c.snapshot.ClusterQueue(candidate.wl.ClusterQueue)
	}
	return segment
}

// candidateIsValid checks if candidate is valid,
// as eg. some candidates can only be considered without borrowing
// Also, preemption of candidates might invalidate other candidates
func (c *candidateIterator) candidateIsValid(candidate *candidateElem, segment Segment, borrow bool) bool {
	if borrow && candidate.preemptionVariant == ReclaimWithoutBorrowing {
		return false
	}
	return segment.IsValid()
}

// isAnyNodeBelowAncestorWithinNominal tells whether cq, or a cohort between cq
// and its ancestor, is within its nominal quota in the given resources. The
// ancestor itself is not checked.
func isAnyNodeBelowAncestorWithinNominal(cq *schdcache.ClusterQueueSnapshot, ancestor *schdcache.CohortSnapshot, frs sets.Set[resources.FlavorResource]) bool {
	if schdcache.IsWithinNominalInResources(cq, frs) {
		return true
	}
	// we don't go all the way to the root but only to the ancestor
	for node := range cq.PathParentToRoot() {
		if node == ancestor {
			break
		}
		if schdcache.IsWithinNominalInResources(node, frs) {
			return true
		}
	}
	return false
}

// Reset moves the candidate iterator back to the starting position.
// It is required to reset the iterator before each run.
func (c *candidateIterator) Reset() {
	c.runIndex = 0
}
