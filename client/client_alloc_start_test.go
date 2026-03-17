// Copyright IBM Corp. 2015, 2025
// SPDX-License-Identifier: BUSL-1.1

package client

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/nomad/ci"
	arstate "github.com/hashicorp/nomad/client/allocrunner/state"
	"github.com/hashicorp/nomad/client/allocrunner/interfaces"
	"github.com/hashicorp/nomad/client/allocdir"
	"github.com/hashicorp/nomad/client/pluginmanager/drivermanager"
	cstructs "github.com/hashicorp/nomad/client/structs"
	"github.com/hashicorp/nomad/nomad/structs"
	"github.com/hashicorp/nomad/plugins/drivers"
	"github.com/shoenig/test/must"
)

// stubAllocRunner is a stub implementing interfaces.AllocRunner for testing
// the startAlloc semaphore logic.
//
// The startup phase (prerun) is simulated by blocking on startupGateCh before
// closing startedCh. This allows the test to observe peak concurrency.
type stubAllocRunner struct {
	// startedCh is closed by Run() when the startup phase completes.
	startedCh chan struct{}
	// startupGateCh is closed by the test to allow the startup phase to finish.
	startupGateCh chan struct{}
	// runCh is closed by the test to unblock Run() after startup.
	runCh chan struct{}

	// inStartup counts goroutines currently in the startup phase.
	inStartup *atomic.Int32
	// maxInStartup records the peak startup-phase count observed.
	maxInStartup *atomic.Int32
	// mu serializes the maxInStartup update.
	mu *sync.Mutex
}

var _ interfaces.AllocRunner = (*stubAllocRunner)(nil)

func (s *stubAllocRunner) Run() {
	// Enter startup phase.
	cur := s.inStartup.Add(1)
	s.mu.Lock()
	if cur > s.maxInStartup.Load() {
		s.maxInStartup.Store(cur)
	}
	s.mu.Unlock()

	// Simulate prerun work by blocking until the test allows completion.
	if s.startupGateCh != nil {
		<-s.startupGateCh
	}

	// Exit startup phase and signal completion.
	s.inStartup.Add(-1)
	if s.startedCh != nil {
		close(s.startedCh)
	}

	// Simulate task running (blocks until test unblocks this runner).
	if s.runCh != nil {
		<-s.runCh
	}
}

// Stub no-op implementations of the remaining AllocRunner interface methods.
func (s *stubAllocRunner) Alloc() *structs.Allocation                               { return nil }
func (s *stubAllocRunner) Restore() error                                            { return nil }
func (s *stubAllocRunner) Update(_ *structs.Allocation)                              {}
func (s *stubAllocRunner) Reconnect(_ *structs.Allocation) error                     { return nil }
func (s *stubAllocRunner) Shutdown()                                                 {}
func (s *stubAllocRunner) Destroy()                                                  {}
func (s *stubAllocRunner) IsDestroyed() bool                                         { return false }
func (s *stubAllocRunner) IsMigrating() bool                                         { return false }
func (s *stubAllocRunner) IsWaiting() bool                                           { return false }
func (s *stubAllocRunner) WaitCh() <-chan struct{}                                   { return nil }
func (s *stubAllocRunner) DestroyCh() <-chan struct{}                                { return nil }
func (s *stubAllocRunner) ShutdownCh() <-chan struct{}                               { return nil }
func (s *stubAllocRunner) AllocState() *arstate.State                               { return nil }
func (s *stubAllocRunner) PersistState() error                                       { return nil }
func (s *stubAllocRunner) AcknowledgeState(_ *arstate.State)                        {}
func (s *stubAllocRunner) GetUpdatePriority(_ *structs.Allocation) cstructs.AllocUpdatePriority {
	return 0
}
func (s *stubAllocRunner) SetClientStatus(_ string)                          {}
func (s *stubAllocRunner) Signal(_, _ string) error                          { return nil }
func (s *stubAllocRunner) RestartTask(_ string, _ *structs.TaskEvent) error  { return nil }
func (s *stubAllocRunner) RestartRunning(_ *structs.TaskEvent) error         { return nil }
func (s *stubAllocRunner) RestartAll(_ *structs.TaskEvent) error             { return nil }
func (s *stubAllocRunner) GetTaskEventHandler(_ string) drivermanager.EventHandler {
	return nil
}
func (s *stubAllocRunner) GetTaskExecHandler(_ string) drivermanager.TaskExecHandler {
	return nil
}
func (s *stubAllocRunner) GetTaskDriverCapabilities(_ string) (*drivers.Capabilities, error) {
	return nil, nil
}
func (s *stubAllocRunner) StatsReporter() interfaces.AllocStatsReporter { return nil }
func (s *stubAllocRunner) Listener() *cstructs.AllocListener            { return nil }
func (s *stubAllocRunner) GetAllocDir() allocdir.Interface              { return nil }
func (s *stubAllocRunner) SetTaskPauseState(_ string, _ structs.TaskScheduleState) error {
	return nil
}
func (s *stubAllocRunner) GetTaskPauseState(_ string) (structs.TaskScheduleState, error) {
	return structs.TaskScheduleStateRun, nil
}

// TestClient_startAlloc_ConcurrencyLimit verifies that when MaxConcurrentAllocStarts
// is configured, at most that many allocations can be simultaneously in their
// startup phase (prerun hooks) at any given time.
func TestClient_startAlloc_ConcurrencyLimit(t *testing.T) {
	ci.Parallel(t)

	const limit = 3
	const total = 9

	client := &Client{
		allocStartSem: make(chan struct{}, limit),
		shutdownCh:    make(chan struct{}),
	}

	inStartup := &atomic.Int32{}
	maxInStartup := &atomic.Int32{}
	mu := &sync.Mutex{}

	// startupGateCh blocks runners in their startup phase until we release them.
	startupGateCh := make(chan struct{})
	// runCh blocks runners after startup until we are done observing.
	runCh := make(chan struct{})

	startedChs := make([]chan struct{}, total)
	for i := 0; i < total; i++ {
		startedCh := make(chan struct{})
		startedChs[i] = startedCh

		ar := &stubAllocRunner{
			startedCh:     startedCh,
			startupGateCh: startupGateCh,
			runCh:         runCh,
			inStartup:     inStartup,
			maxInStartup:  maxInStartup,
			mu:            mu,
		}
		client.startAlloc(ar, startedCh)
	}

	// Wait until exactly `limit` runners have entered the startup phase and
	// are blocked on startupGateCh. The remaining runners are blocked waiting
	// to acquire the semaphore.
	deadline := time.After(5 * time.Second)
	for {
		if inStartup.Load() == int32(limit) {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for %d runners to enter startup phase, got %d",
				limit, inStartup.Load())
		case <-time.After(time.Millisecond):
		}
	}

	// At this point exactly `limit` runners are in the startup phase.
	// Verify no more than `limit` runners are running concurrently.
	must.Eq(t, int32(limit), inStartup.Load())

	// Allow all runners to complete their startup phase and exit.
	close(startupGateCh)
	close(runCh)

	// Wait for all startedChs to close.
	for i, ch := range startedChs {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for runner %d startedCh to close", i)
		}
	}

	// Peak startup concurrency must not exceed the configured limit.
	// must.LessEq(t, exp, val) checks val ≤ exp.
	must.LessEq(t, int32(limit), maxInStartup.Load(),
		must.Sprintf("max concurrent startup runners %d exceeded limit %d",
			maxInStartup.Load(), limit))
}

// TestClient_startAlloc_NoLimit verifies that when no semaphore is configured
// (allocStartSem == nil), startAlloc starts runners immediately without any
// concurrency restriction.
func TestClient_startAlloc_NoLimit(t *testing.T) {
	ci.Parallel(t)

	const total = 5

	client := &Client{
		allocStartSem: nil,
		shutdownCh:    make(chan struct{}),
	}

	inStartup := &atomic.Int32{}
	maxInStartup := &atomic.Int32{}
	mu := &sync.Mutex{}

	startupGateCh := make(chan struct{})
	runCh := make(chan struct{})

	for i := 0; i < total; i++ {
		ar := &stubAllocRunner{
			startedCh:     nil, // no semaphore
			startupGateCh: startupGateCh,
			runCh:         runCh,
			inStartup:     inStartup,
			maxInStartup:  maxInStartup,
			mu:            mu,
		}
		// With no semaphore, startedCh is nil and startAlloc falls back to go ar.Run().
		client.startAlloc(ar, nil)
	}

	// Without a semaphore limit, all runners should start concurrently.
	// Wait until all `total` runners are in the startup phase.
	deadline := time.After(5 * time.Second)
	for {
		if inStartup.Load() == int32(total) {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for all %d runners to enter startup phase, got %d",
				total, inStartup.Load())
		case <-time.After(time.Millisecond):
		}
	}

	must.Eq(t, int32(total), maxInStartup.Load())

	// Unblock all runners.
	close(startupGateCh)
	close(runCh)
}
