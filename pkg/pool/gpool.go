package pool

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hangwang200/lockfree_cache/pkg/sync_v2"
)

const (
	OPENED = iota
	CLOSED
)

const DefaultCapacity = 100

var (
	ErrPoolClosed = errors.New("goroutine pool has been closed")
	ErrTimeout    = errors.New("shutdown timed out")
	ErrPoolFull   = errors.New("goroutine pool is full and cannot accept new tasks")
)

type GoPool[T any, R any] struct {
	maxWorkers  int64
	activeJobs  atomic.Int64
	workers     *LoopQueue[*goWorker[T, R]]
	state       atomic.Int32
	once        sync.Once
	nonblocking bool
	lock        sync.Locker
	cond        *sync.Cond
}

func NewPool[T any, R any](maxConcurrency int64, nonblocking bool) *GoPool[T, R] {
	if maxConcurrency <= 0 {
		maxConcurrency = DefaultCapacity
	}

	lock := sync_v2.NewSpinLock()
	p := &GoPool[T, R]{
		maxWorkers:  maxConcurrency,
		workers:     NewLoopQueue[*goWorker[T, R]](maxConcurrency),
		nonblocking: nonblocking,
		lock:        lock,
		cond:        sync.NewCond(lock), // Cond must be bound to the lock.
	}
	p.state.Store(OPENED)
	return p
}

func (p *GoPool[T, R]) IsClosed() bool {
	return p.state.Load() == CLOSED
}

// Submit non blocking
func (p *GoPool[T, R]) Submit(task ArgsTask[T, R]) error {
	if p.IsClosed() {
		return ErrPoolClosed
	}

	// 1. If the pool is nonblocking and the worker queue is full, return an error.
	w, err := p.getWorker()
	if err != nil {
		return err
	}
	w.task <- task
	return nil
}

func (p *GoPool[T, R]) Stats() (activeJobs int64, maxWorkers int64) {
	return p.activeJobs.Load(), p.maxWorkers
}

func (p *GoPool[T, R]) Shutdown() {
	p.once.Do(func() {
		p.lock.Lock()
		// 1. Set the state to closed.
		p.state.Store(CLOSED)
		// 2. Clear the idle worker queue to release references.
		p.workers.Reset()

		p.lock.Unlock()

		// Wake up ALL goroutines that are waiting on p.cond.Wait().
		//p.cond.Broadcast()
	})
}

func (p *GoPool[T, R]) ShutdownWithTimeout(timeout time.Duration) error {
	// First, initiate the shutdown process to stop accepting new tasks.
	p.Shutdown()

	done := make(chan struct{})
	go func() {
		// Poll the activeJobs counter until it reaches zero.
		// This is necessary as the current design does not use a sync.WaitGroup.
		ticker := time.NewTicker(20 * time.Millisecond) // Check every 20ms
		defer ticker.Stop()

		for {
			<-ticker.C
			if p.activeJobs.Load() == 0 {
				close(done)
				return
			}
		}
	}()

	select {
	case <-done:
		// All jobs finished within the timeout.
		return nil
	case <-time.After(timeout):
		// The timeout was reached before all jobs could finish.
		return ErrTimeout
	}
}

// getWorker retrieves an available worker, handling both blocking and non-blocking logic.
func (p *GoPool[T, R]) getWorker() (*goWorker[T, R], error) {
	// Acquire a lock for safe access to the workers queue and state.
	// --- Fast Path ---
	p.lock.Lock()
	// 1. First, try to pop an idle worker from the queue.
	if w, err := p.workers.Pop(); err == nil {
		p.lock.Unlock()
		return w, nil
	}

	// --- Creation Path ---
	// 2. If no idle workers, check if we can create a new one.
	if p.activeJobs.Load() < p.maxWorkers {
		p.activeJobs.Add(1)
		// IMPORTANT: Unlock *before* creating the new worker to minimize lock contention.
		p.lock.Unlock()

		w := &goWorker[T, R]{
			pool: p,
			task: make(chan ArgsTask[T, R], 1),
		}
		w.run()
		return w, nil
	}

	// --- Pool Full Path ---
	// 3. If the pool is full, handle based on the nonblocking flag.
	if p.nonblocking {
		p.lock.Unlock()
		return nil, ErrPoolFull
	}

	// skip nonblocking mode
	return nil, ErrPoolFull

	// 4. Blocking mode: Wait for a worker to become available.
	// The `for` loop is crucial to handle spurious wakeups from p.cond.Wait().
	//for {
	//	// p.cond.Wait() atomically unlocks the mutex and puts the goroutine to sleep.
	//	// When awakened, it re-acquires the lock before proceeding.
	//	p.cond.Wait()
	//
	//	// After waking up, check if the pool was closed while we were waiting.
	//	if p.IsClosed() {
	//		p.lock.Unlock()
	//		return nil, ErrPoolClosed
	//	}
	//
	//	// Check again for an idle worker. If found, we're done.
	//	if w, err := p.workers.Pop(); err == nil {
	//		p.lock.Unlock()
	//		return w, nil
	//	}
	//}
}
