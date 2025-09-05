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
	// maxWorkers is the max number of goroutines in the pool, which means the max concurrency of the tasks
	maxWorkers int64

	// activeTasks the number of is the currently running tasks
	activeTasks atomic.Int64

	// workers is the queue of idle workers
	workers *LoopQueue[*goWorker[T, R]]

	// lock is used for ensuring the worker queue operations are concurrent safe like getWorker and Shutdown.
	lock sync.Locker

	// state is the current state of the pool, either OPENED or CLOSED
	state atomic.Int32

	// once is used for ensuring that Shutdown is called only once.
	closeOnce sync.Once

	// cond for waiting to get an idle worker.
	cond *sync.Cond

	options *Options
}

func NewPool[T any, R any](maxConcurrency int64, options ...Option) *GoPool[T, R] {
	if maxConcurrency <= 0 {
		maxConcurrency = DefaultCapacity
	}

	opts := loadOptions(options...)

	lock := sync_v2.NewSpinLock()
	p := &GoPool[T, R]{
		maxWorkers: maxConcurrency,
		workers:    NewLoopQueue[*goWorker[T, R]](maxConcurrency),
		lock:       lock,
		cond:       sync.NewCond(lock), // Cond must be bound to the lock.
		options:    opts,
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
	return p.activeTasks.Load(), p.maxWorkers
}

func (p *GoPool[T, R]) Shutdown() {
	p.closeOnce.Do(func() {
		p.lock.Lock()
		// 1. Set the state as CLOSED.
		p.state.Store(CLOSED)
		// 2. Clear the idle worker queue to release references.
		p.workers.Reset()

		p.lock.Unlock()

		// Wake up ALL goroutines that are waiting on p.cond.Wait().
		if !p.options.Nonblocking {
			p.cond.Broadcast()
		}

	})
}

func (p *GoPool[T, R]) ShutdownWithTimeout(timeout time.Duration) error {
	// First, initiate the shutdown process to stop accepting new tasks.
	p.Shutdown()

	done := make(chan struct{})
	go func() {
		// Poll the activeTasks counter until it reaches zero.
		// This is necessary as the current design does not use a sync.WaitGroup.
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()

		for {
			<-ticker.C
			if p.activeTasks.Load() == 0 {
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
	// If no idle workers, check if we can create a new one.
	if p.activeTasks.Load() < p.maxWorkers {
		p.activeTasks.Add(1)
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
	// Nonblocking mode, return immediately if the pool is full,
	if p.options.Nonblocking {
		p.lock.Unlock()
		return nil, ErrPoolFull
	}

	// skip nonblocking mode
	//return nil, ErrPoolFull

	// Blocking mode: Wait for a worker to become available.
	//The `for` loop is crucial to handle spurious wakeups from p.cond.Wait().
	for {
		// p.cond.Wait() atomically unlocks the mutex and puts the goroutine to sleep.
		// When awakened, it re-acquires the lock before proceeding.
		p.cond.Wait()

		// After waking up, check if the pool was closed while we were waiting.
		if p.IsClosed() {
			p.lock.Unlock()
			return nil, ErrPoolClosed
		}

		// Check again for an idle worker. If found, we're done.
		if w, err := p.workers.Pop(); err == nil {
			p.lock.Unlock()
			return w, nil
		}
	}

}
