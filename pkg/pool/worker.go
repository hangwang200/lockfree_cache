package pool

import (
	"fmt"
	"runtime/debug"
	"time"
)

// TaskFunc is a function that can be executed by a worker.
type TaskFunc[T any, R any] func(T) TaskResult[R]
type TaskResult[R any] struct {
	Value R
	Error error
}
type AsyncCallback[V any] func(V)

type ArgsTask[T any, R any] struct {
	Func     TaskFunc[T, R]
	Args     T
	Callback AsyncCallback[TaskResult[R]]
}

type worker[T any, R any] interface {
	run()
	finish()
	lastUsedTime() time.Time
	setLastUsedTime(t time.Time)
	inputFunc(ArgsTask[T, R])
}

type goWorker[T any, R any] struct {
	worker[T, R]

	// pool who owns this worker.
	pool *GoPool[T, R]

	// task is a job should be done.
	task chan ArgsTask[T, R]

	// lastUsed will be updated when putting a worker back into queue.
	lastUsed time.Time
}

func (w *goWorker[T, R]) run() {
	// start worker lifecycle
	go func() {

		defer func() {
			w.pool.activeJobs.Add(-1)
			if p := recover(); p != nil {
				fmt.Printf("worker panic: %v\n%s\n", p, debug.Stack())
			}
		}()

		// Goroutine reuse：循环地从 task channel 中接收任务。
		for task := range w.task {

			result := task.Func(task.Args)

			if task.Callback != nil {
				go task.Callback(result)
			}

			if w.pool.IsClosed() {
				return
			}

			// return to worker loop queue
			//w.pool.workers <- w
			_ = w.pool.workers.Insert(w)
		}

	}()
}
