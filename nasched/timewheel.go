package nasched

import (
	"container/list"
	"errors"
	"sync"
	"time"
)

// TimeWheel represents a hashed wheel timer.
type TimeWheel struct {
	tickDuration time.Duration
	bucketNum    int
	buckets      []*list.List
	tasks        map[string]*taskElement // key -> taskElement
	lock         sync.Mutex
	cursor       int
	ticker       *time.Ticker
	quit         chan struct{}
	once         sync.Once
}

type taskElement struct {
	key       string
	rounds    int
	callback  func()
	bucketIdx int
	element   *list.Element
}

// NewTimeWheel creates a new TimeWheel instance.
func NewTimeWheel(tickDuration time.Duration, bucketNum int) (*TimeWheel, error) {
	if tickDuration <= 0 {
		return nil, errors.New("tick duration must be positive")
	}
	if bucketNum <= 0 {
		return nil, errors.New("bucket number must be positive")
	}

	tw := &TimeWheel{
		tickDuration: tickDuration,
		bucketNum:    bucketNum,
		buckets:      make([]*list.List, bucketNum),
		tasks:        make(map[string]*taskElement),
		quit:         make(chan struct{}),
	}

	for i := 0; i < bucketNum; i++ {
		tw.buckets[i] = list.New()
	}

	return tw, nil
}

// Start starts the TimeWheel worker goroutine.
func (tw *TimeWheel) Start() {
	tw.ticker = time.NewTicker(tw.tickDuration)
	go tw.run()
}

// Stop stops the TimeWheel worker goroutine.
func (tw *TimeWheel) Stop() {
	tw.once.Do(func() {
		if tw.ticker != nil {
			tw.ticker.Stop()
		}
		close(tw.quit)
	})
}

// AddTimer adds a single-shot timer to the TimeWheel.
func (tw *TimeWheel) AddTimer(delay time.Duration, key string, callback func()) {
	if delay < 0 {
		delay = 0
	}

	tw.lock.Lock()
	defer tw.lock.Unlock()

	// If a task with the same key already exists, cancel it first.
	if oldTask, exists := tw.tasks[key]; exists {
		tw.removeTask(oldTask)
	}

	ticks := int(delay / tw.tickDuration)
	if ticks == 0 {
		ticks = 1
	}

	rounds := ticks / tw.bucketNum
	bucketIdx := (tw.cursor + ticks) % tw.bucketNum

	task := &taskElement{
		key:       key,
		rounds:    rounds,
		callback:  callback,
		bucketIdx: bucketIdx,
	}

	elem := tw.buckets[bucketIdx].PushBack(task)
	task.element = elem
	tw.tasks[key] = task
}

// Cancel cancels a timer by its key.
func (tw *TimeWheel) Cancel(key string) {
	tw.lock.Lock()
	defer tw.lock.Unlock()

	if task, exists := tw.tasks[key]; exists {
		tw.removeTask(task)
	}
}

func (tw *TimeWheel) removeTask(task *taskElement) {
	tw.buckets[task.bucketIdx].Remove(task.element)
	delete(tw.tasks, task.key)
}

func (tw *TimeWheel) run() {
	for {
		select {
		case <-tw.ticker.C:
			tw.tick()
		case <-tw.quit:
			return
		}
	}
}

func (tw *TimeWheel) tick() {
	tw.lock.Lock()
	bucket := tw.buckets[tw.cursor]

	// Collect ready tasks to execute outside the lock
	var readyTasks []func()

	next := bucket.Front()
	for next != nil {
		elem := next
		next = elem.Next()

		task := elem.Value.(*taskElement)
		if task.rounds <= 0 {
			readyTasks = append(readyTasks, task.callback)
			bucket.Remove(elem)
			delete(tw.tasks, task.key)
		} else {
			task.rounds--
		}
	}

	tw.cursor = (tw.cursor + 1) % tw.bucketNum
	tw.lock.Unlock()

	// Execute ready task callbacks in separate goroutines to prevent blocking the wheel ticker
	for _, cb := range readyTasks {
		go func(callback func()) {
			defer func() {
				if r := recover(); r != nil {
					// Isolate panic from callbacks to protect scheduling worker
				}
			}()
			callback()
		}(cb)
	}
}
