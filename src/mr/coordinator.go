package mr

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

// ====== Internal Status ======

type TaskStatus int

const (
	StatusIdle       TaskStatus = 0
	StatusInProgress TaskStatus = 1
	StatusCompleted  TaskStatus = 2
)

type Task struct {
	FileName  string
	ID        int
	Status    TaskStatus
	StartTime time.Time
	Epoch     int // The epoch when this task was assigned
}

type Coordinator struct {
	mu           sync.Mutex
	files        []string
	nReduce      int
	phase        string // "Map" / "Reduce" / "Done"
	mapTasks     []Task
	reduceTasks  []Task
	mapLocations []string // index=MapTaskID, value="ip:port"
	epoch        int      // Global epoch; incremented every time we fallback from Reduce to Map
}

// ====== RPC handlers ======

func (c *Coordinator) GetTask(_ *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch c.phase {
	case "Map":
		allDone := true
		for i := range c.mapTasks {
			st := c.mapTasks[i].Status
			if st == StatusInProgress && time.Since(c.mapTasks[i].StartTime) > 10*time.Second {
				// [Advanced Requirement] Handle worker failures and delays
				// If a worker hasn't finished in 10 seconds, we assume it crashed
				// or is too slow. We reset the task to Idle to re-assign it to another worker.
				c.mapTasks[i].Status = StatusIdle
				st = StatusIdle
			}
			if st == StatusIdle {
				c.mapTasks[i].Status = StatusInProgress
				c.mapTasks[i].StartTime = time.Now()

				reply.Type = TaskMap
				reply.TaskID = c.mapTasks[i].ID
				reply.FileName = c.mapTasks[i].FileName
				reply.NReduce = c.nReduce
				return nil
			}
			if st != StatusCompleted {
				allDone = false
			}
		}
		if allDone {
			c.phase = "Reduce"
			reply.Type = TaskWait
			return nil
		}
		reply.Type = TaskWait
		return nil

	case "Reduce":
		allDone := true
		for i := range c.reduceTasks {
			st := c.reduceTasks[i].Status
			if st == StatusInProgress && time.Since(c.reduceTasks[i].StartTime) > 10*time.Second {
				// [Advanced Requirement] Handle worker failures and delays
				// If a worker hasn't finished in 10 seconds, we assume it crashed
				// or is too slow. We reset the task to Idle to re-assign it to another worker.
				c.reduceTasks[i].Status = StatusIdle
				st = StatusIdle
			}
			if st == StatusIdle {
				c.reduceTasks[i].Status = StatusInProgress
				c.reduceTasks[i].StartTime = time.Now()
				c.reduceTasks[i].Epoch = c.epoch // Assign with current epoch

				reply.Type = TaskReduce
				reply.TaskID = c.reduceTasks[i].ID
				reply.NMap = len(c.files)
				reply.MapLocations = c.mapLocations
				return nil
			}
			if st != StatusCompleted {
				allDone = false
			}
		}

		// -- Completion Gatekeeper: Before entering Done, check if nReduce mr-out-* files actually exist on disk --
		if allDone {
			matches, _ := filepath.Glob("mr-out-*")
			have := 0
			for _, name := range matches {
				var id int
				if _, err := fmt.Sscanf(name, "mr-out-%d", &id); err == nil && id >= 0 && id < c.nReduce {
					have++
				}
			}
			if have < c.nReduce {
				// Incomplete, force all reduce tasks back to Idle, stay in Reduce phase to rerun
				for i := range c.reduceTasks {
					c.reduceTasks[i].Status = StatusIdle
				}
				reply.Type = TaskWait
				return nil
			}
			// Files complete, truly finished
			c.phase = "Done"
			reply.Type = TaskExit
			return nil
		}

		reply.Type = TaskWait
		return nil

	default: // "Done"
		reply.Type = TaskExit
		return nil
	}
}

func (c *Coordinator) ReportTask(args *ReportTaskArgs, _ *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.Type {
	case TaskMap:
		// [Advanced Requirement] Avoid duplicate work
		// We only mark the task as completed if it's currently InProgress.
		// If it was already marked Completed (e.g., by a faster worker),
		// we ignore this report to avoid redundant state updates.
		if c.phase == "Map" && c.mapTasks[args.TaskID].Status == StatusInProgress {
			c.mapTasks[args.TaskID].Status = StatusCompleted
			c.mapLocations[args.TaskID] = args.WorkerAddress
		}
	case TaskReduce:
		// Only reduce tasks of the same epoch and currently InProgress can be counted as completed
		if c.phase == "Reduce" &&
			c.reduceTasks[args.TaskID].Status == StatusInProgress &&
			c.reduceTasks[args.TaskID].Epoch == c.epoch {
			c.reduceTasks[args.TaskID].Status = StatusCompleted
		}
	}
	return nil
}

func (c *Coordinator) ReportMissingFile(args *ReportMissingArgs, _ *ReportMissingReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// The Map is deemed unavailable: reset to Idle, clear its address
	if c.mapTasks[args.MapTaskID].Status == StatusCompleted {
		c.mapTasks[args.MapTaskID].Status = StatusIdle
		c.mapLocations[args.MapTaskID] = ""
	}

	// Fallback to Map: increment epoch, and reset all Reduce tasks to Idle
	if c.phase == "Reduce" {
		c.epoch++ // Critical: Enter new epoch, reject completion reports from old epoch
		for i := range c.reduceTasks {
			c.reduceTasks[i].Status = StatusIdle
			// Epoch will be overwritten upon reassignment
		}
		c.phase = "Map"
	}
	return nil
}

func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// ====== HTTP-RPC Server ======

func (c *Coordinator) server() {
	_ = rpc.Register(c)
	rpc.HandleHTTP()

	var ln net.Listener
	var err error

	if os.Getenv("DISTRIBUTED") == "true" {
		// Compatible with the check for unix file existence in test scripts
		fakeSock := "/var/tmp/5840-mr-" + strconv.Itoa(os.Getuid())
		_ = os.Remove(fakeSock)
		_, _ = os.Create(fakeSock)

		ln, err = net.Listen("tcp", coordinatorSock())
	} else {
		sock := coordinatorSock()
		_ = os.Remove(sock)
		ln, err = net.Listen("unix", sock)
	}
	if err != nil {
		log.Fatal("listen error:", err)
	}
	go http.Serve(ln, nil)
}

// ====== Public Interface ======

func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == "Done"
}

// Construct Coordinator
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := &Coordinator{
		files:        files,
		nReduce:      nReduce,
		phase:        "Map",
		mapTasks:     make([]Task, len(files)),
		reduceTasks:  make([]Task, nReduce),
		mapLocations: make([]string, len(files)),
		epoch:        0,
	}

	for i, f := range files {
		c.mapTasks[i] = Task{ID: i, FileName: f, Status: StatusIdle, Epoch: 0}
	}
	for i := 0; i < nReduce; i++ {
		c.reduceTasks[i] = Task{ID: i, Status: StatusIdle, Epoch: 0}
	}

	c.server()
	return c
}
