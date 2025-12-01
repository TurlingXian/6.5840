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

// TaskStatus tracks each task's state in the coordinator.
type TaskStatus int

const (
	StatusIdle       TaskStatus = 0
	StatusInProgress TaskStatus = 1
	StatusCompleted  TaskStatus = 2
)

// Task holds metadata for a single Map or Reduce task.
type Task struct {
	FileName  string
	ID        int
	Status    TaskStatus
	StartTime time.Time
	Epoch     int
}

// Coordinator tracks all tasks and scheduling state.
type Coordinator struct {
	mu          sync.Mutex
	files       []string
	nReduce     int
	phase       string // "Map" | "Reduce" | "Done"
	mapTasks    []Task
	reduceTasks []Task

	// [ADVANCED] mapLocations:
	// index = MapTaskID, value = "IP:Port" of the worker that produced
	// the map output. Reduce workers use this to fetch intermediate data.
	mapLocations []string

	// [ADVANCED] epoch:
	// incremented whenever we regress from Reduce back to Map due to
	// missing or lost map outputs. Used to invalidate stale Reduce tasks.
	epoch int
}

// GetTask assigns a task to a worker.
func (c *Coordinator) GetTask(_ *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch c.phase {
	case "Map":
		allDone := true
		for i := range c.mapTasks {
			st := c.mapTasks[i].Status

			// [ADVANCED] Handle worker failures and delays:
			// If a task has been InProgress for >10s, we assume the worker
			// has crashed or is too slow and we reschedule the task.
			if st == StatusInProgress && time.Since(c.mapTasks[i].StartTime) > 10*time.Second {
				log.Printf("[Coord] Map Task %d timed out. Rescheduling...", c.mapTasks[i].ID)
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
			// Transition to Reduce phase.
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

			// [ADVANCED] Same timeout logic for Reduce tasks.
			if st == StatusInProgress && time.Since(c.reduceTasks[i].StartTime) > 10*time.Second {
				log.Printf("[Coord] Reduce Task %d timed out. Rescheduling...", c.reduceTasks[i].ID)
				c.reduceTasks[i].Status = StatusIdle
				st = StatusIdle
			}

			if st == StatusIdle {
				c.reduceTasks[i].Status = StatusInProgress
				c.reduceTasks[i].StartTime = time.Now()
				c.reduceTasks[i].Epoch = c.epoch

				reply.Type = TaskReduce
				reply.TaskID = c.reduceTasks[i].ID
				reply.NMap = len(c.files)

				// [ADVANCED] Provide Reduce workers with the mapLocations so they
				// know which worker to contact to fetch intermediate data.
				reply.MapLocations = c.mapLocations
				return nil
			}
			if st != StatusCompleted {
				allDone = false
			}
		}

		// Guard: verify that all mr-out-X files actually exist before finishing.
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
				log.Printf("[Coord] Completion Guard: Found %d/%d files. Waiting...", have, c.nReduce)
				// Not really done, reset reduce tasks to be safe.
				for i := range c.reduceTasks {
					c.reduceTasks[i].Status = StatusIdle
				}
				reply.Type = TaskWait
				return nil
			}
			log.Printf("[Coord] All tasks done and files verified. Exiting.")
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

// ReportTask handles task completion reports from workers.
func (c *Coordinator) ReportTask(args *ReportTaskArgs, _ *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.Type {
	case TaskMap:
		if c.phase == "Map" && c.mapTasks[args.TaskID].Status == StatusInProgress {
			c.mapTasks[args.TaskID].Status = StatusCompleted

			// [ADVANCED] Record which worker holds the intermediate data
			// so Reduce workers can fetch it later.
			c.mapLocations[args.TaskID] = args.WorkerAddress
		}
	case TaskReduce:
		if c.phase == "Reduce" &&
			c.reduceTasks[args.TaskID].Status == StatusInProgress &&
			c.reduceTasks[args.TaskID].Epoch == c.epoch {
			c.reduceTasks[args.TaskID].Status = StatusCompleted
		}
	}
	return nil
}

// [ADVANCED] Recovering from errors:
// ReportMissingFile is called when a Reduce worker cannot find
// or decode a map output (either locally in basic mode or via RPC).
func (c *Coordinator) ReportMissingFile(args *ReportMissingArgs, _ *ReportMissingReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.MapTaskID >= 0 && args.MapTaskID < len(c.mapTasks) {
		// Mark this Map task as idle so it can be re-executed.
		if c.mapTasks[args.MapTaskID].Status == StatusCompleted {
			log.Printf("[Coord] Map output for task %d reported missing. Marking task idle and clearing location.", args.MapTaskID)
			c.mapTasks[args.MapTaskID].Status = StatusIdle
		}
		// Clear the worker address; it is no longer valid.
		c.mapLocations[args.MapTaskID] = ""
	}

	// [ADVANCED] Regression:
	// If we are in Reduce phase but a Map output is lost, we must regress
	// to Map phase so that all Reduce tasks see a consistent epoch.
	if c.phase == "Reduce" {
		log.Printf("[Coord] Missing map output during Reduce phase. Incrementing epoch and regressing to Map phase.")
		c.epoch++
		for i := range c.reduceTasks {
			c.reduceTasks[i].Status = StatusIdle
		}
		c.phase = "Map"
	}
	return nil
}

// Example RPC handler.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// server starts a thread that listens for RPCs from worker.go.
func (c *Coordinator) server() {
	_ = rpc.Register(c)
	rpc.HandleHTTP()

	var l net.Listener
	var e error

	if os.Getenv("DISTRIBUTED") == "true" {
		// [ADVANCED] Listen on TCP for distributed operation.
		// We still create a dummy Unix socket path so that any code
		// or shell scripts that "rm /var/tmp/5840-mr-$(id -u)" do not break.
		fakeSock := "/var/tmp/5840-mr-" + strconv.Itoa(os.Getuid())
		_ = os.Remove(fakeSock)
		_, _ = os.Create(fakeSock)

		l, e = net.Listen("tcp", coordinatorSock())
	} else {
		// Basic lab: listen on Unix-domain socket.
		sockname := coordinatorSock()
		_ = os.Remove(sockname)
		l, e = net.Listen("unix", sockname)
	}

	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// Done is called periodically by main/mrcoordinator.go
// to determine whether the job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == "Done"
}

// MakeCoordinator creates a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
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
	return &c
}
