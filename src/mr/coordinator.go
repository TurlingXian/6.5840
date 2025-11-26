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
	"strings"
	"sync"
	"time"
)

// Internal state definitions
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
	Epoch     int
}

type Coordinator struct {
	// Your definitions here.
	mu          sync.Mutex
	files       []string
	nReduce     int
	phase       string // "Map" | "Reduce" | "Done"
	mapTasks    []Task
	reduceTasks []Task

	// [ADVANCED] mapLocations
	// Record which worker (IP:Port) holds the data for which MapTask.
	// index = MapTaskID, value = "192.168.1.X:YYYY"
	mapLocations []string
	epoch        int
}

// Your code here -- RPC handlers for the worker to call.

// GetTask assigns a task to a worker
func (c *Coordinator) GetTask(_ *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch c.phase {
	case "Map":
		allDone := true
		for i := range c.mapTasks {
			st := c.mapTasks[i].Status

			// [ADVANCED - REQUIREMENT: Handle worker failures and delays]
			// We detect delays using a 10-second timeout.
			// If a worker is "InProgress" for >10s, we assume it failed or is too slow.
			// We reset status to "Idle" so another worker can pick it up.
			// This avoids "excessive duplicate work" because we only re-schedule after a timeout.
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

			// [ADVANCED - REQUIREMENT: Handle worker failures and delays]
			// Same logic for Reduce tasks: 10-second timeout recovery.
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

				// [ADVANCED] Send locations so Reduce worker knows where to fetch data
				reply.MapLocations = c.mapLocations
				return nil
			}
			if st != StatusCompleted {
				allDone = false
			}
		}

		// Guard: check if output files actually exist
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
				// Not truly done, reset reduce tasks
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

// ReportTask handles task completion reports
func (c *Coordinator) ReportTask(args *ReportTaskArgs, _ *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.Type {
	case TaskMap:
		if c.phase == "Map" && c.mapTasks[args.TaskID].Status == StatusInProgress {
			c.mapTasks[args.TaskID].Status = StatusCompleted
			// [ADVANCED] Record the worker's address.
			// This is critical for the distributed part so Reduce workers can find data.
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

// [ADVANCED - REQUIREMENT: Recovering from errors]
// ReportMissingFile handles the case where a Map worker finished successfully,
// but the node crashed later, making the data unreachable for Reduce workers.
func (c *Coordinator) ReportMissingFile(args *ReportMissingArgs, _ *ReportMissingReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.MapTaskID >= 0 && args.MapTaskID < len(c.mapTasks) {
		// Mark the specific Map task as Idle so it gets re-executed.
		if c.mapTasks[args.MapTaskID].Status == StatusCompleted {
			c.mapTasks[args.MapTaskID].Status = StatusIdle
		}
		// Clear the invalid address.
		c.mapLocations[args.MapTaskID] = ""
	}

	// [ADVANCED] Regression:
	// If we are in Reduce phase but a Map file is lost, we must regress to Map phase.
	// We increment the epoch to invalidate current Reduce tasks.
	if c.phase == "Reduce" {
		c.epoch++
		for i := range c.reduceTasks {
			c.reduceTasks[i].Status = StatusIdle
		}
		c.phase = "Map"
	}
	return nil
}

// [ADVANCED] ProxyFetch (Optional)
// Allows Coordinator to act as a proxy if direct Worker-to-Worker connection fails.
func (c *Coordinator) ProxyFetch(args *ProxyFetchArgs, reply *ProxyFetchReply) error {
	mode := strings.ToUpper(os.Getenv("MODE"))
	proxy := strings.ToLower(os.Getenv("COORD_PROXY"))
	// Only works if ADV mode and proxy is enabled
	if mode != "ADV" || proxy != "forward" {
		reply.Exists = false
		return nil
	}

	c.mu.Lock()
	addr := ""
	if args.MapTaskID >= 0 && args.MapTaskID < len(c.mapLocations) {
		addr = c.mapLocations[args.MapTaskID]
	}
	c.mu.Unlock()

	if addr == "" {
		reply.Exists = false
		return nil
	}

	// Coordinator dials the Worker
	client, err := rpc.DialHTTP("tcp", addr)
	if err != nil {
		reply.Exists = false
		return nil
	}
	defer client.Close()

	wArgs := FetchArgs{MapTaskID: args.MapTaskID, ReduceTaskID: args.ReduceTaskID}
	var wReply FetchReply
	if err := client.Call("Worker.FetchPartition", &wArgs, &wReply); err != nil {
		reply.Exists = false
		return nil
	}
	reply.Exists = wReply.Exists
	reply.Data = wReply.Data
	return nil
}

// Example RPC handler
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()

	var l net.Listener
	var e error

	// [ADVANCED] Listen on TCP for distributed operation
	if os.Getenv("DISTRIBUTED") == "true" {
		// Cleanup fake socket for compatibility checks
		fakeSock := "/var/tmp/5840-mr-" + strconv.Itoa(os.Getuid())
		os.Remove(fakeSock)
		os.Create(fakeSock)
		l, e = net.Listen("tcp", coordinatorSock())
	} else {
		// [BASIC] Listen on Unix Socket
		sockname := coordinatorSock()
		os.Remove(sockname)
		l, e = net.Listen("unix", sockname)
	}

	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == "Done"
}

// create a Coordinator.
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
