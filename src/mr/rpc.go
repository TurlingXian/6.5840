package mr

import (
	"os"
	"strconv"
)

// ====== Common RPC Definitions ======

type ExampleArgs struct{ X int }
type ExampleReply struct{ Y int }

// Task type
type TaskType int

const (
	TaskMap    TaskType = 0
	TaskReduce TaskType = 1
	TaskWait   TaskType = 2
	TaskExit   TaskType = 3
)

// Worker -> Coordinator: Request a task
type GetTaskArgs struct{}

// Coordinator -> Worker: Assign a task
type GetTaskReply struct {
	Type         TaskType
	TaskID       int    // Map: 0..nMap-1; Reduce: 0..nReduce-1
	FileName     string // Used only for Map tasks
	NReduce      int    // Needed for Map phase
	NMap         int    // Needed for Reduce phase
	MapLocations []string
}

// Worker -> Coordinator: Report task completion
type ReportTaskArgs struct {
	Type          TaskType
	TaskID        int
	WorkerAddress string // Map task reports its RPC address upon completion
}
type ReportTaskReply struct{}

// Reduce Worker reports missing Map partition
type ReportMissingArgs struct {
	MapTaskID int
}
type ReportMissingReply struct{}

// ====== Worker<->Worker Fetch RPC ======

type FetchArgs struct {
	MapTaskID    int
	ReduceTaskID int
}
type FetchReply struct {
	Data   []byte
	Exists bool
}

// local mode: Unix Socket; distributed mode (DISTRIBUTED=true): TCP :1234
func coordinatorSock() string {
	if os.Getenv("DISTRIBUTED") == "true" {
		return ":1234"
	}
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
