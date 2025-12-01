package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
)

// Example RPC args/reply used by the provided Example() code.
type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// TaskType is used by coordinator and workers to distinguish task kinds.
type TaskType int

const (
	TaskMap    TaskType = 0
	TaskReduce TaskType = 1
	TaskWait   TaskType = 2
	TaskExit   TaskType = 3
)

// Worker -> Coordinator: ask for a task.
type GetTaskArgs struct{}

// GetTaskReply describes the task that the coordinator assigns.
type GetTaskReply struct {
	Type     TaskType
	TaskID   int
	FileName string
	NReduce  int
	NMap     int

	// [ADVANCED] MapLocations tells Reduce workers which Map worker
	// holds the intermediate data for each Map task.
	// index = MapTaskID, value = "IP:Port" of the worker.
	MapLocations []string
}

// Worker -> Coordinator: report task completion.
type ReportTaskArgs struct {
	Type   TaskType
	TaskID int

	// [ADVANCED] WorkerAddress: Map worker reports its own IP:Port
	// so the coordinator knows where the intermediate data lives.
	WorkerAddress string
}

type ReportTaskReply struct{}

// Reduce -> Coordinator: report that a map output is missing or corrupted.
type ReportMissingArgs struct {
	MapTaskID int
}

type ReportMissingReply struct{}

// [ADVANCED] Worker <-> Worker: fetch intermediate partition data.
// Used by Reduce workers to fetch file content from Map workers.
type FetchArgs struct {
	MapTaskID    int
	ReduceTaskID int
}

type FetchReply struct {
	Data   []byte
	Exists bool
}

// coordinatorSock returns either a Unix-domain socket path (basic lab)
// or a TCP port string (advanced distributed mode).
func coordinatorSock() string {
	// [ADVANCED] In distributed mode we use a TCP port, not a Unix socket.
	if os.Getenv("DISTRIBUTED") == "true" {
		// Just a port, coordinator will listen on ":1234".
		return ":1234"
	}

	// Original lab behavior: Unix-domain socket in /var/tmp.
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
