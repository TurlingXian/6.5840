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

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

// TaskType definitions
type TaskType int

const (
	TaskMap    TaskType = 0
	TaskReduce TaskType = 1
	TaskWait   TaskType = 2
	TaskExit   TaskType = 3
)

// Worker -> Coordinator: Ask for a task
type GetTaskArgs struct{}

type GetTaskReply struct {
	Type     TaskType
	TaskID   int
	FileName string
	NReduce  int
	NMap     int

	// [ADVANCED] MapLocations tells Reduce workers where to fetch data.
	// key = MapTaskID, value = "IP:Port"
	MapLocations []string
}

// Worker -> Coordinator: Report task completion
type ReportTaskArgs struct {
	Type   TaskType
	TaskID int

	// [ADVANCED] WorkerAddress: Map Worker reports its own IP:Port upon completion.
	// The coordinator stores this to direct Reduce workers later.
	WorkerAddress string
}

type ReportTaskReply struct{}

// Reduce -> Coordinator: Report missing map output (Fault Tolerance)
type ReportMissingArgs struct {
	MapTaskID int
}

type ReportMissingReply struct{}

// [ADVANCED] Worker <-> Worker: Fetch intermediate data
// Used by Reduce Worker to fetch file content from Map Worker.
type FetchArgs struct {
	MapTaskID    int
	ReduceTaskID int
}

type FetchReply struct {
	Data   []byte
	Exists bool
}

// [ADVANCED] Coordinator proxy fetch (Optional fallback)
type ProxyFetchArgs struct {
	MapTaskID    int
	ReduceTaskID int
}

type ProxyFetchReply struct {
	Data   []byte
	Exists bool
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	// [ADVANCED] Support TCP for distributed mode.
	// If DISTRIBUTED=true, return a port instead of a file path.
	if os.Getenv("DISTRIBUTED") == "true" {
		return ":1234"
	}
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
