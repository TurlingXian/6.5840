package mr

import (
	"os"
	"strconv"
)

// ===== RPC types =====

type ExampleArgs struct{ X int }
type ExampleReply struct{ Y int }

type TaskType int

const (
	TaskMap    TaskType = 0
	TaskReduce TaskType = 1
	TaskWait   TaskType = 2
	TaskExit   TaskType = 3
)

// Worker -> Coordinator
type GetTaskArgs struct{}

type GetTaskReply struct {
	Type         TaskType
	TaskID       int
	FileName     string
	NReduce      int
	NMap         int
	MapLocations []string // index = mapID, value = "ip:port"
}

// Worker -> Coordinator
type ReportTaskArgs struct {
	Type          TaskType
	TaskID        int
	WorkerAddress string // map 完成时报告自己可达地址
}
type ReportTaskReply struct{}

// Reduce -> Coordinator（报告某个 map 分片拿不到）
type ReportMissingArgs struct {
	MapTaskID int
}
type ReportMissingReply struct{}

// Worker <-> Worker：抓取 map 分片
type FetchArgs struct {
	MapTaskID    int
	ReduceTaskID int
}
type FetchReply struct {
	Data   []byte
	Exists bool
}

// Reduce -> Coordinator：仅“转发代理”（ADV 模式可选）
type ProxyFetchArgs struct {
	MapTaskID    int
	ReduceTaskID int
}
type ProxyFetchReply struct {
	Data   []byte
	Exists bool
}

// ===== coordinator socket =====

func coordinatorSock() string {
	if os.Getenv("DISTRIBUTED") == "true" {
		return ":1234"
	}
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
