package mr

import (
	"os"
	"strconv"
)

// ====== 公共 RPC 类型 ======

type ExampleArgs struct{ X int }
type ExampleReply struct{ Y int }

// 任务类型
type TaskType int

const (
	TaskMap    TaskType = 0
	TaskReduce TaskType = 1
	TaskWait   TaskType = 2
	TaskExit   TaskType = 3
)

// Worker -> Coordinator: 请求任务
type GetTaskArgs struct{}

// Coordinator -> Worker: 分配任务
type GetTaskReply struct {
	Type         TaskType
	TaskID       int    // Map: 0..nMap-1; Reduce: 0..nReduce-1
	FileName     string // 仅 Map 任务使用
	NReduce      int    // Map 阶段需要
	NMap         int    // Reduce 阶段需要
	MapLocations []string
}

// Worker -> Coordinator: 汇报完成
type ReportTaskArgs struct {
	Type          TaskType
	TaskID        int
	WorkerAddress string // Map 完成时上报自己的 RPC 地址
}
type ReportTaskReply struct{}

// Reduce Worker 发现某个 Map 分片拿不到
type ReportMissingArgs struct {
	MapTaskID int
}
type ReportMissingReply struct{}

// ====== Worker<->Worker 的抓取 RPC ======

type FetchArgs struct {
	MapTaskID    int
	ReduceTaskID int
}
type FetchReply struct {
	Data   []byte
	Exists bool
}

// ====== Coordinator 监听地址选择 ======

// 本地模式：Unix Socket；分布式模式（DISTRIBUTED=true）：TCP :1234
func coordinatorSock() string {
	if os.Getenv("DISTRIBUTED") == "true" {
		return ":1234"
	}
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
