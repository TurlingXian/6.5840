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

// 任务类型枚举
type TaskType int

const (
	TaskMap    TaskType = 0
	TaskReduce TaskType = 1
	TaskWait   TaskType = 2 // 暂时没任务（例如 Map 还没全跑完），Worker 请等待
	TaskExit   TaskType = 3 // 全部完成，Worker 退出
)

// Worker -> Coordinator: 请求任务
type GetTaskArgs struct {
	// 不需要参数，直接问“有活干吗？”
}

// Coordinator -> Worker: 分配任务
type GetTaskReply struct {
	Type     TaskType
	TaskID   int    // 任务编号 (Map: 0~nFiles-1, Reduce: 0~nReduce-1)
	FileName string // Map 任务的输入文件
	NReduce  int    // Map 任务需要知道分成几份
	NMap     int    // Reduce 任务需要知道有多少个 Map 输出文件要读
}

// Worker -> Coordinator: 汇报完成
type ReportTaskArgs struct {
	Type   TaskType
	TaskID int
}

type ReportTaskReply struct {
	// 不需要回复
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
