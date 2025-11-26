package mr

import (
	"os"
	"strconv"
)

//
// RPC definitions.
//
// remember to capitalize all names.
//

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
	// 【新增】Reduce 任务需要拿到所有 Map Worker 的 HTTP 地址
	MapLocations []string
}

// Worker -> Coordinator: 汇报完成
type ReportTaskArgs struct {
	Type   TaskType
	TaskID int
	// 【新增】Worker 汇报任务时，告诉 Coordinator 自己在哪里
	WorkerAddress string
}

type ReportTaskReply struct {
	// 不需要回复
}

// 【新增】Reduce Worker 发现文件丢失时，通知 Coordinator
type ReportMissingArgs struct {
	MapTaskID int
}

type ReportMissingReply struct {
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
// func coordinatorSock() string {
// 	s := "/var/tmp/5840-mr-"
// 	s += strconv.Itoa(os.Getuid())
// 	return s
// }

// 【修改】改为返回 TCP 端口
// 在真实部署中，这通常是硬编码端口或配置参数
// 【修改】智能切换 Socket 路径
func coordinatorSock() string {
	// 只有在 AWS 部署时，手动设置这个环境变量，才用 TCP
	if os.Getenv("DISTRIBUTED") == "true" {
		return ":1234"
	}

	// 本地测试默认用 Unix Socket (基于 UID，文件路径，不会有 TIME_WAIT 问题)
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
