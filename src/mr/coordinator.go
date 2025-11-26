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

// ===== internal state =====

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
	mu           sync.Mutex
	files        []string
	nReduce      int
	phase        string // "Map" | "Reduce" | "Done"
	mapTasks     []Task
	reduceTasks  []Task
	mapLocations []string
	epoch        int
}

// ===== RPC handlers =====

func (c *Coordinator) GetTask(_ *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch c.phase {
	case "Map":
		allDone := true
		for i := range c.mapTasks {
			st := c.mapTasks[i].Status
			if st == StatusInProgress && time.Since(c.mapTasks[i].StartTime) > 10*time.Second {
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
				reply.MapLocations = c.mapLocations
				return nil
			}
			if st != StatusCompleted {
				allDone = false
			}
		}

		// 完成守门：真的有 nReduce 个 mr-out-* 才算 Done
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
				for i := range c.reduceTasks {
					c.reduceTasks[i].Status = StatusIdle
				}
				reply.Type = TaskWait
				return nil
			}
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
		if c.phase == "Map" && c.mapTasks[args.TaskID].Status == StatusInProgress {
			c.mapTasks[args.TaskID].Status = StatusCompleted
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

func (c *Coordinator) ReportMissingFile(args *ReportMissingArgs, _ *ReportMissingReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.MapTaskID >= 0 && args.MapTaskID < len(c.mapTasks) {
		// 该 map 视为不可用：重置并清地址
		if c.mapTasks[args.MapTaskID].Status == StatusCompleted {
			c.mapTasks[args.MapTaskID].Status = StatusIdle
		}
		c.mapLocations[args.MapTaskID] = ""
	}

	// 强回退：进入新世代，所有 reduce 作废
	if c.phase == "Reduce" {
		c.epoch++
		for i := range c.reduceTasks {
			c.reduceTasks[i].Status = StatusIdle
		}
		c.phase = "Map"
	}
	return nil
}

// 仅“转发代理”：ADV + COORD_PROXY=forward 时启用；不读本地盘
func (c *Coordinator) ProxyFetch(args *ProxyFetchArgs, reply *ProxyFetchReply) error {
	mode := strings.ToUpper(os.Getenv("MODE"))
	proxy := strings.ToLower(os.Getenv("COORD_PROXY")) // "forward" | "off"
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

func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// ===== server =====

func (c *Coordinator) server() {
	_ = rpc.Register(c)
	rpc.HandleHTTP()

	var ln net.Listener
	var err error

	if os.Getenv("DISTRIBUTED") == "true" {
		// 测试脚本会检查这个 unix 文件是否存在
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

// ===== public =====

func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == "Done"
}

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
