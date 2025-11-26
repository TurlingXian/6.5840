package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"io/ioutil"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// 用于排序
type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// 【新增】获取本机非回环 IP
func getLocalIP() string {
	// 【修改】优先读取环境变量
	if env := os.Getenv("WORKER_IP"); env != "" {
		return env
	}

	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "127.0.0.1"
	}
	for _, address := range addrs {
		if ipnet, ok := address.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if ipnet.IP.To4() != nil {
				return ipnet.IP.String()
			}
		}
	}
	return "127.0.0.1"
}

// 全局变量保存本机 HTTP 地址
var myWorkerAddress string

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.

	// 【新增】启动 HTTP 文件服务器
	// 监听随机端口 (:0)
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		log.Fatal("network error:", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	// 组合出 "IP:Port"
	myWorkerAddress = fmt.Sprintf("%s:%d", getLocalIP(), port)

	// 启动文件服务（在后台运行）
	go func() {
		// 直接把当前目录暴露出去
		http.Serve(l, http.FileServer(http.Dir(".")))
	}()

	// 循环向 Coordinator 请求任务
	for {
		args := GetTaskArgs{}
		reply := GetTaskReply{}

		// 发送 RPC 请求
		ok := call("Coordinator.GetTask", &args, &reply)
		if !ok {
			// 如果连接失败，说明 Coordinator 已退出，Worker 也退出
			return
		}

		switch reply.Type {
		case TaskMap:
			doMap(mapf, &reply)
		case TaskReduce:
			doReduce(reducef, &reply)
		case TaskWait:
			time.Sleep(time.Second) // 暂时没任务，休息一下
		case TaskExit:
			return // 任务完成，退出
		}
	}

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

}

// 执行 Map 任务
func doMap(mapf func(string, string) []KeyValue, reply *GetTaskReply) {
	// 1. 读取输入文件
	file, err := os.Open(reply.FileName)
	if err != nil {
		log.Fatalf("cannot open %v", reply.FileName)
	}
	content, err := ioutil.ReadAll(file)
	if err != nil {
		log.Fatalf("cannot read %v", reply.FileName)
	}
	file.Close()

	// 2. 调用 mapf
	kva := mapf(reply.FileName, string(content))

	// 3. 准备 nReduce 个中间文件
	encoders := make([]*json.Encoder, reply.NReduce)
	tempFiles := make([]*os.File, reply.NReduce)

	for i := 0; i < reply.NReduce; i++ {
		// 使用临时文件，防止 crash 导致只有部分写入
		f, err := ioutil.TempFile(".", "mr-map-tmp-")
		if err != nil {
			log.Fatalf("cannot create temp file")
		}
		tempFiles[i] = f
		encoders[i] = json.NewEncoder(f)
	}

	// 4. 将 KV 对写入对应的 buckets
	for _, kv := range kva {
		bucket := ihash(kv.Key) % reply.NReduce
		if err := encoders[bucket].Encode(&kv); err != nil {
			log.Fatalf("cannot encode kv")
		}
	}

	// 5. 原子重命名
	for i, f := range tempFiles {
		f.Close()
		// 目标文件名格式: mr-MapTaskID-ReduceTaskID
		finalName := fmt.Sprintf("mr-%d-%d", reply.TaskID, i)
		os.Rename(f.Name(), finalName)
	}

	// 6. 汇报完成
	reportArgs := ReportTaskArgs{Type: TaskMap, TaskID: reply.TaskID,
		WorkerAddress: myWorkerAddress, // 新增
	}
	call("Coordinator.ReportTask", &reportArgs, &ReportTaskReply{})
}

// 执行 Reduce 任务
func doReduce(reducef func(string, []string) string, reply *GetTaskReply) {
	intermediate := []KeyValue{}

	// 1. 创建带超时的 HTTP Client
	client := &http.Client{
		Timeout: 5 * time.Second, // 防止网络卡死
	}

	// 2. 从 HTTP 拉取文件
	for i, mapWorkerAddr := range reply.MapLocations {
		// 构造 URL: http://IP:Port/mr-MapID-ReduceID
		url := fmt.Sprintf("http://%s/mr-%d-%d", mapWorkerAddr, i, reply.TaskID)

		// 发送请求
		resp, err := client.Get(url)
		if err != nil {
			// 连接失败（Map Worker 挂了或网络不通）
			fmt.Printf("Download failed from %s, reporting missing map task %d\n", url, i)

			// 汇报 Map 任务丢失
			reportArgs := ReportMissingArgs{MapTaskID: i}
			call("Coordinator.ReportMissingFile", &reportArgs, &ReportMissingReply{})

			// 放弃当前 Reduce 任务，等待 Map 重做
			return
		}

		// 解码 JSON
		dec := json.NewDecoder(resp.Body)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				// 【关键修复】只有 io.EOF 才是正常的结束
				if err == io.EOF {
					break
				}

				// 如果是其他错误（例如 unexpected EOF），说明传输中途中断
				fmt.Printf("Decode failed (network interruption) from %s: %v\n", url, err)
				resp.Body.Close()

				// 视为 Map Worker 故障，汇报并放弃
				reportArgs := ReportMissingArgs{MapTaskID: i}
				call("Coordinator.ReportMissingFile", &reportArgs, &ReportMissingReply{})
				return
			}
			intermediate = append(intermediate, kv)
		}
		resp.Body.Close()
	}

	// 3. 排序
	sort.Sort(ByKey(intermediate))

	// 4. 创建临时输出文件
	// 使用 "." 在当前目录创建，确保 os.Rename 不会跨分区
	tempFile, err := ioutil.TempFile(".", "mr-reduce-tmp-")
	if err != nil {
		log.Fatalf("cannot create temp file")
	}

	// 5. 聚合 Key 并调用 reducef
	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		output := reducef(intermediate[i].Key, values)

		// 格式化输出: KEY VALUE\n
		fmt.Fprintf(tempFile, "%v %v\n", intermediate[i].Key, output)

		i = j
	}

	// 6. 原子重命名 (mr-out-ReduceTaskID)
	tempFile.Close()
	finalName := fmt.Sprintf("mr-out-%d", reply.TaskID)

	// 检查 Rename 是否成功
	if err := os.Rename(tempFile.Name(), finalName); err != nil {
		fmt.Printf("Rename failed for %s: %v\n", finalName, err)
		os.Remove(tempFile.Name()) // 清理垃圾
		return                     // 不汇报完成，等待重试
	}

	// 7. 汇报完成
	reportArgs := ReportTaskArgs{Type: TaskReduce, TaskID: reply.TaskID}
	call("Coordinator.ReportTask", &reportArgs, &ReportTaskReply{})
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	var c *rpc.Client
	var err error

	// 【修改】根据模式选择连接方式
	if os.Getenv("DISTRIBUTED") == "true" {
		// AWS 模式：TCP
		host := os.Getenv("COORDINATOR_HOST")
		if host == "" {
			host = "127.0.0.1"
		}
		c, err = rpc.DialHTTP("tcp", host+coordinatorSock())
	} else {
		// 本地模式：Unix Socket
		sockname := coordinatorSock()
		c, err = rpc.DialHTTP("unix", sockname)
	}

	if err != nil {
		// 连接失败返回 false，让 Worker 优雅退出
		return false
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
