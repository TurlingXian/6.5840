package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/ioutil"
	"log"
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

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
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
		f, err := ioutil.TempFile("", "mr-map-tmp-")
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
	reportArgs := ReportTaskArgs{Type: TaskMap, TaskID: reply.TaskID}
	call("Coordinator.ReportTask", &reportArgs, &ReportTaskReply{})
}

// 执行 Reduce 任务
func doReduce(reducef func(string, []string) string, reply *GetTaskReply) {
	intermediate := []KeyValue{}

	// 1. 读取所有 Map 任务产生的中间文件 (mr-*-ReduceTaskID)
	for i := 0; i < reply.NMap; i++ {
		fileName := fmt.Sprintf("mr-%d-%d", i, reply.TaskID)
		file, err := os.Open(fileName)
		if err != nil {
			// 如果没有这个文件，可能该 Map 任务未产生对应 bucket 的数据，跳过
			continue
		}
		dec := json.NewDecoder(file)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			intermediate = append(intermediate, kv)
		}
		file.Close()
	}

	// 2. 排序
	sort.Sort(ByKey(intermediate))

	// 3. 创建临时输出文件
	tempFile, err := ioutil.TempFile("", "mr-reduce-tmp-")
	if err != nil {
		log.Fatalf("cannot create temp file")
	}

	// 4. 聚合 Key 并调用 reducef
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

	// 5. 原子重命名 (mr-out-ReduceTaskID)
	tempFile.Close()
	finalName := fmt.Sprintf("mr-out-%d", reply.TaskID)
	os.Rename(tempFile.Name(), finalName)

	// 6. 汇报完成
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
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
