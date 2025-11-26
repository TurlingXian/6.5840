package mr

import (
	"bytes"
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
	"strings"
	"time"
)

// ===== KV =====

type KeyValue struct {
	Key   string
	Value string
}
type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

func ihash(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// ===== Worker RPC：提供分片抓取 =====

type WorkerRPC struct {
	BaseDir string
}

func (w *WorkerRPC) FetchPartition(args *FetchArgs, reply *FetchReply) error {
	name := fmt.Sprintf("%s/mr-%d-%d", w.BaseDir, args.MapTaskID, args.ReduceTaskID)
	f, err := os.Open(name)
	if err != nil {
		reply.Exists = false
		reply.Data = nil
		return nil
	}
	defer f.Close()
	b, err := ioutil.ReadAll(f)
	if err != nil {
		return err
	}
	reply.Exists = true
	reply.Data = b
	return nil
}

// ===== Worker main =====

var myWorkerAddress string

func pickLocalIPv4() string {
	if ip := os.Getenv("WORKER_IP"); ip != "" {
		return ip
	}
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		if ipnet, ok := a.(*net.IPNet); ok && !ipnet.IP.IsLoopback() && ipnet.IP.To4() != nil {
			return ipnet.IP.String()
		}
	}
	return "127.0.0.1"
}

func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		log.Fatal("worker listen error:", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	host := "127.0.0.1"
	if os.Getenv("DISTRIBUTED") == "true" {
		host = pickLocalIPv4()
	}
	myWorkerAddress = fmt.Sprintf("%s:%d", host, port)

	_ = rpc.RegisterName("Worker", &WorkerRPC{BaseDir: "."})
	rpc.HandleHTTP()
	go http.Serve(ln, nil)

	for {
		args := GetTaskArgs{}
		reply := GetTaskReply{}
		if !call("Coordinator.GetTask", &args, &reply) {
			return
		}
		switch reply.Type {
		case TaskMap:
			doMap(mapf, &reply)
		case TaskReduce:
			doReduce(reducef, &reply)
		case TaskWait:
			time.Sleep(time.Second)
		case TaskExit:
			return
		}
	}
}

// ===== Map =====

func doMap(mapf func(string, string) []KeyValue, reply *GetTaskReply) {
	f, err := os.Open(reply.FileName)
	if err != nil {
		log.Fatalf("cannot open %v", reply.FileName)
	}
	content, err := ioutil.ReadAll(f)
	if err != nil {
		log.Fatalf("cannot read %v", reply.FileName)
	}
	_ = f.Close()

	kva := mapf(reply.FileName, string(content))

	encoders := make([]*json.Encoder, reply.NReduce)
	tmpFiles := make([]*os.File, reply.NReduce)
	for i := 0; i < reply.NReduce; i++ {
		tf, err := ioutil.TempFile(".", "mr-map-tmp-")
		if err != nil {
			log.Fatalf("cannot create temp file")
		}
		tmpFiles[i] = tf
		encoders[i] = json.NewEncoder(tf)
	}
	for _, kv := range kva {
		b := ihash(kv.Key) % reply.NReduce
		if err := encoders[b].Encode(&kv); err != nil {
			log.Fatalf("cannot encode kv")
		}
	}
	for i, tf := range tmpFiles {
		_ = tf.Close()
		final := fmt.Sprintf("mr-%d-%d", reply.TaskID, i)
		_ = os.Rename(tf.Name(), final)
	}

	rArgs := ReportTaskArgs{Type: TaskMap, TaskID: reply.TaskID, WorkerAddress: myWorkerAddress}
	call("Coordinator.ReportTask", &rArgs, &ReportTaskReply{})
}

// ===== Reduce =====

func doReduce(reducef func(string, []string) string, reply *GetTaskReply) {
	mode := strings.ToUpper(os.Getenv("MODE"))
	isADV := mode == "ADV"
	intermediate := make([]KeyValue, 0, 1024)

	// BASIC：直接从共享目录读取。
	if !isADV {
		for m := 0; m < reply.NMap; m++ {
			name := fmt.Sprintf("mr-%d-%d", m, reply.TaskID)
			f, err := os.Open(name)
			if err != nil {
				reportMissingAndReturn(m)
				return
			}
			dec := json.NewDecoder(f)
			for {
				var kv KeyValue
				if err := dec.Decode(&kv); err != nil {
					_ = f.Close()
					if err == io.EOF {
						break
					}
					// 文件损坏：触发回退重做
					reportMissingAndReturn(m)
					return
				}
				intermediate = append(intermediate, kv)
			}
			_ = f.Close()
		}
	} else {
		// ADV：只走 RPC（直连，有界重试；可选 coordinator 转发，不读盘）
		const (
			directMax = 3
			proxyMax  = 2
			baseDelay = 100 * time.Millisecond
		)
		useProxy := strings.ToLower(os.Getenv("COORD_PROXY")) == "forward"

		for m := 0; m < reply.NMap; m++ {
			addr := ""
			if m < len(reply.MapLocations) {
				addr = reply.MapLocations[m]
			}
			if addr == "" {
				reportMissingAndReturn(m)
				return
			}
			got := false

			// 1) 直连 worker
			for attempt := 0; attempt < directMax && !got; attempt++ {
				client, err := rpc.DialHTTP("tcp", addr)
				if err != nil {
					break // 对端不可达，改试代理
				}
				args := FetchArgs{MapTaskID: m, ReduceTaskID: reply.TaskID}
				var fr FetchReply
				callErr := client.Call("Worker.FetchPartition", &args, &fr)
				_ = client.Close()

				if callErr == nil && fr.Exists {
					dec := json.NewDecoder(bytes.NewReader(fr.Data))
					bad := false
					for {
						var kv KeyValue
						if err := dec.Decode(&kv); err != nil {
							if err == io.EOF {
								break
							}
							bad = true
							break
						}
						intermediate = append(intermediate, kv)
					}
					if !bad {
						got = true
						break
					}
				}
				time.Sleep(baseDelay << attempt)
			}

			// 2) 可选：coordinator 转发（不读盘，仅转发）
			if !got && useProxy {
				for attempt := 0; attempt < proxyMax && !got; attempt++ {
					var pr ProxyFetchReply
					ok := call("Coordinator.ProxyFetch", &ProxyFetchArgs{MapTaskID: m, ReduceTaskID: reply.TaskID}, &pr)
					if ok && pr.Exists {
						dec := json.NewDecoder(bytes.NewReader(pr.Data))
						bad := false
						for {
							var kv KeyValue
							if err := dec.Decode(&kv); err != nil {
								if err == io.EOF {
									break
								}
								bad = true
								break
							}
							intermediate = append(intermediate, kv)
						}
						if !bad {
							got = true
							break
						}
					}
					time.Sleep(baseDelay << attempt)
				}
			}

			if !got {
				reportMissingAndReturn(m)
				return
			}
		}
	}

	// 汇总输出
	sort.Sort(ByKey(intermediate))
	tf, err := ioutil.TempFile(".", "mr-reduce-tmp-")
	if err != nil {
		log.Fatalf("cannot create temp file")
	}
	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		vals := make([]string, 0, j-i)
		for k := i; k < j; k++ {
			vals = append(vals, intermediate[k].Value)
		}
		out := reducef(intermediate[i].Key, vals)
		fmt.Fprintf(tf, "%v %v\n", intermediate[i].Key, out)
		i = j
	}
	_ = tf.Close()
	final := fmt.Sprintf("mr-out-%d", reply.TaskID)
	if err := os.Rename(tf.Name(), final); err != nil {
		_ = os.Remove(tf.Name())
		return
	}

	rArgs := ReportTaskArgs{Type: TaskReduce, TaskID: reply.TaskID}
	call("Coordinator.ReportTask", &rArgs, &ReportTaskReply{})
}

func reportMissingAndReturn(mapID int) {
	_ = call("Coordinator.ReportMissingFile", &ReportMissingArgs{MapTaskID: mapID}, &ReportMissingReply{})
}

// ===== RPC helper =====

func call(rpcname string, args interface{}, reply interface{}) bool {
	var c *rpc.Client
	var err error
	if os.Getenv("DISTRIBUTED") == "true" {
		host := os.Getenv("COORDINATOR_HOST")
		if host == "" {
			host = "127.0.0.1"
		}
		c, err = rpc.DialHTTP("tcp", host+coordinatorSock())
	} else {
		sock := coordinatorSock()
		c, err = rpc.DialHTTP("unix", sock)
	}
	if err != nil {
		return false
	}
	defer c.Close()
	if err = c.Call(rpcname, args, reply); err != nil {
		return false
	}
	return true
}
