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
	"time"
)

// ====== KV and Sorting ======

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

// ====== Worker's Own RPC: Provide Partition Fetching ======

type WorkerRPC struct {
	BaseDir string // Current directory "."
}

func (w *WorkerRPC) FetchPartition(args *FetchArgs, reply *FetchReply) error {
	fname := fmt.Sprintf("%s/mr-%d-%d", w.BaseDir, args.MapTaskID, args.ReduceTaskID)
	f, err := os.Open(fname)
	if err != nil {
		reply.Exists = false
		reply.Data = nil
		return nil // File does not exist -> report missing logically, not an RPC error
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

// ====== Worker Main Loop ======

var myWorkerAddress string

// Pick a reachable IPv4 address (for distributed mode); supports WORKER_IP override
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

	// 1) Start Worker's own RPC Server (TCP :0)
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		log.Fatal("worker listen error:", err)
	}
	// Combine to form an externally reachable ip:port (local=127.0.0.1, distributed=internal IP)
	port := ln.Addr().(*net.TCPAddr).Port
	host := "127.0.0.1"
	if os.Getenv("DISTRIBUTED") == "true" {
		host = pickLocalIPv4()
	}
	myWorkerAddress = fmt.Sprintf("%s:%d", host, port)

	_ = rpc.RegisterName("Worker", &WorkerRPC{BaseDir: "."})
	rpc.HandleHTTP()
	go http.Serve(ln, nil)

	// 2) Poll for tasks
	for {
		args := GetTaskArgs{}
		reply := GetTaskReply{}
		// [Advanced Requirement] Detect coordinator failure
		// If the call fails (returns false), it usually means the coordinator
		// has exited (job done) or crashed. The worker should exit gracefully.
		if !call("Coordinator.GetTask", &args, &reply) {
			// Coordinator has exited -> worker exits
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

// ====== Map ======

func doMap(mapf func(string, string) []KeyValue, reply *GetTaskReply) {
	// 1) Read input
	f, err := os.Open(reply.FileName)
	if err != nil {
		log.Fatalf("cannot open %v", reply.FileName)
	}
	content, err := ioutil.ReadAll(f)
	if err != nil {
		log.Fatalf("cannot read %v", reply.FileName)
	}
	_ = f.Close()

	// 2) Call mapf
	kva := mapf(reply.FileName, string(content))

	// 3) Create temp files and encoders for each reduce bucket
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

	// 4) Write to corresponding bucket
	for _, kv := range kva {
		b := ihash(kv.Key) % reply.NReduce
		if err := encoders[b].Encode(&kv); err != nil {
			log.Fatalf("cannot encode kv")
		}
	}

	// 5) Atomic rename
	for i, tf := range tmpFiles {
		_ = tf.Close()
		final := fmt.Sprintf("mr-%d-%d", reply.TaskID, i)
		_ = os.Rename(tf.Name(), final)
	}

	// 6) Report completion (include own RPC address)
	rArgs := ReportTaskArgs{
		Type:          TaskMap,
		TaskID:        reply.TaskID,
		WorkerAddress: myWorkerAddress,
	}
	call("Coordinator.ReportTask", &rArgs, &ReportTaskReply{})
}

// ====== Reduce (Fetch Map partitions via RPC) ======

func doReduce(reducef func(string, []string) string, reply *GetTaskReply) {
	intermediate := make([]KeyValue, 0, 1024)

	if os.Getenv("DISTRIBUTED") == "true" {
		// ------ Distributed: worker <-> worker fetch via RPC ------
		const maxAttempts = 2
		for m := 0; m < reply.NMap; m++ {
			addr := ""
			if m < len(reply.MapLocations) {
				addr = reply.MapLocations[m]
			}
			if addr == "" {
				reportMissingAndReturn(m)
				return
			}
			ok := false
			for attempt := 0; attempt < maxAttempts; attempt++ {
				client, err := rpc.DialHTTP("tcp", addr)
				if err != nil {
					break
				}
				args := FetchArgs{MapTaskID: m, ReduceTaskID: reply.TaskID}
				var fr FetchReply
				rpcErr := client.Call("Worker.FetchPartition", &args, &fr)
				_ = client.Close()
				if rpcErr == nil && fr.Exists {
					dec := json.NewDecoder(bytes.NewReader(fr.Data))
					for {
						var kv KeyValue
						if err := dec.Decode(&kv); err != nil {
							if err == io.EOF {
								break
							}
							goto RETRY_RPC
						}
						intermediate = append(intermediate, kv)
					}
					ok = true
					break
				}
			RETRY_RPC:
			}
			if !ok {
				reportMissingAndReturn(m)
				return
			}
		}
	} else {
		// ------ Local test: read mr-m-r files directly from shared directory ------
		for m := 0; m < reply.NMap; m++ {
			name := fmt.Sprintf("mr-%d-%d", m, reply.TaskID)
			f, err := os.Open(name)
			if err != nil {
				// A map partition is missing: fallback to let coordinator re-do that map
				reportMissingAndReturn(m)
				return
			}
			dec := json.NewDecoder(f)
			for {
				var kv KeyValue
				if err := dec.Decode(&kv); err != nil {
					if err == io.EOF {
						break
					}
					_ = f.Close()
					// Treated as corrupted/incomplete, trigger fallback
					reportMissingAndReturn(m)
					return
				}
				intermediate = append(intermediate, kv)
			}
			_ = f.Close()
		}
	}

	// Sort and Reduce (same as existing logic)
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

// ====== RPC Helper Functions for Coordinator ======

func call(rpcname string, args interface{}, reply interface{}) bool {
	var c *rpc.Client
	var err error

	if os.Getenv("DISTRIBUTED") == "true" {
		host := os.Getenv("COORDINATOR_HOST")
		if host == "" {
			host = "127.0.0.1"
		}
		c, err = rpc.DialHTTP("tcp", host+coordinatorSock()) // host+":1234"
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
