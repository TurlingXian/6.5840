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

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// KeyValue sorting helpers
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

// Global variable to store this worker's address
var myWorkerAddress string

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// [ADVANCED] 1. Start Worker Server
	// In distributed mode, Map Worker needs to serve data to Reduce Workers.
	startWorkerServer()

	// 2. Main Loop
	for {
		args := GetTaskArgs{}
		reply := GetTaskReply{}

		// [ADVANCED - REQUIREMENT: Detect a coordinator failure]
		// We call the Coordinator. If call() returns false, it means the
		// coordinator is unreachable (network error) or has exited.
		// In this case, the Worker assumes the job is done and exits.
		if !call("Coordinator.GetTask", &args, &reply) {
			return // Exit worker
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

// Core Map Logic
func doMap(mapf func(string, string) []KeyValue, reply *GetTaskReply) {
	f, err := os.Open(reply.FileName)
	if err != nil {
		log.Printf("cannot open %v", reply.FileName)
		return
	}
	content, err := ioutil.ReadAll(f)
	if err != nil {
		log.Printf("cannot read %v", reply.FileName)
		return
	}
	f.Close()

	kva := mapf(reply.FileName, string(content))

	// Prepare temp files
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

	// Partition keys
	for _, kv := range kva {
		b := ihash(kv.Key) % reply.NReduce
		if err := encoders[b].Encode(&kv); err != nil {
			log.Fatalf("cannot encode kv")
		}
	}

	// Rename atomically
	for i, tf := range tmpFiles {
		tf.Close()
		final := fmt.Sprintf("mr-%d-%d", reply.TaskID, i)
		os.Rename(tf.Name(), final)
		// log.Printf("[Map] Created local file: %s", final)
	}

	// Report Completion
	// [ADVANCED] Send myWorkerAddress so Coordinator knows where data is.
	rArgs := ReportTaskArgs{Type: TaskMap, TaskID: reply.TaskID, WorkerAddress: myWorkerAddress}
	call("Coordinator.ReportTask", &rArgs, &ReportTaskReply{})
}

// Core Reduce Logic
func doReduce(reducef func(string, []string) string, reply *GetTaskReply) {
	mode := strings.ToUpper(os.Getenv("MODE"))
	isADV := mode == "ADV"
	intermediate := make([]KeyValue, 0, 1024)

	// Mode 1: Basic Shared Filesystem (Standard Lab)
	if !isADV {
		for m := 0; m < reply.NMap; m++ {
			name := fmt.Sprintf("mr-%d-%d", m, reply.TaskID)
			f, err := os.Open(name)
			if err != nil {
				// File missing? Report to coordinator to trigger re-map
				call("Coordinator.ReportMissingFile", &ReportMissingArgs{MapTaskID: m}, &ReportMissingReply{})
				return
			}
			dec := json.NewDecoder(f)
			for {
				var kv KeyValue
				if err := dec.Decode(&kv); err != nil {
					if err == io.EOF {
						break
					}
					f.Close()
					// Corrupt file
					call("Coordinator.ReportMissingFile", &ReportMissingArgs{MapTaskID: m}, &ReportMissingReply{})
					return
				}
				intermediate = append(intermediate, kv)
			}
			f.Close()
		}
	} else {
		// [ADVANCED] Mode 2: Distributed / No Shared FS
		// Fetch data via RPC from Map Workers.
		if !fetchFromWorkers(reply, &intermediate) {
			return
		}
	}

	// Sort and Apply Reduce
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
		output := reducef(intermediate[i].Key, vals)
		fmt.Fprintf(tf, "%v %v\n", intermediate[i].Key, output)
		i = j
	}
	tf.Close()

	// Atomic Rename
	final := fmt.Sprintf("mr-out-%d", reply.TaskID)
	if err := os.Rename(tf.Name(), final); err != nil {
		os.Remove(tf.Name())
		return
	}

	// Report Completion
	rArgs := ReportTaskArgs{Type: TaskReduce, TaskID: reply.TaskID}
	call("Coordinator.ReportTask", &rArgs, &ReportTaskReply{})
}

// [ADVANCED] Helper: Fetch logic for ADV mode
// Handles fetching data from multiple Map Workers via RPC.
func fetchFromWorkers(reply *GetTaskReply, intermediate *[]KeyValue) bool {
	// [ADVANCED - REQUIREMENT: Handle worker failures and delays]
	// We implement retry logic here.
	const (
		directMax = 3
		proxyMax  = 2
		baseDelay = 100 * time.Millisecond
	)
	useProxy := strings.ToLower(os.Getenv("COORD_PROXY")) == "forward"

	for m := 0; m < reply.NMap; m++ {
		// Get the specific Map Worker address from the reply
		addr := ""
		if m < len(reply.MapLocations) {
			addr = reply.MapLocations[m]
		}
		if addr == "" {
			// If address is empty, the file is missing. Report to Coordinator.
			call("Coordinator.ReportMissingFile", &ReportMissingArgs{MapTaskID: m}, &ReportMissingReply{})
			return false
		}
		got := false

		// 1) Direct Connect (Worker-to-Worker)
		// Try multiple times to avoid temporary network blips ("delays in sane way").
		for attempt := 0; attempt < directMax && !got; attempt++ {
			log.Printf("[Reduce] P2P Fetching: MapTask %d from %s (Attempt %d)", m, addr, attempt+1)
			client, err := rpc.DialHTTP("tcp", addr)
			if err != nil {
				// Connection failed, retry later
			} else {
				args := FetchArgs{MapTaskID: m, ReduceTaskID: reply.TaskID}
				var fr FetchReply
				callErr := client.Call("Worker.FetchPartition", &args, &fr)
				client.Close()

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
						*intermediate = append(*intermediate, kv)
					}
					if !bad {
						got = true
					}
				}
			}
			// Exponential backoff to avoid hammering a slow worker
			if !got {
				time.Sleep(baseDelay << attempt)
			}
		}

		// 2) Optional Proxy via Coordinator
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
						*intermediate = append(*intermediate, kv)
					}
					if !bad {
						got = true
					}
				}
				if !got {
					time.Sleep(baseDelay << attempt)
				}
			}
		}

		// [ADVANCED - REQUIREMENT: Recover from errors]
		// If we still can't get the data after retries, we assume the Map Worker
		// is permanently dead or unreachable. We report this to the Coordinator.
		// The Coordinator will then re-schedule the Map task on a different worker.
		if !got {
			call("Coordinator.ReportMissingFile", &ReportMissingArgs{MapTaskID: m}, &ReportMissingReply{})
			return false
		}
	}
	return true
}

// [ADVANCED] Worker Server Implementation
// Used to serve intermediate files to other workers.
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

// [ADVANCED] Start worker's own RPC server
func startWorkerServer() {
	ln, err := net.Listen("tcp", ":0") // Listen on a random available port
	if err != nil {
		log.Fatal("worker listen error:", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	host := "127.0.0.1"

	// Attempt to determine real IP in distributed environment
	if os.Getenv("DISTRIBUTED") == "true" {
		if ip := os.Getenv("WORKER_IP"); ip != "" {
			host = ip
		} else {
			addrs, _ := net.InterfaceAddrs()
			for _, a := range addrs {
				if ipnet, ok := a.(*net.IPNet); ok && !ipnet.IP.IsLoopback() && ipnet.IP.To4() != nil {
					host = ipnet.IP.String()
					break
				}
			}
		}
	}
	// Store my address to report to Coordinator later
	myWorkerAddress = fmt.Sprintf("%s:%d", host, port)

	log.Printf("[Worker] Started server at %s", myWorkerAddress)

	_ = rpc.RegisterName("Worker", &WorkerRPC{BaseDir: "."})
	rpc.HandleHTTP()
	go http.Serve(ln, nil)
}

// example function to show how to make an RPC call to the coordinator.
func CallExample() {
	args := ExampleArgs{}
	args.X = 99
	reply := ExampleReply{}
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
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

	// [ADVANCED] Connect via TCP if Distributed, else Unix Socket
	if os.Getenv("DISTRIBUTED") == "true" {
		host := os.Getenv("COORDINATOR_HOST")
		if host == "" {
			host = "127.0.0.1"
		}
		c, err = rpc.DialHTTP("tcp", host+coordinatorSock())
	} else {
		sockname := coordinatorSock()
		c, err = rpc.DialHTTP("unix", sockname)
	}

	if err != nil {
		// log.Fatal("dialing:", err)
		// [ADVANCED - REQUIREMENT: Detect coordinator failure]
		// If dial fails, we return false. The caller (Worker loop) will see this
		// and exit, satisfying the requirement to stop when the coordinator fails.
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
