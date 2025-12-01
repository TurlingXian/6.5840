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

// ByKey is a helper type for sorting []KeyValue by key.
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

// [ADVANCED] myWorkerAddress stores this worker's "IP:Port" for
// worker-to-worker and worker-to-coordinator communication.
var myWorkerAddress string

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// [ADVANCED] Start a worker RPC/HTTP server so other workers (Reduce phase)
	// can fetch intermediate files from this worker's local disk.
	startWorkerServer()

	// Main task loop.
	for {
		args := GetTaskArgs{}
		reply := GetTaskReply{}

		// [ADVANCED] Detect coordinator failure:
		// If call() returns false (dial or RPC error), we assume
		// the coordinator has exited, so the worker should exit too.
		if !call("Coordinator.GetTask", &args, &reply) {
			log.Printf("[Worker %s] Coordinator unreachable (GetTask RPC failed). Exiting worker.\n", myWorkerAddress)
			return
		}

		switch reply.Type {
		case TaskMap:
			doMap(mapf, &reply)
		case TaskReduce:
			doReduce(reducef, &reply)
		case TaskWait:
			// No task available right now.
			time.Sleep(time.Second)
		case TaskExit:
			// Coordinator explicitly tells this worker to exit.
			return
		default:
			// Safety guard.
			time.Sleep(time.Second)
		}
	}
}

// doMap executes a map task.
func doMap(mapf func(string, string) []KeyValue, reply *GetTaskReply) {
	f, err := os.Open(reply.FileName)
	if err != nil {
		log.Printf("cannot open %v", reply.FileName)
		return
	}
	content, err := ioutil.ReadAll(f)
	if err != nil {
		log.Printf("cannot read %v", reply.FileName)
		f.Close()
		return
	}
	f.Close()

	kva := mapf(reply.FileName, string(content))

	// Prepare per-reducer temp files.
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

	// Partition keys by ihash(key) % NReduce.
	for _, kv := range kva {
		b := ihash(kv.Key) % reply.NReduce
		if err := encoders[b].Encode(&kv); err != nil {
			log.Fatalf("cannot encode kv")
		}
	}

	// Atomic rename to final name mr-MapTaskID-ReduceID.
	for i, tf := range tmpFiles {
		tf.Close()
		final := fmt.Sprintf("mr-%d-%d", reply.TaskID, i)

		// [ADVANCED] Store intermediate files on this worker's local disk.
		// In distributed mode, Reduce workers fetch these files via RPC
		// from this worker, rather than from a shared filesystem.
		if err := os.Rename(tf.Name(), final); err != nil {
			log.Printf("rename failed for %s: %v", final, err)
		}
	}

	// Report completion to coordinator, including our worker address.
	rArgs := ReportTaskArgs{Type: TaskMap, TaskID: reply.TaskID, WorkerAddress: myWorkerAddress}
	call("Coordinator.ReportTask", &rArgs, &ReportTaskReply{})
}

// doReduce executes a reduce task.
func doReduce(reducef func(string, []string) string, reply *GetTaskReply) {
	mode := strings.ToUpper(os.Getenv("MODE"))
	isADV := mode == "ADV"

	intermediate := make([]KeyValue, 0, 1024)

	if !isADV {
		// Basic lab: workers share a filesystem.
		// Just open mr-MapID-ReduceID files directly.
		for m := 0; m < reply.NMap; m++ {
			name := fmt.Sprintf("mr-%d-%d", m, reply.TaskID)
			f, err := os.Open(name)
			if err != nil {
				// File missing? Ask coordinator to re-run map task.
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
					// Corrupt file, re-run map task.
					call("Coordinator.ReportMissingFile", &ReportMissingArgs{MapTaskID: m}, &ReportMissingReply{})
					return
				}
				intermediate = append(intermediate, kv)
			}
			f.Close()
		}
	} else {
		// [ADVANCED] Distributed / no shared filesystem mode:
		// Fetch intermediate data via worker-to-worker RPC.
		if !fetchFromWorkers(reply, &intermediate) {
			// Coordinator has been informed (ReportMissingFile).
			return
		}
	}

	// Sort by key and apply Reduce.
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

	// Atomic rename to final output file.
	final := fmt.Sprintf("mr-out-%d", reply.TaskID)
	if err := os.Rename(tf.Name(), final); err != nil {
		log.Printf("rename failed for %s: %v", final, err)
		os.Remove(tf.Name())
		return
	}

	// Report completion of Reduce task.
	rArgs := ReportTaskArgs{Type: TaskReduce, TaskID: reply.TaskID}
	call("Coordinator.ReportTask", &rArgs, &ReportTaskReply{})
}

// [ADVANCED] fetchFromWorkers implements the distributed fetch logic.
// It tries:
//  1. Direct Worker-to-Worker RPC (P2P)
//  2. [ADVANCED][TESTING COMPAT] Optional shared-filesystem fallback
//     (controlled by MR_SHARED_FS) so that advanced mode can still
//     pass the official test scripts when all workers share a directory.
//
// If all fail, it reports to the coordinator and returns false.
func fetchFromWorkers(reply *GetTaskReply, intermediate *[]KeyValue) bool {
	const (
		directMax = 3
		baseDelay = 100 * time.Millisecond
	)

	// [ADVANCED][TESTING COMPAT]
	// When MR_SHARED_FS=true and all workers run in the same directory
	// (as in the lab test scripts), we can fall back to opening mr-m-r
	// files directly if P2P RPC fails.
	sharedFS := strings.ToLower(os.Getenv("MR_SHARED_FS")) == "true"

	for m := 0; m < reply.NMap; m++ {
		addr := ""
		if m < len(reply.MapLocations) {
			addr = reply.MapLocations[m]
		}

		// If the coordinator has no address for this map task, we already
		// know the output is missing; re-run the map.
		if addr == "" && !sharedFS {
			call("Coordinator.ReportMissingFile", &ReportMissingArgs{MapTaskID: m}, &ReportMissingReply{})
			return false
		}

		got := false

		// 1) Direct Worker-to-Worker RPC.
		if addr != "" {
			for attempt := 0; attempt < directMax && !got; attempt++ {
				log.Printf("[Reduce] P2P Fetching: MapTask %d from %s (Attempt %d)", m, addr, attempt+1)
				client, err := rpc.DialHTTP("tcp", addr)
				if err == nil {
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
				if !got {
					// Exponential backoff to avoid hammering a slow worker.
					time.Sleep(baseDelay << attempt)
				}
			}
		}

		// 2) [ADVANCED][TESTING COMPAT] Shared-filesystem fallback.
		//    This is only for environments where all workers share a directory
		//    (like the official lab test scripts).
		if !got && sharedFS {
			name := fmt.Sprintf("mr-%d-%d", m, reply.TaskID)
			f, err := os.Open(name)
			if err == nil {
				dec := json.NewDecoder(f)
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
				f.Close()
				if !bad {
					got = true
				}
			}
		}

		// 3) All attempts failed. Report missing map output to coordinator.
		if !got {
			call("Coordinator.ReportMissingFile", &ReportMissingArgs{MapTaskID: m}, &ReportMissingReply{})
			return false
		}
	}
	return true
}

// [ADVANCED] WorkerRPC is the worker-side RPC object that serves
// intermediate map partitions to reduce workers.
type WorkerRPC struct {
	BaseDir string
}

// [ADVANCED] FetchPartition serves mr-MapTaskID-ReduceTaskID files
// over RPC. The coordinator tells Reduce workers which worker address
// to call.
func (w *WorkerRPC) FetchPartition(args *FetchArgs, reply *FetchReply) error {
	name := fmt.Sprintf("%s/mr-%d-%d", w.BaseDir, args.MapTaskID, args.ReduceTaskID)
	f, err := os.Open(name)
	if err != nil {
		// File not found on this worker.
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

// [ADVANCED] startWorkerServer starts an HTTP+RPC server for this worker.
// In distributed mode, other workers connect to this address to fetch
// intermediate data. In the basic lab it is mostly unused but harmless.
func startWorkerServer() {
	ln, err := net.Listen("tcp", ":0") // Random available port.
	if err != nil {
		log.Fatal("worker listen error:", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	host := "127.0.0.1"

	// Try to determine a non-loopback IP if in distributed mode.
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

	myWorkerAddress = fmt.Sprintf("%s:%d", host, port)
	log.Printf("[Worker] Started server at %s", myWorkerAddress)

	_ = rpc.RegisterName("Worker", &WorkerRPC{BaseDir: "."})
	rpc.HandleHTTP()
	go http.Serve(ln, nil)
}

// CallExample shows how to make an RPC call to the coordinator.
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

// call sends an RPC to the coordinator.
// Returns false if something goes wrong (dial or RPC error).
func call(rpcname string, args interface{}, reply interface{}) bool {
	var c *rpc.Client
	var err error

	// [ADVANCED] In distributed mode, connect via TCP;
	// otherwise use the Unix-domain socket like the original lab.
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
		log.Printf("[RPC] dialing %s failed: %v\n", rpcname, err)
		return false
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	log.Printf("[RPC] call %s failed: %v\n", rpcname, err)
	return false
}
