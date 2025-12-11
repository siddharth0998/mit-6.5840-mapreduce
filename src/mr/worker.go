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

	for {
		args := GetTaskArgs{}
		reply := GetTaskReply{}

		ok := call("Coordinator.GetTask", &args, &reply)
		if !ok {
			return
		}

		switch reply.TaskType {
		case "Map":
			runMapTask(reply, mapf)
		case "Reduce":
			runReduceTask(reply, reducef)
		case "wait":
			time.Sleep(time.Second)
		case "Exit":
			return
		}
	}
}

//Map Task

func runMapTask(reply GetTaskReply, mapf func(string, string) []KeyValue) {
	filename := reply.File

	content, err := ioutil.ReadFile(filename)
	if err != nil {
		log.Fatalf("cannot read %v", filename)
	}

	kva := mapf(filename, string(content))
	nReduce := reply.NReduce

	encFiles := make([]*os.File, nReduce)
	encoders := make([]*json.Encoder, nReduce)
	outNames := make([]string, nReduce)

	//create one intermediate file per reduce bucket
	for r := 0; r < nReduce; r++ {
		tmp, _ := ioutil.TempFile(".", "mr-tmp-*")
		encFiles[r] = tmp
		encoders[r] = json.NewEncoder(tmp)
	}

	// bucket key/value pairs by reduce index
	for _, kv := range kva {
		r := ihash(kv.Key) % reply.NReduce
		encoders[r].Encode(&kv)
	}

	//close & rename files
	for r := 0; r < nReduce; r++ {
		encFiles[r].Close()
		finalName := fmt.Sprintf("mr-%d-%d", reply.MapTaskNum, r)
		os.Rename(encFiles[r].Name(), finalName)
		outNames[r] = finalName
	}

	//report completion to coordinator
	mapDoneArgs := ReportMapDoneArgs{
		MapTaskNum:     reply.MapTaskNum,
		FielsPerReduce: outNames,
	}
	mapDoneReply := ReportMapDoneReply{}
	call("Coordinator.ReportMapDone", &mapDoneArgs, &mapDoneReply)
}

// Reduce task
func runReduceTask(reply GetTaskReply, reducef func(string, []string) string) {
	reduceID := reply.ReduceNum

	kvs := []KeyValue{}

	// read all intermediate files for this reduce bucket
	for _, fname := range reply.Files {
		f, err := os.Open(fname)
		if err != nil {
			continue
		}
		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kvs = append(kvs, kv)
		}
		f.Close()
	}

	//sort by keys
	sort.Slice(kvs, func(i, j int) bool { return kvs[i].Key < kvs[j].Key })

	//output file
	tmp, _ := ioutil.TempFile(".", "mr-out-tmp-*")

	i := 0
	for i < len(kvs) {
		j := i + 1
		for j < len(kvs) && kvs[j].Key == kvs[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kvs[k].Value)
		}

		output := reducef(kvs[i].Key, values)
		fmt.Fprintf(tmp, "%v %v\n", kvs[i].Key, output)
		i = j
	}

	tmp.Close()
	finalName := fmt.Sprintf("mr-out-%d", reduceID)
	os.Rename(tmp.Name(), finalName)

	// notify corrdinator
	reduceDoneArgs := ReportReduceDoneArgs{ReduceNum: reduceID}
	reduceDoneReply := ReportReduceDoneReply{}
	call("Coordinator.ReportReduceDone", &reduceDoneArgs, &reduceDoneReply)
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
