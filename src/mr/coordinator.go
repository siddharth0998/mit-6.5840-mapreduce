package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

const (
	TaskNone   = 0
	TaskMap    = 1
	TaskReduce = 2
	TaskWait   = 3
	TaskExit   = 4
)

type TaskState int

const (
	Idle TaskState = iota
	InProgress
	Completed
)

type Coordinator struct {
	mu sync.Mutex

	files   []string
	nMap    int
	nReduce int

	mapState     []TaskState
	mapStartTime []time.Time

	reduceState     []TaskState
	reduceStartTime []time.Time

	intermediate [][]string
	phase        string
}

// Your code here -- RPC handlers for the worker to call.

//
// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
//

func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// map phase
	if c.phase == "map" {
		for i := 0; i < c.nMap; i++ {
			if c.mapState[i] == Idle {
				c.mapState[i] = InProgress
				c.mapStartTime[i] = time.Now()

				reply.TaskType = "Map"
				reply.File = c.files[i]
				reply.MapTaskNum = i
				reply.NReduce = c.nReduce
				reply.NMap = c.nMap
				return nil
			}
		}
		// any map task still running
		for i := 0; i < c.nMap; i++ {
			if c.mapState[i] == InProgress {
				reply.TaskType = "wait"
				return nil
			}
		}
		c.phase = "reduce"
	}

	// reduce phase
	if c.phase == "reduce" {
		for r := 0; r < c.nReduce; r++ {
			if c.reduceState[r] == Idle {
				c.reduceState[r] = InProgress
				c.reduceStartTime[r] = time.Now()

				reply.TaskType = "Reduce"
				reply.ReduceNum = r
				reply.Files = append([]string{}, c.intermediate[r]...)
				reply.NReduce = c.nReduce
				reply.NMap = c.nMap
				return nil
			}
		}
		// any reduce still running
		for r := 0; r < c.nReduce; r++ {
			if c.reduceState[r] == InProgress {
				reply.TaskType = "wait"
				return nil
			}
		}
		c.phase = "done"
	}
	reply.TaskType = "Exit"
	return nil
}

func (c *Coordinator) ReportMapDone(args *ReportMapDoneArgs, reply *ReportMapDoneReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.mapState[args.MapTaskNum] == Completed {
		return nil
	}
	c.mapState[args.MapTaskNum] = Completed

	// add intermediate files into reducer buckets
	for r, fname := range args.FielsPerReduce {
		c.intermediate[r] = append(c.intermediate[r], fname)
	}
	return nil
}

func (c *Coordinator) ReportReduceDone(args *ReportReduceDoneArgs, reply *ReportReduceDoneReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.reduceState[args.ReduceNum] = Completed
	return nil
}

// coordinator time out checker

func (c *Coordinator) taskTimeoutMonitor() {
	for {
		time.Sleep(time.Second)
		c.mu.Lock()
		if c.phase == "done" {
			c.mu.Unlock()
			return
		}

		if c.phase == "map" {
			for i := range c.mapState {
				if c.mapState[i] == InProgress && time.Since(c.mapStartTime[i]) > 10*time.Second {
					c.mapState[i] = Idle
				}
			}
		}

		if c.phase == "reduce" {
			for r := range c.reduceState {
				if c.reduceState[r] == InProgress && time.Since(c.reduceStartTime[r]) > 10*time.Second {
					c.reduceState[r] = Idle
				}
			}
		}
		c.mu.Unlock()
	}
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == "done"
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
		files:           files,
		nMap:            len(files),
		nReduce:         nReduce,
		mapState:        make([]TaskState, len(files)),
		mapStartTime:    make([]time.Time, len(files)),
		reduceState:     make([]TaskState, nReduce),
		reduceStartTime: make([]time.Time, nReduce),
		intermediate:    make([][]string, nReduce),
		phase:           "map",
	}
	go c.taskTimeoutMonitor()

	c.server()
	return &c
}
