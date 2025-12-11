package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
)

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type GetTaskArgs struct{}

type GetTaskReply struct {
	TaskType string

	File       string
	MapTaskNum int

	ReduceNum int
	Files     []string

	NReduce int
	NMap    int
}

type ReportMapDoneArgs struct {
	MapTaskNum     int
	FielsPerReduce []string
}

type ReportMapDoneReply struct{}

type ReportReduceDoneArgs struct {
	ReduceNum int
}

type ReportReduceDoneReply struct{}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
