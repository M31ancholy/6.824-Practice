package raft

import (
	"fmt"
	"log"
	"strconv"
)

// Debugging
const Debug = false

func DPrintf(format string, a ...interface{}) {
	if Debug {
		log.Printf(format, a...)
	}
}

func DPrintfWithServer(rf *Raft, format string, a ...interface{}) {
	if Debug {
		str := fmt.Sprintf(format, a...)
		finalString := "Raft Server:" + strconv.Itoa(rf.me) + " Message: " + str
		log.Print(finalString)
	}
}
