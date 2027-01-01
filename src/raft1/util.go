package raft

import (
	"fmt"
	"log"
	"strconv"
)

// topics
const (
	RaftHeartbeat = "RaftHeartbeat"
	RaftLab3A     = "RaftLab3A"
	RaftLab3B     = "RaftLab3B"
)

var topicmap map[string]bool

// Debugging
const Debug = true

// log toggles
func init() {
	topicmap = make(map[string]bool)
	topicmap[RaftHeartbeat] = false
	topicmap[RaftLab3A] = false
	topicmap[RaftLab3B] = true
}

func DPrintf(format string, a ...interface{}) {
	if Debug {
		log.Printf(format, a...)
	}
}

func DPrintfWithServer(rf *Raft, format string, a ...interface{}) {
	if Debug {
		str := fmt.Sprintf(format, a...)
		finalString := "Raft Server:" + strconv.Itoa(rf.me) + ": " + str
		log.Print(finalString)
	}
}

func DPrintfWithServerAndTopic(rf *Raft, topic string, format string, a ...interface{}) {
	topicEnabled := topicmap[topic]
	if Debug && topicEnabled {
		str := fmt.Sprintf(format, a...)
		finalString := "Raft Server:" + strconv.Itoa(rf.me) + ": " + str
		log.Print(finalString)
	}
}
