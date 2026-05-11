package kvservice

import (
	"crypto/rand"
	"hash/fnv"
	"math/big"
)

const (
	OK             = "OK"
	ErrNoKey       = "ErrNoKey"
	ErrWrongServer = "ErrWrongServer"
)

type Err string

type PutArgs struct {
	Key    string
	Value  string
	DoHash bool // For PutHash
	// Add your definitions here.
	ClientId string
	ReqId int64
	// Field names should start with capital letters for RPC to work.
}

type PutReply struct {
	Err           Err
	PreviousValue string // For PutHash
}

type GetArgs struct {
	Key string
	// Add your definitions here.
	ClientId string
	ReqId int64
}


type GetReply struct {
	Err   Err
	Value string
}

// Add your RPC definitions here.
//======================================
// from primary -> backup
type SendPutArgs struct {
	Key    string
	Value  string
	DoHash bool 
	ClientId string
	ReqId int64
	CompValue string 
	PrevValue string
}

type SendPutReply struct {
	Err Err
	PreviousValue string
}

type SendGetArgs struct {
	Key string
	ClientId string
	ReqId int64
}


type SendGetReply struct {
	Err Err
	Value string
}


type StoredReply struct {
	ReqId int64
	Value string    		// get
	PreviousValue string   // putHash
	Err Err
}

// sync new backupp
type SyncDBArgs struct {
	DB map[string]string
	ClientReqs map[string]StoredReply

}

type SyncDBReply struct {
	Err Err
}

// ======================================

func hash(s string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(s))
	return h.Sum32()
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}
