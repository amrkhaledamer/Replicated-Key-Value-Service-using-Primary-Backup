package kvservice

import (
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"strconv"
	"sync"
	"syscall"
	"sysmonitor"
	"time"
)

// Debugging
const Debug = 0

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug > 0 {
		n, err = fmt.Printf(format, a...)
	}
	return
}

type KVServer struct {
	l           net.Listener
	dead        bool // for testing
	unreliable  bool // for testing
	id          string
	monitorClnt *sysmonitor.Client
	view        sysmonitor.View
	done        sync.WaitGroup
	finish      chan interface{}

	// Add your declarations here.
	db         map[string]string
	mu         sync.Mutex
	opMu       sync.Mutex
	ClientReqs map[string]StoredReply
}

func (server *KVServer) Put(args *PutArgs, reply *PutReply) error {
	// Your code here.
	server.opMu.Lock()
	defer server.opMu.Unlock()

	for {
		server.mu.Lock()

		// check if server primary to handle request
		if server.id != server.view.Primary {
			server.mu.Unlock()
			reply.Err = ErrWrongServer
			return nil
		}

		// handle duplicate request
		result := server.ClientReqs[args.ClientId]
		if result.ReqId == args.ReqId { // duplicate
			server.mu.Unlock()
			reply.Err = result.Err
			reply.PreviousValue = result.PreviousValue
			return nil
		}

		var cValue string
		var pValue string
		if args.DoHash {
			pValue = server.db[args.Key]
			hash_output := hash(pValue + args.Value)
			cValue = strconv.Itoa(int(hash_output))
		} else {
			cValue = args.Value
		}

		backup := server.view.Backup
		if backup == "" {
			server.db[args.Key] = cValue
			reply.PreviousValue = pValue
			reply.Err = OK
			server.ClientReqs[args.ClientId] = StoredReply{
				ReqId:         args.ReqId,
				PreviousValue: reply.PreviousValue,
				Err:           reply.Err,
			}
			server.mu.Unlock()
			return nil
		}
		server.mu.Unlock()

		ptb_args := &SendPutArgs{
			Key:       args.Key,
			Value:     args.Value,
			DoHash:    args.DoHash,
			ClientId:  args.ClientId,
			ReqId:     args.ReqId,
			CompValue: cValue,
			PrevValue: pValue,
		}
		ptb_reply := &SendPutReply{}
		ok := call(backup, "KVServer.SendPut", ptb_args, ptb_reply)
		if !ok || ptb_reply.Err != OK {
			time.Sleep(sysmonitor.PingInterval)
			continue
		}

		server.mu.Lock()
		if server.id != server.view.Primary || server.view.Backup != backup {
			server.mu.Unlock()
			reply.Err = ErrWrongServer
			return nil
		}

		// update locally after backup
		server.db[args.Key] = cValue
		reply.PreviousValue = pValue
		reply.Err = OK

		// store in ClientReqs map for duplicate request handling
		server.ClientReqs[args.ClientId] = StoredReply{
			ReqId:         args.ReqId,
			PreviousValue: reply.PreviousValue,
			Err:           reply.Err,
		}
		server.mu.Unlock()
		return nil
	}
}

func (server *KVServer) Get(args *GetArgs, reply *GetReply) error {
	// Your code here.
	server.opMu.Lock()
	defer server.opMu.Unlock()

	server.mu.Lock()

	// check if server primary to handle client request
	if server.id != server.view.Primary {
		server.mu.Unlock()
		reply.Err = ErrWrongServer
		return nil
	}

	// handle duplicate request
	result := server.ClientReqs[args.ClientId]
	if result.ReqId == args.ReqId { // duplicate
		server.mu.Unlock()
		reply.Err = result.Err
		reply.Value = result.Value
		return nil
	}

	backup := server.view.Backup
	server.mu.Unlock()

	// check backup first
	if backup != "" {
		ptb_args := &SendGetArgs{Key: args.Key, ClientId: args.ClientId, ReqId: args.ReqId}
		ptb_reply := &SendGetReply{}

		ok := call(backup, "KVServer.SendGet", ptb_args, ptb_reply)
		if !ok || ptb_reply.Err == ErrWrongServer {
			reply.Err = ErrWrongServer
			return nil
		}
	}

	server.mu.Lock()
	defer server.mu.Unlock()

	if server.id != server.view.Primary || server.view.Backup != backup {
		reply.Err = ErrWrongServer
		return nil
	}

	// get value locally
	value, x := server.db[args.Key]
	if !x {
		reply.Err = ErrNoKey
		reply.Value = ""
	} else {
		reply.Err = OK
		reply.Value = value
	}

	server.ClientReqs[args.ClientId] = StoredReply{ReqId: args.ReqId, Value: reply.Value, Err: reply.Err}
	return nil
}

// rpc handlers (primary->backup) ===========================================================
func (server *KVServer) SendPut(args *SendPutArgs, reply *SendPutReply) error {
	server.mu.Lock()
	defer server.mu.Unlock()

	if server.id != server.view.Backup {
		reply.Err = ErrWrongServer
		return nil
	}

	result := server.ClientReqs[args.ClientId]
	if result.ReqId == args.ReqId { //duplicate
		reply.Err = result.Err
		reply.PreviousValue = result.PreviousValue
		return nil
	}

	server.db[args.Key] = args.CompValue
	reply.PreviousValue = args.PrevValue
	reply.Err = OK

	server.ClientReqs[args.ClientId] = StoredReply{ReqId: args.ReqId, PreviousValue: reply.PreviousValue, Err: reply.Err}
	return nil
}

func (server *KVServer) SendGet(args *SendGetArgs, reply *SendGetReply) error {
	server.mu.Lock()
	defer server.mu.Unlock()

	if server.id != server.view.Backup {
		reply.Err = ErrWrongServer
		return nil
	}

	result := server.ClientReqs[args.ClientId]
	if result.ReqId == args.ReqId { //duplicate
		reply.Err = result.Err
		reply.Value = result.Value
		return nil
	}

	value, x := server.db[args.Key]
	if !x {
		reply.Err = ErrNoKey
		reply.Value = ""
	} else {
		reply.Err = OK
		reply.Value = value
	}
	server.ClientReqs[args.ClientId] = StoredReply{ReqId: args.ReqId, Value: reply.Value, Err: reply.Err}
	return nil
}

func (server *KVServer) Sync(args *SyncDBArgs, reply *SyncDBReply) error {
	server.mu.Lock()
	defer server.mu.Unlock()

	server.db = make(map[string]string)
	for key, value := range args.DB { //copy
		server.db[key] = value
	}

	server.ClientReqs = make(map[string]StoredReply)
	for clientId, result := range args.ClientReqs { //copy
		server.ClientReqs[clientId] = result
	}
	reply.Err = OK
	return nil
}

//=========================================================================================

// ping the view server periodically.
func (server *KVServer) tick() {

	// This line will give an error initially as view and err are not used.
	view, err := server.monitorClnt.Ping(server.view.Viewnum)

	// Your code here.
	if err != nil {
		fmt.Printf("ping: %v\n", err)
		return
	}

	server.mu.Lock()
	defer server.mu.Unlock()

	if server.id == view.Primary && view.Backup != "" && view.Backup != server.view.Backup {
		// If primary and there is a new backup, send state to the new backup
		args := &SyncDBArgs{DB: server.db, ClientReqs: server.ClientReqs}
		reply := &SyncDBReply{}
		ok := call(view.Backup, "KVServer.Sync", args, reply)
		if !ok || reply.Err != OK {
			return
		}
	}

	server.view = view
}

// tell the server to shut itself down.
// please do not change this function.
func (server *KVServer) Kill() {
	server.dead = true
	server.l.Close()
}

func StartKVServer(monitorServer string, id string) *KVServer {
	server := new(KVServer)
	server.id = id
	server.monitorClnt = sysmonitor.MakeClient(id, monitorServer)
	server.view = sysmonitor.View{}
	server.finish = make(chan interface{})

	// Add your server initializations here
	// ==================================
	server.db = make(map[string]string)
	server.ClientReqs = make(map[string]StoredReply)
	//====================================

	rpcs := rpc.NewServer()
	rpcs.Register(server)

	os.Remove(server.id)
	l, e := net.Listen("unix", server.id)
	if e != nil {
		log.Fatal("listen error: ", e)
	}
	server.l = l

	// please do not make any changes in the following code,
	// or do anything to subvert it.

	go func() {
		for server.dead == false {
			conn, err := server.l.Accept()
			if err == nil && server.dead == false {
				if server.unreliable && (rand.Int63()%1000) < 100 {
					// discard the request.
					conn.Close()
				} else if server.unreliable && (rand.Int63()%1000) < 200 {
					// process the request but force discard of reply.
					c1 := conn.(*net.UnixConn)
					f, _ := c1.File()
					err := syscall.Shutdown(int(f.Fd()), syscall.SHUT_WR)
					if err != nil {
						fmt.Printf("shutdown: %v\n", err)
					}
					server.done.Add(1)
					go func() {
						rpcs.ServeConn(conn)
						server.done.Done()
					}()
				} else {
					server.done.Add(1)
					go func() {
						rpcs.ServeConn(conn)
						server.done.Done()
					}()
				}
			} else if err == nil {
				conn.Close()
			}
			if err != nil && server.dead == false {
				fmt.Printf("KVServer(%v) accept: %v\n", id, err.Error())
				server.Kill()
			}
		}
		DPrintf("%s: wait until all request are done\n", server.id)
		server.done.Wait()
		// If you have an additional thread in your solution, you could
		// have it read to the finish channel to hear when to terminate.
		close(server.finish)
	}()

	server.done.Add(1)
	go func() {
		for server.dead == false {
			server.tick()
			time.Sleep(sysmonitor.PingInterval)
		}
		server.done.Done()
	}()

	return server
}
