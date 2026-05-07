package kvservice

import (
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"sync"
	"syscall"
	"sysmonitor"
	"time"
	"strconv"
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
	db map[string]string
	mu sync.Mutex
}

func (server *KVServer) Put(args *PutArgs, reply *PutReply) error {
	// Your code here.
	server.mu.Lock()
	defer server.mu.Unlock()

	//check if server primary to handle request
	if server.id != server.view.Primary {
		reply.Err = ErrWrongServer
		return nil
	}

	//before client send to backup
	if server.view.Backup != "" {
		ptb_args := &sendPutArgs{Key: args.Key, Value: args.Value, DoHash: args.DoHash}
		ptb_reply := &sendPutReply{}

		ok := call(server.view.Backup, "KVServer.SendPut", ptb_args, ptb_reply)
		if !ok || ptb_reply.Err != OK {
			reply.Err = ErrWrongServer
			return nil
		}
	}

	//update locally after backup updated
	if args.DoHash {
		old := server.db[args.Key]

		hash_output := hash(old + args.Value)
		new := strconv.Itoa(int(hash_output))

		reply.PreviousValue = old
		reply.Err = OK
		server.db[args.Key] = new
	} else {
		server.db[args.Key] = args.Value
		reply.Err = OK
	}

	return nil
}


func (server *KVServer) Get(args *GetArgs, reply *GetReply) error {
	// Your code here.
	server.mu.Lock()
	defer server.mu.Unlock()

	//check if server primary to handle client request
	if server.id != server.view.Primary {
		reply.Err = ErrWrongServer
		return nil
	}

	//check backup first
	if server.view.Backup != "" {
		ptb_args := &sendGetArgs{Key: args.Key}
		ptb_reply := &sendGetReply{}

		ok := call(server.view.Backup, "KVServer.SendGet", ptb_args, ptb_reply)
		if !ok || ptb_reply.Err != OK {
			reply.Err = ErrWrongServer
			return nil
		}
	}

	//get value locally
	value, x := server.db[args.Key]
	if !x {
		reply.Err = ErrNoKey
		reply.Value = ""
	} else {
		reply.Err = OK
		reply.Value = value
	}
	
	return nil
}

//rpc handlers (primary->backup) ===========================================================
func (server *KVServer) SendPut(args *sendPutArgs, reply *sendPutReply) error {
	server.mu.Lock()
	defer server.mu.Unlock()

	if args.DoHash {
		old := server.db[args.Key]
		hash_output := hash(old + args.Value)
		new := strconv.Itoa(int(hash_output))
		reply.PreviousValue = old
		server.db[args.Key] = new
	} else {
		server.db[args.Key] = args.Value
	}
	reply.Err = OK
	return nil
}

func (server *KVServer) SendGet(args *sendGetArgs, reply *sendGetReply) error {
	server.mu.Lock()
	defer server.mu.Unlock()

	value, x := server.db[args.Key]
	if !x {
		reply.Err = ErrNoKey
		reply.Value = ""
	} else {
		reply.Err = OK
		reply.Value = value
	}
	return nil
}

func (server *KVServer) Sync(args *syncDBArgs, reply *syncDBReply) error {
	server.mu.Lock()
	defer server.mu.Unlock()

	server.db = make(map[string]string)
	for key, value := range args.DB { //copy
		server.db[key] = value  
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
	if err!= nil {
		fmt.Printf("ping: %v\n", err)
		return
}

	server.mu.Lock()
	defer server.mu.Unlock()

	if server.id == view.Primary && view.Backup != "" && view.Backup != server.view.Backup {
		// If primary and there is a new backup, send state to the new backup
		args := &syncDBArgs{DB: server.db}
		reply := &syncDBReply{}
		call(view.Backup, "KVServer.Sync", args, reply)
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
