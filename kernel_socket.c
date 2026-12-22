#include "kernel_streams.h"
#include "kernel_cc.h"
#include "kernel_pipe.h"
#include "tinyos.h"

typedef enum {
	SOCKET_LISTENER, 
	SOCKET_UNBOUND,
	SOCKET_PEER
} socket_type;

typedef struct socket_control_block socket_cb;

typedef struct listener_socket {
	rlnode queue; /*queue of client requests to listener*/ 
	CondVar req_available; /*Condition Variable when queue is empty */
} listener_s;

typedef struct peer_socket {
	socket_cb* peer; /*Other peer socket from the peer connection */
	pipe_cb* write_pipe; /*Buffer (pipe) which THIS socket writes to */
	pipe_cb* read_pipe; /*Buffer (pipe) which THIS socket reads from */
} peer_s;

struct socket_control_block {
	uint refcount; /*Amount of FCBs + Threads connected/sleeping for the socket.
					Used to prevent bugs in case of active threads after 
					freeing the socket. For example if FCB->refcount==0 then 
					free(scb) which would cause bugs if there are still threads sleeping*/
	FCB* fcb;	
	socket_type type; 
	port_t port; 

	union { /*type defines the type of socket in union (sockets cannot be listeners and peers at the same time)*/
		listener_s listener_s;
		peer_s peer_s;
	};
};

typedef struct connection_request {
	int admitted;	/*(boolean): 0 until Accept() admits it, then 1*/
	socket_cb* peer; /* client's socket control block */
	CondVar connected_cv; /* Client's condition variable while waiting in queue */
	rlnode queue_node; /* Intruisive list node queue of requests*/
} connection_request;

socket_cb* PORT_MAP[MAX_PORT + 1] = {NULL}; /* index 0 is NOPORT so we need +1 memory slots*/

int socket_read(void* sock, char* buf, unsigned int size);
int socket_write(void* sock, const char* buf, unsigned int size);
int socket_close(void* sock);

/*Only one socket_file_ops structure here because sockets can read and write*/
static file_ops socket_file_ops = {
	.Open = NULL,
	.Read = socket_read,
	.Write = socket_write, 
	.Close = socket_close
};



Fid_t sys_Socket(port_t port)
{
	if (port < NOPORT || port > MAX_PORT)
		return NOFILE;	

	/*reserve 1 fcb and its fid (fd)*/
	Fid_t fid;
	FCB* fcb;
	if (!FCB_reserve(1, &fid, &fcb))
		return NOFILE;
	
	socket_cb* scb = (socket_cb*)xmalloc(sizeof(socket_cb));
	scb->refcount = 1;
	scb->fcb = fcb;
	scb->type = SOCKET_UNBOUND;
	scb->port = port;

	fcb->streamobj = scb;
	fcb->streamfunc = &socket_file_ops;

	return fid;
}

/*helper function to get the socket from an fid.*/
static socket_cb* get_scb(Fid_t fid) {
	FCB* fcb = get_fcb(fid);
	/*if fcb doesnt exist or is not connected to a socket: return NULL*/
	if (fcb == NULL || fcb->streamfunc != &socket_file_ops) 
		return NULL;
	return (socket_cb*)fcb->streamobj;
}

int sys_Listen(Fid_t sock) /* turns an unbound socket into a listener*/
{
	socket_cb* scb = get_scb(sock);
	/*return -1 if: socket is null, port is (NOPORT), port is already being used, socket type is not unbound */
	if (scb == NULL || scb->port == NOPORT || PORT_MAP[scb->port] != NULL || scb->type != SOCKET_UNBOUND) 
		return -1;
	
	PORT_MAP[scb->port] = scb; /*add the socket to the port map*/
	scb->type = SOCKET_LISTENER;
	rlnode_init(&scb->listener_s.queue, NULL); /*initiate the request queue (empty)*/
	scb->listener_s.req_available = COND_INIT;

	return 0;
}



/*waits for a client request (Connect()), creates the server's socket, connects them with pipes*/
Fid_t sys_Accept(Fid_t lsock)
{
	socket_cb* lscb = get_scb(lsock);
	/*if socket is not a listener (or is null) return NOFILE*/
	if (lscb == NULL || lscb->type != SOCKET_LISTENER)
		return NOFILE;

	lscb->refcount++; /*increase refcount for the possibility of a sleeping thread*/
	while (is_rlist_empty(&lscb->listener_s.queue) && PORT_MAP[lscb->port] == lscb) {
		kernel_wait(&lscb->listener_s.req_available, SCHED_IO);
	}
	
	/*in calse listener was closed while it was sleeping, free the listener and return NOFILE*/
	if (PORT_MAP[lscb->port] != lscb) {
		lscb->refcount--;
		if (lscb->refcount == 0)
			free(lscb);
		
		return NOFILE;
	}

	/*pop the first request from the queue and cast its data tp a connection_request structure*/
	rlnode* req_node = rlist_pop_front(&lscb->listener_s.queue);
	connection_request* req = (connection_request*)req_node->obj;

	Fid_t peer_fid = sys_Socket(NOPORT); /*initialize the server socket*/

	/*if there are no file descriptors left, free the listener and return NOFILE*/
	if (peer_fid == NOFILE) {
		lscb->refcount--;
		if (lscb->refcount == 0)
			free(lscb);
		
		return NOFILE;
	}

	socket_cb* peer1 = req->peer; /*PEER 1 = client's peer socket*/
	socket_cb* peer2 = get_scb(peer_fid); /*PEER 2 = server's peer socket*/

	req->admitted = 1; 
	
	/*make both sockets peer type*/
	peer1->type = SOCKET_PEER;
	peer2->type = SOCKET_PEER;
	/*make the peer of each socket the coresponding peer*/
	peer1->peer_s.peer = peer2;
	peer2->peer_s.peer = peer1;

	/*initialize the two pipes connecting the peer sockets*/
	pipe_cb* pipe1 = (pipe_cb*)xmalloc(sizeof(pipe_cb));
	pipe_cb* pipe2 = (pipe_cb*)xmalloc(sizeof(pipe_cb));

	pipe1->reader = peer2->fcb; /*server reads from pipe 1*/
	pipe1->writer = peer1->fcb; /*client writes to pipe 1*/
	pipe2->reader = peer1->fcb; /*client reads from pipe 2*/
	pipe2->writer = peer2->fcb; /*server writes to pipe 2*/

	/*initialize pipe's parameters*/
	pipe1->has_data = COND_INIT;
	pipe1->has_space = COND_INIT;
	pipe2->has_data = COND_INIT;
	pipe2->has_space = COND_INIT;
	pipe1->w_position = 0;
	pipe1->r_position = 0;
	pipe1->count = 0;
	pipe2->w_position = 0;
	pipe2->r_position = 0;
	pipe2->count = 0;

	/*Wire the peer sockets to the pipes*/
	peer1->peer_s.read_pipe = pipe2; /*client reads from pipe 2*/
	peer1->peer_s.write_pipe = pipe1; /*client writes to pipe 1*/
	peer2->peer_s.read_pipe = pipe1; /*server reads from pipe 1*/
	peer2->peer_s.write_pipe = pipe2; /*server writes to pipe 2*/

	kernel_signal(&req->connected_cv); /*wake up the client with the CV.
					(Use kernel_signal instead of kernel_broadcast to wake up only one thread on that cv)*/

	lscb->refcount--;
	if (lscb->refcount == 0)
		free(lscb);
	return peer_fid;
	
}

/*Pushes a request onto the listener's queue and waits up to timeout for the listener to Accept() and admit it*/
int sys_Connect(Fid_t sock, port_t port, timeout_t timeout)
{
	socket_cb* scb = get_scb(sock); /*client's socket*/
	/*check if socket is null, if socket type is not unbound, if port is inside the limits and if the socket of that port exists*/
	if (scb == NULL || scb->type != SOCKET_UNBOUND || port <= NOPORT || port > MAX_PORT) {
		return -1;
	}
	
	socket_cb* lscb = PORT_MAP[port];
	if (lscb == NULL)
		return -1;

	scb->refcount++; /*increase the refcount of the client's socket to protect it*/

	/*initialize the connection request*/
	connection_request req;
	req.admitted = 0;
	req.peer = scb;  /*request's peer is the client*/
	req.connected_cv = COND_INIT;
	rlnode_init(&req.queue_node, &req);

	/*push the new connection request into the listener's queue*/
	rlist_push_back(&lscb->listener_s.queue, &req.queue_node);
	kernel_signal(&lscb->listener_s.req_available); /*wake up the listener if he is sleeping*/

	TimerDuration dur = (timeout == NO_TIMEOUT) ? NO_TIMEOUT : timeout * 1000ul;  /*change timeout from miliseconds to microseconds and to TimerDuration type*/
	/*kernel_wait for the CV or the timeout*/
	while (req.admitted == 0) {
		if (!kernel_timedwait(&req.connected_cv, SCHED_IO, dur))
			break;
	}

	scb->refcount--;
	if (scb->refcount == 0)
		free(scb);

	/*if the request timed out then remove it from the listener's request queue and return -1*/
	if (req.admitted == 0) {
		rlist_remove(&req.queue_node);
		return -1;
	}

	/*if the request was accepted return 0*/
	return 0;
}

/*shuts down connection between the peer socket and its write pipe, read pipe, or both pipes*/
int sys_ShutDown(Fid_t sock, shutdown_mode how)
{
	socket_cb* scb = get_scb(sock);

	if (scb==NULL || scb->type != SOCKET_PEER)
		return -1;
	
	switch (how) { /*if not null: pipe_close and make it null*/
		case SHUTDOWN_READ: 
		if (scb->peer_s.read_pipe != NULL) {
			pipe_reader_close(scb->peer_s.read_pipe);
			scb->peer_s.read_pipe = NULL;
		}
		break; 
		
		case SHUTDOWN_WRITE:
		if (scb->peer_s.write_pipe != NULL) {
			pipe_writer_close(scb->peer_s.write_pipe);
			scb->peer_s.write_pipe = NULL;
		}
		break; 

		case SHUTDOWN_BOTH:
		if (scb->peer_s.read_pipe != NULL) {
			pipe_reader_close(scb->peer_s.read_pipe);
			scb->peer_s.read_pipe = NULL;
		}
		if (scb->peer_s.write_pipe != NULL) {
			pipe_writer_close(scb->peer_s.write_pipe);
			scb->peer_s.write_pipe = NULL;
		}
		break;

		default: return -1; /*if not one of three shutdown modes are selected return -1*/
	}
	return 0;

}


int socket_read(void* sock, char* buf, unsigned int size) {
	socket_cb* scb = (socket_cb*)sock;
	/*checks before reading from read pipe*/
	if (scb == NULL || scb->type != SOCKET_PEER || scb->peer_s.read_pipe == NULL)
		return -1;

	return pipe_read(scb->peer_s.read_pipe, buf, size); /*read from this peer's read pipe*/
}

int socket_write(void* sock, const char* buf, unsigned int size) {
	socket_cb* scb = (socket_cb*)sock;
	/*checks before writing to write pipe*/
	if (scb == NULL || scb->type != SOCKET_PEER || scb->peer_s.write_pipe == NULL)
		return -1;

	return pipe_write(scb->peer_s.write_pipe, buf, size); /*write to this peer's write pipe*/
}

/*called automatically when socket's FCB->refcount hits 0*/
int socket_close(void* sock) {
	socket_cb* scb = (socket_cb*)sock;

	if (scb == NULL)
		return -1;

	switch (scb->type) {
		case SOCKET_LISTENER:  
		/*remove listener from port map */
		PORT_MAP[scb->port] = NULL;
		/*unlink requests from listener's queue so they dont point into freed memory*/
		while (!is_rlist_empty(&scb->listener_s.queue)) {
			rlist_pop_front(&scb->listener_s.queue);
		}
		/*wake up all sleeping threads in sys_Accept*/
		kernel_broadcast(&scb->listener_s.req_available);
		break;

		case SOCKET_PEER: /*make read and write pipes null and then the peer socket null*/
		if (scb->peer_s.read_pipe != NULL) {
			pipe_reader_close(scb->peer_s.read_pipe);
			scb->peer_s.read_pipe = NULL;
		}
		if (scb->peer_s.write_pipe != NULL) {
			pipe_writer_close(scb->peer_s.write_pipe);
			scb->peer_s.write_pipe = NULL;
		}
		scb->peer_s.peer = NULL;
		break;

		case SOCKET_UNBOUND: 
		break;
	}
	scb->fcb = NULL; /*clear pointer to the fcb*/

	scb->refcount--;
	if (scb->refcount == 0) /*free the socket only if the socket's refcount is 0*/ 
		free(scb); 
	
	return 0;
}

