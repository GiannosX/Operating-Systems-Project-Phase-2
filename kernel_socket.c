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

stuct socket_control_block {
	uint refcount; /*Used to prevent bugs in case of active threads after 
					freeing the socket. For example if FCB->refcount==0 then 
					free(scb) which would cause bugs if there are still threads*/
	FCB* fcb;	
	socket_type type; 
	port_t port; 

	union { /*type defines the type of socket in union (sockets cannot be listeners and peers at the same time)*/
		listener_s listener_s;
		peer_s peer_s;
	};
};

Fid_t sys_Socket(port_t port)
{
	return NOFILE;
}

int sys_Listen(Fid_t sock)
{
	return -1;
}


Fid_t sys_Accept(Fid_t lsock)
{
	return NOFILE;
}


int sys_Connect(Fid_t sock, port_t port, timeout_t timeout)
{
	return -1;
}


int sys_ShutDown(Fid_t sock, shutdown_mode how)
{
	return -1;
}

