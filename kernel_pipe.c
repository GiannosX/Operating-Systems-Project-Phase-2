#include "kernel_streams.h"
#include "kernel_cc.h" 
#include "tinyos.h"

#define PIPE_BIFFER_SIZE 4096

typedef struct pipe_control_block {
	FCB *reader, *writer; 
	
	CondVar has_space; /* Condition variable for the writer */
	CondVar has_data; /* Condition variable for the reader */

	int w_position, r_position; 
	int count; /* how many bytes are currently stored in BUFFER (makes it easier 
				  to check when buffer is full or empty)*/
	
	char BUFFER[PIPE_BUFFER_SIZE];

} pipe_cb;

/* TODO
pipe_write(void* pipecb_t, const char* buf, unsigned int n)
pipe_read(void* pipecb_t, char* buf, unsigned int n)
pipe_writer_close(void* _pipecb)
pipe_reader_close(void* _pipecb)
*/



/* pipes have two ends with different permissions so we have to define two file_ops structs*/
static file_ops reader_file_ops = {
	.Open = NULL, 
	.Read = pipe_read, 
	.Write = NULL,   /* Writing to read-end -> sys_Write returns -1 */
	.Close = pipe_reader_close
};

static file_ops writer_file_ops = {
	.Open = NULL, 
	.Read = NULL,	/* Reading from write-end -> sys_Read returns -1 */
	.Write = pipe_write, 
	.Close = pipe_writer_close 
};


int sys_Pipe(pipe_t* pipe)
{
	Fid_t fid[2];
	FCB* fcb[2];
	if (!FCB_reserve(2, fid, fcb)) /*reserve 2 FCBs from CURPROC->FIDT*/
		return -1;
	
	pipe_cb* pcb = (pipe_cb*)xmalloc(sizeof(pipe_cb));
	pcb->reader = fcb[0];
	pcb->writer = fcb[1];
	pcb->has_space = COND_INIT;
	pcb->has_data = COND_INIT;
	pcb->w_position = 0;
	pcb->r_position = 0;
	pcb->count = 0;
	
	/*set streamobj and streamfunc of the reader and writer*/
	fcb[0]->streamobj = pcb; 
	fcb[0]->streamfunc = &reader_file_ops;
	fcb[1]->streamobj = pcb;
	fcb[1]->streamfunc = &writer_file_ops;

	pipe->read = fid[0]; 
	pipe->write = fid[1];
	return 0;

}




