#include "kernel_streams.h"
#include "kernel_cc.h" 
#include "tinyos.h"

#define PIPE_BUFFER_SIZE 4096

typedef struct pipe_control_block {
	FCB *reader, *writer; 
	
	CondVar has_space; /* Condition variable for the writer */
	CondVar has_data; /* Condition variable for the reader */

	int w_position, r_position; 
	int count; /* how many bytes are currently stored in BUFFER (makes it easier 
				  to check when buffer is full or empty)*/
	
	char BUFFER[PIPE_BUFFER_SIZE];

} pipe_cb;

int pipe_write(void* pipecb_t, const char* buf, unsigned int n);
int pipe_read(void* pipecb_t, char* buf, unsigned int n);
int pipe_writer_close(void* pipecb_t);
int pipe_reader_close(void* pipecb_t);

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

int pipe_write(void* pipecb_t, const char* buf, unsigned int n) {
	pipe_cb* pcb = (pipe_cb*)pipecb_t; /*cast given stream object to a pipe*/

	if (pcb == NULL || pcb->writer == NULL || pcb->reader == NULL)
		return -1;
	
	while (pcb->count == PIPE_BUFFER_SIZE && pcb->reader != NULL) {
		kernel_wait(&pcb->has_space, SCHED_PIPE); /*use while not if to check again after it wakes up */
	}

	if (pcb->reader == NULL) /*check if reader is null again after waking up*/
		return -1;
	
	unsigned int written = 0; 
	while (written < n && pcb->count < PIPE_BUFFER_SIZE) {
		pcb->BUFFER[pcb->w_position] = buf[written];  /*write from the given buffer to the pipe*/
		/*update write_position, bytes_written, bytes_count*/
		pcb->w_position = (pcb->w_position + 1)%PIPE_BUFFER_SIZE;
		pcb->count++;
		written++;
	}
	
	kernel_broadcast(&pcb->has_data); /*buffer now has data so readers can wake up*/

	return written; /*return the amount of bytes written */


}

int pipe_read(void* pipecb_t, char* buf, unsigned int n) {
	pipe_cb* pcb = (pipe_cb*)pipecb_t;

	if (pcb == NULL || pcb->reader == NULL) 
		return -1;

	while (pcb->count == 0 && pcb->writer != NULL) {
		kernel_wait(&pcb->has_data, SCHED_PIPE); /*use while not if to check again after it wakes up */
	}

	unsigned int read = 0; /*as in bytes read*/
	while (read < n && pcb->count > 0) {
		buf[read] = pcb->BUFFER[pcb->r_position]; /*read from the pipe to the returning buffer */
		/*update read_position, bytes_read, bytes_count*/
		pcb->r_position = (pcb->r_position + 1)%PIPE_BUFFER_SIZE; 
		read++;
		pcb->count--;
	}

	kernel_broadcast(&pcb->has_space);  /*buffer now has space so writers can wake up*/

	return read;  /*return the amount of bytes read */
}

int pipe_writer_close(void* pipecb_t) {
	
	pipe_cb* pcb = (pipe_cb*)pipecb_t;
	if (pcb == NULL) 
		return -1;

	pcb->writer = NULL;
	kernel_broadcast(&pcb->has_data); /*so blocked readers wake up and return 0;*/
	if (pcb->reader == NULL) /*if both writer and reader are closed then free the pipe*/
		free(pcb);

	return 0;
}

int pipe_reader_close(void* pipecb_t) {
	
	pipe_cb* pcb = (pipe_cb*)pipecb_t;
	if (pcb == NULL)
		return -1;

	pcb->reader = NULL;
	kernel_broadcast(&pcb->has_space); /*so blocked writers can wake up and return -1 (since there are no readers)*/
	if (pcb->writer == NULL)  /*if both writer and reader are closed then free the pipe*/
		free(pcb);
	
	return 0;
	
}



