#ifndef __KERNEL_PIPE_H
#define __KERNEL_PIPE_H

#include "tinyos.h"
#include "kernel_streams.h"
#include "kernel_cc.h"

#define PIPE_BUFFER_SIZE 4096

typedef struct pipe_control_block {
    FCB *reader, *writer;

    CondVar has_space;
    CondVar has_data;

    int w_position, r_position;
    int count;

    char BUFFER[PIPE_BUFFER_SIZE];
} pipe_cb;

int pipe_write(void* pipecb_t, const char* buf, unsigned int n);
int pipe_read(void* pipecb_t, char* buf, unsigned int n);
int pipe_writer_close(void* pipecb_t);
int pipe_reader_close(void* pipecb_t);

#endif
