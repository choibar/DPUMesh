#ifndef DMESH_REVERSE_H
#define DMESH_REVERSE_H

/*
 * DPU -> host, the Arm side of device/reverse_kernel.c. Each worker has one
 * reverse DPA thread. The worker appends a flow's batches to the thread's ring;
 * the thread copies them into the host's window, publishes their descriptors and
 * wakes the host. The worker takes no completion and does not read the host: it
 * reads the thread's progress whenever it needs to know.
 */
#include "worker.h"

/* Starts the worker's thread, which runs until the process ends. */
doca_error_t dmesh_reverse_start(struct dmesh_worker *worker);

/* Sets up a flow whose window is imported. */
doca_error_t dmesh_reverse_open(struct dmesh_conn *conn, const void *session_page_export,
                                size_t export_bytes);
/* Sends the requested end of stream once there is room. */
void dmesh_reverse_send_end(struct dmesh_conn *conn);
/* DOCA_ERROR_AGAIN until the thread is done with the flow's batches, at most a
 * second. Before the flow's window and staging go. */
doca_error_t dmesh_reverse_close(struct dmesh_conn *conn);

#endif
