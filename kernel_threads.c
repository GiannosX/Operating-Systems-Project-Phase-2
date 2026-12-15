
#include "tinyos.h"
#include "kernel_sched.h"
#include "kernel_proc.h"
#include "kernel_cc.h"
#include "kernel_streams.h"

void start_current_thread()
{
  int exitval;
  PTCB* ptcb = cur_thread()->ptcb;

  Task call =  ptcb->task;
  int argl = ptcb->argl;
  void* args = ptcb->args;

  exitval = call(argl,args);
  sys_ThreadExit(exitval);
}


/** 
  @brief Create a new thread in the current process.
  */
Tid_t sys_CreateThread(Task task, int argl, void* args)
{
	PCB* proc = CURPROC;

    
    if (task == NULL)
        return NOPROC;
     
    /* Step 1: Create a new PTCB for this thread */
    PTCB* ptcb = xmalloc(sizeof(PTCB));
   
    ptcb->task = task;        // The thread function can be set later
    ptcb->argl = argl;
    ptcb->args = args;
    ptcb->exitval = 0;
    ptcb->exited = 0;
    ptcb->detached = 0;
    ptcb->refcount = 0;

    // Initialize condition variable and list node
    ptcb->exit_cv=COND_INIT;
    rlnode_init(&ptcb->ptcb_list_node, ptcb);

    // Spawn the kernel-level thread (TCB)
    ptcb->tcb = spawn_thread(proc, start_current_thread);

    ptcb->tcb->ptcb=ptcb;
    
    // Add the PTCB to the process's thread list
    rlist_push_back(&proc->thread_list, &ptcb->ptcb_list_node);
    proc->thread_count++;
    
    
    /* Step 4: Start it */
    wakeup(ptcb->tcb);

    /* Step 5: Return a "thread id" — can be pointer or index */
    return (Tid_t)ptcb;
}

/**
  @brief Return the Tid of the current thread.
 */
Tid_t sys_ThreadSelf()
{
	return (Tid_t) (cur_thread()->ptcb);
}

/**
  @brief Join the given thread.
  */
int sys_ThreadJoin(Tid_t tid, int* exitval)
{
	PTCB* target_ptcb=(PTCB*) tid;

  Tid_t tidCur = sys_ThreadSelf();

   //Check if the PTCB exists in the PTCB list of the current process
  if(rlist_find(& CURPROC->thread_list,target_ptcb,NULL) == NULL){
    return -1;
  }

  //If the Tid_t is invalid or if the thread tries to join itself return error
  if(tid == tidCur){
    return -1;
  }

  //The kernel wait will use a reference to the PTCB so we increase the counter
  target_ptcb->refcount++;

  //While the joined thread isn't exited or detached all the joiners are waiting through kernel_wait function
  //the Cond_Var to be in exited state
  while(target_ptcb->exited==0 && target_ptcb->detached==0){
    kernel_wait(&target_ptcb->exit_cv, SCHED_USER);
  }
   target_ptcb->refcount--;

   //If the joined thread had became detached after joiners are attached to it an error occurs 
  if(target_ptcb->detached==1){
    return -1;
  }


  //The exitval might be NULL we don't want to do a NULL assignment
  if(exitval!=NULL){
    *exitval = target_ptcb->exitval;  
  }

  
  // Remove the PTCB from the process’s thread list

  if(target_ptcb->refcount==0){
    rlist_remove(&target_ptcb->ptcb_list_node);
    free(target_ptcb);
  }


  //Joining succeed
  return 0;
}

/**
  @brief Detach the given thread.
  */
int sys_ThreadDetach(Tid_t tid)
{

  PCB* proc = CURPROC;

  PTCB* target_ptcb= (PTCB*) tid;

  //check in the pcb thread_list to see if the target_ptcb exists

  if(rlist_find(&proc->thread_list,target_ptcb,NULL)==NULL){
    return -1;
  }
  // check if the ptcb has exited 
  if(target_ptcb->exited==1){
    return -1;
  }
  // flag it  as detached and detach it if everything is normal
  target_ptcb->detached=1;
  
  kernel_broadcast(&target_ptcb->exit_cv);

  target_ptcb->refcount=0;
  
	return 0;
}

/**
  @brief Terminate the current thread.
  */
void sys_ThreadExit(int exitval)
{
  PCB* curproc= CURPROC;

  PTCB* ptcb = cur_thread()->ptcb;

  ptcb->exited=1;
  ptcb->exitval=exitval;
  kernel_broadcast(&(ptcb->exit_cv));

  curproc->thread_count--;

 if(curproc->thread_count==0){


  if(get_pid(curproc)!=1) {

    /* Reparent any children of the exiting process to the 
       initial task */
    PCB* initpcb = get_pcb(1);
    while(!is_rlist_empty(& curproc->children_list)) {
      rlnode* child = rlist_pop_front(& curproc->children_list);
      child->pcb->parent = initpcb;
      rlist_push_front(& initpcb->children_list, child);
    }

    /* Add exited children to the initial task's exited list 
       and signal the initial task */
    if(!is_rlist_empty(& curproc->exited_list)) {
      rlist_append(& initpcb->exited_list, &curproc->exited_list);
      kernel_broadcast(& initpcb->child_exit);
    }

    /* Put me into my parent's exited list */
    rlist_push_front(& curproc->parent->exited_list, &curproc->exited_node);
    kernel_broadcast(& curproc->parent->child_exit);

  }

  assert(is_rlist_empty(& curproc->children_list));
  assert(is_rlist_empty(& curproc->exited_list));


  /* 
    Do all the other cleanup we want here, close files etc. 
   */

  /* Release the args data */
  if(curproc->args) {
    free(curproc->args);
    curproc->args = NULL;
  }

  /* Clean up FIDT */
  for(int i=0;i<MAX_FILEID;i++) {
    if(curproc->FIDT[i] != NULL) {
      FCB_decref(curproc->FIDT[i]);
      curproc->FIDT[i] = NULL;
    }
  }

  /* Disconnect my main_thread */
  curproc->main_thread = NULL;

  /* Now, mark the process as exited. */
  curproc->pstate = ZOMBIE;

  //na katharizoume ti ptcb lista p jemenei
}
  /* Bye-bye cruel world */
  kernel_sleep(EXITED, SCHED_USER);
}

