# ProcX – Advanced Process Management System

ProcX is a Linux process management system that allows users to start, list, and terminate programs across multiple terminal sessions. All running ProcX instances stay synchronized using IPC mechanisms.

## Key Concepts
- `fork()` + `execvp()` for process creation and program execution
- Attached vs Detached modes (detached mode uses `setsid()` so the process continues after terminal close)
- Shared process list via POSIX shared memory
- Synchronization using POSIX semaphores to prevent race conditions
- Notifications between instances using POSIX message queues
- Monitor thread to detect terminated child processes and update shared state
- IPC listener thread to receive and print notifications from other instances

## Project Structure
- `procx.c`   : Main program source
- `Makefile`  : Build script
- `README.md` : Project description

## Build
make

## Run
./procx

## Notes
This repository corresponds to the Operating Systems term project "ProcX – Advanced Process Management System".
