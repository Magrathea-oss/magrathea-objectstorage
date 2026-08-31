package com.example.magrathea.storageengine.application.port;

/** Atomic-only load observation for the shared filesystem asynchronous-I/O provider. */
public interface FilesystemAsyncIoPressure {

    int activeTasks();

    int queuedTasks();
}
