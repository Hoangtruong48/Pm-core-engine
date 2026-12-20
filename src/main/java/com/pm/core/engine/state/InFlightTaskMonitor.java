package com.pm.core.engine.state;

public interface InFlightTaskMonitor {

    int getActiveTaskCount();

    boolean isAcceptingTasks();
}
