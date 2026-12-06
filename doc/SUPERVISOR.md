# Supervisor

Function notes for [src/supervisor.js](../src/supervisor.js), in source order.
Trivial helpers are omitted; nested callbacks are covered by their enclosing function.

## `constructor`

Configures supervision of Gate and its workers through a host setup callback.

### findings

no findings

## `_emitSafe`

Delivers lifecycle events and diagnostics despite individual listener failures.

### findings

no findings

## `open`

Starts supervision and waits for its first successful startup.

### findings

no findings

## `_fail`

Marks the current attempt as failed and stops Gate.

### findings

no findings

## `_delay`

Waits between attempts until the delay expires or shutdown interrupts it.

### findings

no findings

## `_validate`

Checks the setup result and its three worker launch descriptions.

### findings

no findings

## `_spawn`

Launches and monitors a worker for the current attempt.

### findings

no findings

## `_start`

Starts the workers and opens their Gate.

### findings

no findings

## `_stopRun`

Stops an attempt and waits for worker termination and host cleanup.

### findings

no findings

## `close`

Permanently stops supervision, optionally requesting graceful owner closure first.

### findings

no findings

## `drainCmd`

Drains the current Gate and shuts down supervision.

### findings

no findings

## `_loop`

Supervises startup and restarts failed members after cleanup.

### findings

no findings
