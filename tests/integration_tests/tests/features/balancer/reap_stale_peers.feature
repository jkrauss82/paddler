Feature: Reap stale peers

    Paddler agents keep the connection to the balancer open as long as they are
    alive, so the balancer learns about a dead agent through the connection
    dropping. If the agent process becomes stuck instead - its sockets stay open
    but it stops reporting - the peer would otherwise stay in the pool forever.
    The peer reaper removes such peers once their status updates stop arriving.

    @serial
    Scenario: Stalled agent is reaped while healthy agents are kept
        Given balancer is running
        Given llama.cpp server "llama-1" is running (has 1 slot)
        Given agent "agent-1" is running (observes "llama-1")
        Given agent "agent-1" is registered
        Given agent "agent-2" is running (observes "llama-1")
        Given agent "agent-2" is registered
        Then balancer state is:
            | agent   | is_connect_error |
            | agent-1 | false            |
            | agent-2 | false            |
        When agent "agent-1" stops reporting
        # The reaper keeps peers whose last status update is younger than its
        # max age; agent-1 must not be dropped before that window has elapsed.
        Then after 25 seconds agent "agent-1" is still registered
        # The reaper scans the pool every 5 seconds and drops peers that have
        # not reported for 30 seconds.
        Then eventually agent "agent-1" is gone from the balancer
        And balancer state is:
            | agent   | is_connect_error |
            | agent-2 | false            |
