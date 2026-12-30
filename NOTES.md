# Notes

Team: Saguyev Yerkebulan, IT-2405 (solo)

**How to run my image:**

The image tag is the full SHA of the commit. From a clone of this repository:

```bash
export IMAGE=ghcr.io/erkusa/cdc-lab2:$(git rev-parse HEAD)
docker pull $IMAGE
docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8003/log
docker compose down
```

node-a, node-b and node-c listen on ports 8001, 8002 and 8003.

**One design decision and why:**

Every peer has its own queue and its own sender thread. `/say`, `PUT /kv/<key>` and `/transfer` only change
local state and add an event to the queues, so the client gets an answer at once, even when the node is cut off.
A sender takes events in order, sends them with a timeout of 1 second and removes them only after the peer has
confirmed them. If the confirmation is lost, the same events are sent again, and the receiver skips every event
number it has already handled. So each event is processed exactly once and in the order it was sent. The snapshot
in Part 6 needs this order: money sent before a marker must arrive before that marker.

The cost: queues are only in memory, so a node that restarts loses its data and its event numbers.

**One bug I had, how I found it, and a link to the commit that fixed it:**

All 14 tests passed on the first full run of the finished server, so there is no bug-fix commit to link.
