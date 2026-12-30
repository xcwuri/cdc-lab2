# Notes

Team: TODO: your name(s)

**How to run my image:** take the full SHA of the last commit on `main` and start the three nodes with it:

```bash
IMAGE=ghcr.io/xcwuri/cdc-lab2:<full commit SHA> docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'      # node-a
curl localhost:8003/log                                   # node-c
docker compose down
```

**One design decision and why:** Nodes push messages. Every peer has one FIFO queue and one sender thread that
repeats the first message until the peer confirms it, so a cut connection to one node never delays the client or the
other node. If only the confirmation gets lost, the peer receives the same message again. Every message therefore has
a number per link, and the receiver accepts only the next number, which gives "exactly once". Chat, store, money
and snapshot markers all use the same queue. The Chandy-Lamport snapshot needs this: a marker must not overtake
money that was sent before it. The price is that one waiting message blocks everything behind it on that link.

**One bug I had, how I found it, and a link to the commit that fixed it:** TODO
