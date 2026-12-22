# Reliable Total Order Multicast

Launch the interactive application with:

```sh
docker compose run --build --rm --use-aliases app
```

Choose **2** to start the directory service first and leave it running. In
another terminal, launch the same command again and choose **1** for a user
node:

```sh
docker compose run --rm --use-aliases app
```

Repeat the second command for each additional node. Nodes try the containers
under the shared `app` network name until they reach the directory service.
Stop each process with `Ctrl+C`; use `docker compose down` to clean up the
Compose project.

At the user-node prompt, use `insert <message>` to send, `overlay` to list
current members, `help` to show commands, and `depart` to leave. Typing a
message without `insert` also sends it; `/quit` is an alias for `depart`.
