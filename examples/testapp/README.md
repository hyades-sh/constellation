# End-to-end test

Two real clusters, set up with the same commands that a user runs. One gets more work than it can do, the other helps.

```sh
./tunnel.sh
./examples/testapp/joined.sh up https://headscale.example.com
python3 examples/testapp/hub.py
./examples/testapp/joined.sh down
```

`up` asks for a pre-auth key of the Headscale server (`--reusable`, not `--ephemeral`). `down` saves the logs in `logs/` and
deletes everything of ours in both clusters. Afterwards delete the nodes and the key on the Headscale server.

- `consumer/` is the application, `app.yaml` runs it with a queue of its own. It is not part of Constellation.
- `joined.sh` holds the names of the lab: the contexts `k3s-pc` and `agx15`, their registries and SSH aliases.
