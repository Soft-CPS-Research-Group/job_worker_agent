# Laptop worker

Use [the configuration example](../.local-worker.env.example) and set the Orchestrator URL, worker ID, NFS server, export and mount point in the private `.local-worker.env`. Set `VPN_CONNECTION` to an existing NetworkManager profile if the server is reached through a VPN.

```sh
cp -n .local-worker.env.example .local-worker.env
sudo scripts/local_worker.sh mount
findmnt --mountpoint /mnt/opeva_shared
sudo scripts/local_worker.sh serve
```

Set `WORKER_ENABLE_GPU=true` to request local GPU access and `WORKER_REQUIRE_GPU=true` to require it. Keep the laptop on a network that can reach the Orchestrator and the shared storage during each job. Use `scripts/local_worker.sh status` to inspect the service and `sudo scripts/local_worker.sh stop` to stop it cleanly.
