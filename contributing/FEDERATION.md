# Federation (proof of concept)

Federation lets a `dstack` server (the **hub**) run tasks on a Slurm or Kubernetes cluster that it
cannot reach, e.g. behind a firewall. Another `dstack` server (the **site**) runs next to the
cluster, has a `slurm` or `kubernetes` backend, and opens one outbound connection to the hub.

```mermaid
sequenceDiagram
    Site->>Hub: WebSocket /api/federation/projects/<project ID>/connect + token
    Hub->>Site: get offers, run a job, check whether it has started, terminate an instance
    Site->>Cluster: the same call of its own backend
    Hub->>Site: HTTP request to a job's runner (submit, pull logs, stop, metrics, ...)
    Site->>Job: the same request, over SSH
```

The hub keeps the runs, fleets, logs, and metrics, and has a `federated` backend, which leaves the
work to the site (`server/services/federation/`). The site keeps no records of the hub's jobs. For
each, it gives the hub a **handle**: the address of the job, encrypted with a key that only the site
has. The hub sends it back with every request for that job.

## Security

The site only connects out. The hub gets one WebSocket path, on the port of its API or, if set, on a
port of its own, which is then all that the site has to reach. Users talk to the hub only: they
cannot connect to the site, nor to the jobs there.

- **Token.** The site connects with a random token, of which the hub only has the SHA-256. Without a
  valid one, it looks as if nothing was there: on the port of the API, the answer is that of a path
  that does not exist (HTTP 403, no body), and a port of its own answers nothing at all. Silence on
  the port of the API would stand out, and nginx can take it for a failure of the whole hub.
- **What still shows.** A port scan finds the port, as the token comes after connecting, and what
  adds TLS to it shows its certificate. Use e.g. nginx `stream` for a port of its own: an HTTP proxy
  answers requests by itself.
- **Revocation.** The hub checks the token every minute, and disconnects the site once the token is
  changed, or the backend or the project is deleted.
- **Transport.** The site connects over TLS only, unless the hub is on the same host (for tests).
- **Kubernetes.** As without federation, the site's backend has an SSH jump pod with a node port. It
  accepts only the site's key, and only the site has to reach it.

| Who | Can | Cannot |
|-----|-----|--------|
| Anyone who reaches the hub | Try tokens; failures are logged | Tell from the answer whether a project has a site |
| The hub and its users | Run containers on the cluster. Slurm isolates them little: they have about the rights of the site's cluster account | Get the site's keys or credentials, have it connect to anything but the hub's own jobs, or, on Kubernetes, get privileged containers, volumes, or labels |
| The site | See and change all that the hub's project runs there, with its code and secrets | Reach other projects, or get the keys of the hub |
| A job at the site | What any job on that cluster can, e.g. answer in place of its runner | Get the site's token, if the site server runs as another user |

Neither side is protected from being kept busy by the other, or by a job there: as with any other
backend, answers are trusted to be reasonable. So give the site a server, and a cluster account or
namespace, that are for the hub only.

## Trying it

Generate a token and its hash:

```shell
python3 -c 'import hashlib, secrets; t = secrets.token_urlsafe(32); print(t, hashlib.sha256(t.encode()).hexdigest())'
```

On the hub, add the backend to a project, and create a fleet with `backends: [federated]` and
`nodes: 0..N`. Use a data folder of its own (`DSTACK_SERVER_DIR`): a server without this backend
type does not start on a database that has it. To have the site connect on a port of its own, start
the hub with `DSTACK_SERVER_FEDERATION_PORT=<port>`. It opens on the address of the API (`--host`).

```yaml
backends:
- type: federated
  token_hash: <the hash>
```

On the site, configure a `slurm` or `kubernetes` backend in the project `main`, and start the server
with

```shell
DSTACK_SERVER_FEDERATION_HUB_URL=wss://<hub>:<port>/api/federation/projects/<project ID>/connect
DSTACK_SERVER_FEDERATION_SITE_TOKEN=<the token>
```

The hub returns the project ID as `project_id` from `/api/projects/<name>/get`. It has no TLS of its
own, so `<hub>:<port>` is that of a proxy in front of it, which has to pass WebSockets.

## Limitations

- Single-node tasks only, without `dstack attach`, port forwarding, volumes, private registries,
  `privileged`, or `dstack: true`. `dstack logs` shows their logs.
- No VMs or SSH fleets: the hub cannot talk to their shim. Other backends that run containers may
  need checks of what the hub passes to them.
- One site per project, with one of the two backends, one hub replica, and the same `dstack` version
  on both servers.
- While the connection is broken, e.g. during a restart of the hub, running jobs go on, but new runs
  fail unless they have a `retry`, and jobs that are stopping are cancelled at once. After two
  minutes, the hub fails the running jobs too, and for 15 more it tries to cancel them. Then
  cancel what is left on the cluster by hand.
- Up to 12 MiB of code per job, or what the line transfers in 20 seconds. A job fails if it prints
  more than about 10 MiB between two requests of the hub, which are about 10 seconds apart.
