# Integration tests

Real adapters (built from this checkout) against the real faf-icebreaker, with a stand-in for the FAF client and
the lobby server, and a mock game per player. Findings go to `FINDINGS-integration-tests.md` in the repository root.

```
go test -tags integration -count=1 -v ./it/              # everything except the known-issue reproductions
go test -tags integration -count=1 -v -run TestLateJoiner ./it/   # one test
PIONEER_IT_KNOWN_ISSUES=1 go test -tags integration -count=1 -v ./it/   # include the reproductions of open findings
```

`-count=1` matters: Go caches passing test results, and a cached run skips `TestMain`, which builds the adapter
from the current sources and starts the stack.

Needs Go and Docker or Podman with a compose provider. The first run starts `compose.yaml` (MariaDB, RabbitMQ,
faf-icebreaker in its dev profile, eturnal) and takes ~30 s longer.

| Variable | Effect |
|---|---|
| `PIONEER_IT_KEEP_STACK=1` | Leave the stack running after the tests; the next run reuses it |
| `PIONEER_IT_API_ROOT` | Use an icebreaker that is already running (must accept the dev profile's tokens) |
| `PIONEER_IT_CONTAINER_CLI` | `docker` (default) or `podman` |
| `PIONEER_IT_PULL` | Compose pull policy: `missing` (default), `never`, `always` |
| `PIONEER_IT_ICEBREAKER_VERSION` | Image tag of faf-icebreaker (default in `compose.yaml`) |
| `PIONEER_IT_LOG_LEVEL` | The adapters' `--log-level`, e.g. `-1` for trace |
| `PIONEER_IT_RUNS` | Where the run directories go (default `it/.runs`) |
| `PIONEER_IT_KNOWN_ISSUES=1` | Run the tests that reproduce open findings |

## What a test is made of

| Piece | Plays | File |
|---|---|---|
| `Stack` | the signalling stack of `compose.yaml` | `stack.go` |
| `MintToken` | the FAF lobby handing out an access token for one player and game (dev profile key) | `token.go` |
| `SignallingProxy` | the network between one adapter and the icebreaker: delays, drops, duplicates, cut or silently stalled event streams | `proxy.go` |
| `ClientStandIn` | the FAF client (GPGNet server on `--gpgnet-client-port`) and the lobby server behind it (answers `GameState Idle` with `CreateLobby`) | `client.go` |
| `MockGame` | ForgedAlliance.exe: GPGNet to the adapter, numbered and timestamped datagrams to every peer, per-peer loss, gaps, latency and source address | `game.go` |
| `Player` | one machine: proxy, client, adapter process, game; `Kill`, `Quit`, `Restart` | `player.go` |
| `Lobby` | one game: `Host`, `Join`, `Leave` as the lobby server sends them; `WaitMesh`, `LinkUp`, `AssertSmooth` | `lobby.go` |

The adapters are asserted on through their lifecycle log events (`docs/observability.md`), never on message
text, and through what the games receive.

By default every adapter runs with `--host-candidate-networks=127.0.0.0/8`, so all links run over loopback and the
result does not depend on the interfaces of the machine (`PlayerOptions.AllInterfaces` turns that off). NAT, loss,
latency and outages on the game data path need the network lab (below).

## Logs of a run

Each test gets `it/.runs/<Test>/<timestamp>/` with:

- `lobby.log`: the test's timeline (who started, joined, left; mesh times; traffic per link)
- `adapter-<id>.log`: the adapter's JSON log (`adapter-<id>-run<n>.log` after a restart)
- `game-<id>.log`: every GPGNet message the game received, and each new source of datagrams
- `adapter-files/`: the adapters' own log files
- `result.txt`: `PASSED` or `FAILED`

Failed runs stay; of the passed ones the last 3 per test are kept.

## Network lab

`netlab.go` builds a small internet from Linux network namespaces, a port of the Java adapter's `NetworkLab`: players
behind home routers (endpoint-independent mapping), symmetric NATs (endpoint-dependent, `MASQUERADE --random-fully`),
full cones and carrier-grade NAT, with uplinks that can be impaired (netem delay, jitter, loss), cut one or both ways,
and change their public or LAN address mid-game. The scenarios are `netlab_test.go` (`TestLab*`).

```
it/netlab/run.sh                                  # every TestLab* (~35 min)
it/netlab/run.sh -run 'TestLabOutage/40s'         # one scenario; arguments go to go test
PIONEER_IT_KNOWN_ISSUES=1 it/netlab/run.sh -run TestLabOutage
```

It needs Linux and root (`ip netns`, iptables, tc), so `run.sh` runs it in a privileged container (`Containerfile`:
Go as in `go.mod`, iproute2, iptables, coturn) with the checkout mounted read-only and copied in. On macOS that is
the Podman machine. The files are tagged `integration && netlab && linux` and skip outside the container
(`PIONEER_IT_NETLAB=1`), so normal runs never see them.

Where things are:

| What | Where |
|---|---|
| Lab internet | bridge in namespace `pl-inet`, 203.0.113.0/24 |
| Signalling proxies (`SignallingProxy`) | in the test process; they listen on 203.0.113.1 (opened inside `pl-inet`) and reach the icebreaker from the container's own network |
| icebreaker | the stack of `compose.yaml` on the host; the container joins its network `pioneer-it_default` and uses `http://faf-icebreaker:8080` |
| TURN/STUN | coturn in `pl-turn` at 203.0.113.2:3478 (UDP and TCP), shared secret `banana` as registered with the icebreaker. The proxies rewrite the ICE server URLs of `GET /session/game/{id}` to it, so the icebreaker's credentials work there |
| Each player | namespace `pl-<site>` behind one namespace per NAT (`pl-<site>-n0`, ...): the adapter runs there through `ip netns exec`, gathering on all interfaces; the mock game and the client stand-in open their sockets inside it (`inNetns`: a locked OS thread that `setns`es) and talk to the adapter over its loopback |

A player at a site: `l.Player(1, lab.Site("alice", HomeRouter).Options())` (`Options` sets `PlayerOptions.Host`, the
`Host` interface of `host.go`, and `AllInterfaces`). Every test writes its numbers as `RESULT` lines to its timeline.

| Variable | Effect |
|---|---|
| `NETLAB_OUT` | Output directory on the host (default `it/.netlab/`): `runs/` (the run directories, as `it/.runs/`), `go-test.log`, `results.txt` (the `RESULT` lines) |
| `NETLAB_NETWORK` | Container network to join (default `pioneer-it_default`; the stack is started if that network is missing) |
| `PIONEER_IT_API_ROOT` | icebreaker as seen from the container (default `http://faf-icebreaker:8080`) |
| `PIONEER_IT_CONTAINER_CLI` | `podman` (default) or `docker` |
| `NETLAB_CONTAINER_ARGS` | Extra `run` arguments, e.g. `--cpus=2` |
| `PIONEER_IT_LAB_REPEAT` | How often each lossy-link case runs (default 3) |
| `PIONEER_IT_KNOWN_ISSUES`, `PIONEER_IT_LOG_LEVEL` | Passed into the container, as above |

Each lab run directory also has `coturn.log`, `network-lab-commands.log` (every command that built or changed the
lab) and `network-lab.txt` (netem statistics, NAT rules and connection tracking at the end). Several `run.sh` may run
at once with different `NETLAB_OUT`: each container has its own namespaces. CI: `.github/workflows/netlab.yml`
(Actions tab, or the `netlab` label on a pull request).
