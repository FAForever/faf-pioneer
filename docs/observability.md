# Lifecycle events: the adapter's observation contract

The adapter writes JSON log lines (stdout, and `game_<game>_user_<user>.log` under `--log-path`). Lines that
mark a step in the life of the adapter, a peer or an ICE attempt carry a `lifecycle` field. The integration tests
(`it/`) match on that field, never on the message text, and so can log analysis (Loki, user logs).

Rules:

- Messages may be reworded freely; the `lifecycle` value and the fields listed below may not change without
  updating this file and the tests.
- New values may be added. Each one goes into `applog/lifecycle.go` and into this table.
- Timestamps (`time`) have millisecond precision, UTC.
- Lines about one remote player carry `remotePlayerId`.

| `lifecycle` | Level | When | Fields |
|---|---|---|---|
| `client.connected` | info | The adapter connected to the FAF client's GPGNet server (`--gpgnet-client-port`) | |
| `game.connected` | info | The game connected to the adapter's GPGNet server (`--gpgnet-port`) | |
| `game.state` | info | The game reported a `GameState` | `gameState` |
| `game.disconnected` | info | The game's GPGNet connection was lost; the adapter shuts down | |
| `signalling.listening` | info | The adapter starts (or restarts) listening for icebreaker events | `url` |
| `signalling.open` | info | The icebreaker event stream is open | `reopened` (it had been open before; events sent meanwhile are lost) |
| `signalling.closed` | info | The event stream ended; the adapter reconnects with backoff | `wasOpen`, `error` |
| `peer.created` | info | A peer (connection to one remote player) was created | `remotePlayerId`, `localOfferer` |
| `peer.removed` | info | A peer was removed (DisconnectFromPeer, closing event) | `remotePlayerId` |
| `attempt.gathering` | info | An ICE attempt starts gathering candidates | `remotePlayerId`, `attempt`, `role` (`o` offer, `a` answer), `relayOnly` |
| `attempt.candidates_sent` | info | The offer or answer of an attempt was posted to the icebreaker | `remotePlayerId`, `ufrag`, `candidates` |
| `attempt.stalled` | warn | No remote candidates arrived in time; the attempt is restarted | `remotePlayerId` |
| `peer.state` | info | The ICE connection state changed | `remotePlayerId`, `state` (`Checking`, `Connected`, `Disconnected`, `Failed`, `Closed`) |
| `peer.selected_pair` | info | A candidate pair was selected; game data flows over it | `remotePlayerId`, `localType`, `remoteType` (`host`, `srflx`, `prflx`, `relay`), `local`, `remote` |
| `gamedata.dropped` | warn | A packet from the remote player was dropped because the queue to the game was full | `remotePlayerId` |

Typical sequence for one link, seen from the offerer:

```
peer.created → attempt.gathering (role o, attempt 1) → attempt.candidates_sent → peer.state Checking
  → peer.state Connected → peer.selected_pair
```
