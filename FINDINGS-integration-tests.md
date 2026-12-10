# Findings from the integration tests

Working log of what the integration tests (`it/`, see `it/README.md`) turned up, in the style of the Java
adapter's `FINDINGS-integration-tests.md`. Each entry says what was run, what happened and how sure it is.
Newest entries at the bottom. Tests that reproduce an open finding call `knownIssue(t, "F<n>")` and only run
with `PIONEER_IT_KNOWN_ISSUES=1`.

Status words: **confirmed** (reproduced, logs checked), **suspected** (seen once or derived from code),
**fixed** (fix on the branch, the test now passes), **ruled out** (tested, the adapter copes).

## Summary (2026-12-09, network lab added)

| # | Finding | Status | Test |
|---|---|---|---|
| F1 | A lost offer or answer costs a full 30 s attempt; the icebreaker loses events sent while a subscription is being set up, so this happens on every fast (re)join | **fixed** in the adapter (13 s for a lost message, fast joins 0.3–1.5 s); icebreaker fix built, not provable any more (see Fixes) | `TestOfferWhileJoinerSubscribes`, `TestLostSignallingMessage` |
| F2 | The adapter's GPGNet port opens only after token, session and address registration (4–8 s against the local icebreaker) | **open**: impact on FA not yet checked | timeline of every run |
| F3 | With all interfaces, links between players on one machine select link-local IPv6 pairs (`fe80::` without zone) | **observed**, needs the network lab | `AllInterfaces` option |
| F4 | Every parsed GPGNet message of one command was the same value: messages waiting in a queue were overwritten (game results, disconnects, options, chat) | **fixed** | `TestGameResultsReachTheClient`, `TestCommandBurstReachesTheGame`, `gpgnet/message_test.go` |
| F5 | An event stream that dies silently (no FIN/RST) is never noticed: players who join later never connect | **fixed** for a dead connection (TCP keepalive, ~14 s); **open** for a server that stops sending on a live connection (needs icebreaker keepalives) | `TestEventStreamDiesSilently` |
| F6 | Game packets queued while a peer is not connected are delivered once it connects, up to ~28 s late | **fixed** | `TestEventStreamDownWhileSomeoneJoins` |
| F7 | Bursts of 1000 datagrams lose ~4 % in socket buffers (no adapter drop); up to 200 arrive in full | **ruled out** as a problem: FA does not burst like that | `TestGameDataBurst` |
| F8 | After an outage longer than ~40 s on the offerer's line, the reconnection attempt that started during the outage blocks the link for another 30 s once the line is back (60 s outage: 92 s freeze) | **fixed** (data again 3.5–6 s after the line is back) | `TestLabOutage/1m0s_offerer` |
| F9 | A new public address (DSL reconnect) freezes the game until ICE gives up: 42.7 s when the offerer's address changes | **improved**: 21–23 s, one attempt (the rest is ICE's 10 s + 10 s detection) | `TestLabAddressChange/public_address_offerer` |
| F5 | (lab) A new LAN address (DHCP, another access point) on either side kills the event stream silently: 3 min 13 s freeze | **fixed**: 14–23 s | `TestLabAddressChange/LAN_address_*` |
| F10 | An unreachable STUN/TURN server delays every connection by 10 s (5 s gathering deadline on each side, one after the other) | **improved**: 6 s (3 s deadline) | `TestLabTurnBlocked/direct_possible` |
| F11 | The game's UDP port was chosen by binding and releasing a free port at adapter start; FA binds it seconds later, and any socket opened meanwhile could take it (seen: `bind: address already in use`) | **fixed** (reserved until CreateLobby) |
| F12 | The event stream reconnected with a backoff of up to 30 s; after an outage the adapter often was not listening when the recovery's offers and answers were sent | **fixed** (4 s cap, re-offer when our own stream reopens) |
| F13 | After an address change, the pooled HTTP connection for event posts is dead: the next offer or answer failed or hung for 10 s and cost its attempt | **fixed** (keepalive, retry once on a new connection) |
| — | Lab: NAT matrix (home routers, CGNAT, double NAT, public, full cone, symmetric, same LAN address), 2–5 % loss and jitter (never relayed, 9 runs), outages up to 40 s (recover in place, stay direct), far-away player (600 ms RTT + 3 s signalling), 16 virtual adapters, TURN over TCP only | **ruled out** | `netlab_test.go` |
| — | Signalling latency up to 4 s each way (8 s round trip): connects (9.7 s). The Java adapter never connected beyond ~6 s | **ruled out** | `TestSignallingLatency` |
| — | Slow server (3 s per posted event), duplicated events, icebreaker restart mid-match, forced TURN relay, 4-player mesh, late joiner, leave/rejoin, crashed player coming back | **ruled out** | `session_test.go`, `signalling_test.go` |

## F1. A lost signalling message costs 30 s, and the icebreaker loses some on every fast join

**What happens.** The offerer starts an attempt, posts its offer and waits for the answer. Nothing makes it offer
again before `connectTimeout` (30 s, `peering/peer.go`) ends the attempt. So one lost offer or answer delays the
link by 30 s:

| Lost | Link up after (from the joiner's subscription) |
|---|---|
| nothing | 0.3–1.7 s |
| the offer (delivery to the answerer dropped) | 30.17 s |
| the answer (post of the answerer dropped) | 30.15 s |

**Why messages get lost in practice.** The icebreaker (`SessionService.listenForEventMessages`) answers the event
stream request and emits the `connected` event *before* the subscription to its local broadcast is attached, and it
does not replay. An offer that arrives in between is lost. The offerer reacts to that very `connected` event by
offering at once, so the race is built in:

```
08:56:49,032 Event subscriber added for gameId 806339009 userId 2
08:56:49,051 (executor-thread-13) Received event message: {"eventType":"candidates", "senderId":1, "recipientId":2, ...
08:56:49,051 (vert.x-eventloop-thread-7) Subscription to gameId 806339009 events established
08:56:49,053 Received event message: {"eventType":"connected", "senderId":2, ...
```

`TestOfferWhileJoinerSubscribes` (game starts at once, no boot delay): 3 of 3 joins took 30.1 s. With a 1.5 s
boot delay before the game reaches the lobby, joins take 0.3 s, which is why the other tests use one. In
production the window is hit whenever the offer follows the subscription closely: rejoining, a restarted adapter,
the event stream reconnecting (the other side re-offers on `connected`), a fast PC.

**Ideas** (not done): the offerer re-offers after a few seconds without an answer instead of 30 s (the Java adapter
waits 6 s, which was too short for slow signalling, see its finding 4b; pioneer connected at 8 s round trip, so
~10–12 s would keep that); re-offer when a `connected` event arrives for a peer that is still connecting; and in the
icebreaker, attach the subscription before answering the stream request and before emitting `connected`.

## F2. The GPGNet port opens late

The adapter opens its GPGNet server (`--gpgnet-port`) only after fetching the session token, the session and
registering its IPv4 and IPv6 addresses (`adapter.Start` → `GetGameSession` → `registerAddresses`, up to 5 s per
family, in parallel). Against the local icebreaker that took 4–8 s per adapter: the IPv6 registration fails after
~1 s, the IPv4 one took 2–3 s (the icebreaker's firewall whitelisting, stubbed in dev, sits in that request).
The test's mock game retries for 15 s, so the tests pass. To check: does FA retry when the adapter's GPGNet port is
not yet open, and when does the FAF client start FA relative to the adapter?

## F3. Link-local IPv6 pairs between players on one machine

Run with all interfaces (`PlayerOptions.AllInterfaces`), the selected pairs on the test Mac were between the
link-local `fe80::…` address (sent without zone) and the global or ULA address of the same interface, often with a
peer-reflexive remote. Whether that matters across real machines is for the network lab; the loopback tests pass
`--host-candidate-networks=127.0.0.0/8` so the machine's interfaces do not decide the result.

## F4. Parsed GPGNet messages shared one value per command (fixed)

`gpgnet.messagesRegistry` held method values like `new(JoinGameMessage).Build`: one instance per command, filled by
every parse. Messages are parsed on one goroutine and written to the other side on another (through a channel), so
a burst of one command overwrote the messages still queued. Through the real adapter binary:

- 48 `GameResult` from the game (16 armies, 3 rounds): the client received 48, only **21 distinct**.
- 40 `DisconnectFromPeer` from the client: the game received a third of them as duplicates of a neighbour, and
  never got the others.

FA sends one `GameResult` per army at the end of a match, back to back; the lobby server rates the game from them.
The same applied to `GameOption`, `GameState`, `Chat`, `JsonStats`, `HostGame`, `CreateLobby`.
`JoinGame`/`ConnectToPeer` were rewritten into new messages before queueing, so the port swap itself was safe
within one adapter; but the in-process test games all shared the instances, which first showed up as games
receiving a peer's data from another peer's port.

**Fix:** `gpgnet/message.go` builds each parsed message into a new value (`messageConstructors`). Unit test
`gpgnet/message_test.go`; both integration tests pass with it, and fail without.

## F5. A silently dead event stream is never noticed

`TestEventStreamDiesSilently`: the proxy keeps the stream open but forwards nothing (a NAT mapping that expired,
a Wi-Fi switch: no FIN or RST reaches the adapter). A player who joins afterwards never connects to that player
(90 s). The adapter has no idea the stream is dead; resty's SSE client has no read timeout, and the icebreaker sends
no keepalives the adapter could check. Ideas: icebreaker sends a comment line every ~15 s, the adapter reconnects
when nothing arrived for ~45 s.

## F6. Stale game data after a late connect

`TestEventStreamDownWhileSomeoneJoins`: the link between player 2 and 3 came up 22 s after 3's event stream was back
(F1: the lost offer). Afterwards both games received packets with an average age of 13–18 s and up to 28 s, over
several seconds, plus a gap of 345 sequence numbers. The game starts sending as soon as it gets `ConnectToPeer`; the
packets wait in the peer's queues (`gamePacketQueueSize` 256 per direction, plus socket buffers) until ICE connects.
How FA handles minutes-old packets of its own protocol at connect time is open; dropping what queued up before the
link was established would be the safe choice.

## F7. Large bursts

`TestGameDataBurst`: 50 and 200 datagrams sent at once arrive in full; 1000 lose ~4 % (43) with no
`gamedata.dropped` from the adapter, i.e. in the operating system's socket buffers on macOS. FA does not send
bursts that large; kept as a report only.

## Test setup notes

- eturnal forbids relaying to loopback and private addresses by default; the test config (`it/eturnal.yml`)
  allows them. Its relay port range must be large: allocations of killed adapters live 600 s, and 41 ports ran out
  within one suite run.
- Under rootless Podman, RabbitMQ needs its healthcheck run as the `rabbitmq` user (a root healthcheck creates the
  Erlang cookie first, owned by root) and tmpfs data directories.
- The icebreaker's tenant resolver decodes the JWT payload with `java.util.Base64.getDecoder()` (standard
  alphabet), so a token whose payload contains `-` or `_` fails there. `it/token.go` avoids such payloads; real FAF
  tokens should be checked for the same.

## Network lab (2026-12-09)

`it/netlab.go` builds players' networks from Linux namespaces (NATs, impaired or failing uplinks, address changes)
and runs real adapters and mock games in them; see `it/README.md`, "Network lab". Run with `it/netlab/run.sh` in the
Podman machine of the test Mac (Fedora kernel 7.2, 8 CPUs), three lab containers at once; numbers are from one full
run (`it/.netlab/final-*`) unless a range is given. Player 1 hosts and offers, player 2 joins and answers; both
behind home routers unless said otherwise. "Link up" is from the joiner's event stream opening to `peer.state
Connected`, "freeze" the longest time a game received nothing from the other.

### NAT traversal: ruled out

| Player 1 | Player 2 | Link up | Selected pair (1→2) |
|---|---|---|---|
| home router | home router | 1.1–1.3 s | host/prflx (direct) |
| CGNAT | CGNAT | 1.1 s | host/prflx |
| home router behind CGNAT | home router | 1.0–1.1 s | host/prflx |
| public | symmetric | 1.3 s | host/prflx |
| public | home router | 1.1 s | host/prflx |
| full cone | symmetric | 1.1 s | host/prflx |
| home router | symmetric | 2.1 s | host/relay (TURN, as it must) |
| symmetric | symmetric | 2.1 s | host/relay |
| symmetric, `--force-turn-relay` | symmetric, forced | 0.07 s | relay/relay |
| home router on 192.168.1.0/24 | home router on 192.168.1.0/24 | 1.1 s | host/prflx, no data from a wrong source |

Direct wherever the NATs allow it, TURN only where they do not, no loss. (The lab gives every address a route that
drops silently; before that, coturn closed the allocation of every player whose permissions included a private
peer address it had no route for, and relayed links never came up. Real servers have a default route; a TURN
server without one, or one whose firewall rejects instead of dropping, would show the same.)

### Lossy and jittery lines: ruled out

Player 1's uplink impaired both ways from the start, game data measured for 20 s after the link is up:

| Line of player 1 | Runs | Link up | Lost (each direction) | Max gap | Latency avg / max | Relayed |
|---|---|---|---|---|---|---|
| 30 ms RTT, 2 % loss | 3 | 1.3–3.1 s | 1.0–3.5 % | 102–110 ms | 16 / 19–55 ms | 0 of 3 |
| 30 ms RTT, 5 % loss | 3 | 1.6–6.7 s | 2.8–7.0 % | 100–152 ms | 16 / 19–27 ms | 0 of 3 |
| 80 ms RTT, 60 ms jitter | 1 | 1.7 s | 0 (3–4 reordered) | 106–109 ms | 40 / 73 ms | no |
| 80 ms RTT, 60 ms jitter, 2 % loss | 3 | 1.6–2.5 s | 1.3–3.9 % | 118–138 ms | 41–59 / 72 ms–1.0 s | 0 of 3 |

The game data loses what the line loses, nothing more; no state change while measuring; never relayed (the Java
adapter relayed 3–4 of 20 such links, its finding 1). Connecting under 5 % loss took up to 6.7 s. Two outliers of
0.7 and 1.0 s latency with jitter are probably the lab's ARP, not the adapter. The mock games' loss count is
now range minus received: it used to count reordered datagrams as lost (`it/game.go`).

### Outages: recover in place up to 40 s, see F8 beyond

Player 1's or 2's uplink cut both ways (signalling included) mid-game, then restored:

| Outage | Line cut | Freeze (1←2 / 2←1) | Data again after the restore | ICE events | New attempts | Pair afterwards |
|---|---|---|---|---|---|---|
| 5 s | offerer | 5.1 / 5.7 s | 0.02 / 0.64 s | none | 0 | direct, same |
| 5 s | answerer | 5.1 / 5.8 s | 0.03 / 0.78 s | none | 0 | direct, same |
| 15 s | offerer | 15.1 / 15.3 s | 0.03 / 0.28 s | Disconnected +11.5 s, Connected +15.5 s | 0 | direct, same |
| 15 s | answerer | 15.1 / 15.2 s | 0.03 / 0.12 s | Disconnected +11.6 s, Connected +15.6 s | 0 | direct, same |
| 40 s | offerer | 40.1 / 40.1 s | 0.09 s | Disconnected +11.5 s, Connected +41.5 s | 0 | direct, same |
| 40 s | answerer | 40.8 / 40.8 s | 0.81 s | Disconnected +11.5 s, Connected +41.6 s | 0 | direct, same |
| 60 s | offerer | **92.0 / 92.0 s** | **32.0 s** | Failed +41.6 s, attempt 1 fails +90.9 s, attempt 2 connects +92.0 s | 2 | direct |
| 60 s | answerer | 62.3 / 62.3 s | 2.3 s | Failed +41.7 s, attempt 1 connects +62.3 s | 1 | direct |

(Two runs, the other one within 1 s of these.) The ICE agent keeps the pair through anything shorter than its
failed timeout (10 s disconnected + 30 s failed, so ~41 s) and the data flows again within a second of the line;
afterwards the pair is the direct one it was. The Java adapter's finding 8 (stays on TURN for the rest of the match)
does not happen here. After a restore, the games got datagrams up to 1–2 s old (and after 60 s up to 50 s old, F6).
The direction offerer→answerer resumed 0.1–0.8 s later than the other; probably the lab's ARP, not looked into.

## F8. After a long outage of the offerer's line, a stale attempt costs another 30 s

`TestLabOutage/1m0s_offerer` (60 s outage of the offerer's uplink, signalling included): ICE fails at +41.6 s and
the offerer starts a new attempt at once, while its line is still down. That attempt gathers without STUN and TURN
(only the host candidate) and its offer cannot be posted; the post is retried until the line is back, and at
+60.9 s the answerer gets it and answers. With only the offerer's private host address, no pair can work (the
answerer's router drops what comes from an address it never sent to), and the attempt runs its full
`connectTimeout` before the next one connects in a second:

```
offerer:  +11.6s Disconnected, +41.6s Failed, +41.6s gathering(o), +60.9s Checking, +90.9s Failed,
          +90.9s gathering(o), +90.9s sent, +91.0s Checking, +92.0s Connected, +92.0s pair host/prflx
answerer: +11.6s Disconnected, +41.6s Failed, +60.9s gathering(a), +60.9s Checking, +60.9s sent, +90.9s Failed, ...
```

Freeze 92 s for a 60 s outage; game data again 32 s after the line was back. With the answerer's line down instead
the offer waits in the answerer's (stalled, then reconnected) event stream, the answerer gathers once its line is
back, and the link is up 2.3 s after the restore. Seen in both runs. Ideas: do not offer from an attempt whose
gathering found neither server reflexive nor relayed candidates (or re-gather before posting an offer that waited
in retries), or end an attempt early when its candidates are older than the time the post took.

## F9. A new public address waits for ICE to fail

`TestLabAddressChange/public_address_*`: the outermost router gets a new public address (its mappings are gone),
as after a DSL reconnect. The selected pair is dead, and nothing notices before the ICE agent fails:

| Address changed of | Freeze | What ended it |
|---|---|---|
| offerer | **42.7 s** | ICE failed at +41.6 s, new attempt, connected at +42.7 s |
| answerer | 28.5 s | its event stream broke with the address; reconnecting it sent `connected`, on which the offerer re-offered (+27.4 s) |

Ideas: when the ICE agent reports Disconnected and the local addresses changed (or simply after Disconnected,
since the offerer can try a fresh attempt while the old pair may still recover), start a new attempt instead of
waiting the 30 s failed timeout.

## F5 in the lab: a new LAN address kills the event stream silently

`TestLabAddressChange/LAN_address_*`: the player's machine gets a new address on its LAN (new DHCP lease, another
access point). The adapter's event stream is a TCP connection from the old address; its packets now go nowhere and
nothing tells the adapter (F5). The link is dead for **3 min 13 s** on either side:

- offerer's address changed: it fails ICE at +41.7 s and offers every 30 s (posts work, from the new address), the
  answerer answers each one, but the answers go to the dead stream; `attempt.stalled` five times. The stream ends
  (`signalling.closed`) only after ~2 min 45 s, reconnects, and the next attempt connects at +3 min 13 s.
- answerer's address changed: the offers go to its dead stream; same 3 min 13 s.

This is F5 as players will meet it: a laptop changing access points or a router renewing leases in the middle of a
match. Fixing F5 (keepalives on the stream and a read timeout) fixes this; re-subscribing when the ICE agent reports
Disconnected would also help.

## F10. An unreachable STUN/TURN server costs 10 s on every connection

`TestLabTurnBlocked`: UDP and TCP to the TURN server's port dropped without an answer (a firewall).

| Players | TURN reachable | Link up |
|---|---|---|
| public and home router | yes | 1.1 s |
| public and home router | **no** | **11.1 s** (offer sent at +5.0 s, answer at +10.1 s) |
| symmetric and symmetric, TURN over UDP blocked | TCP only | 12.1 s (relay over TCP) |
| home router and home router | no | never: without STUN nobody learns a public address, as expected |
| symmetric and symmetric | no | never (3 attempts in 90 s, adapters fine), as expected |

Each side waits the 5 s `gatherDeadline` for the server that never answers before it sends its candidates, and the
answerer only starts gathering when the offer arrives, so the waits add up. With TCP only, the same 10 s precede a
working relayed link. Ideas: send the host and server reflexive candidates as soon as they are there and the relay
ones later (trickle), or let the answerer gather in advance.

### Far-away player and virtual adapters: ruled out

| Player 2's uplink RTT | Extra signalling delay each way (player 2) | Link up | Attempts | Game latency |
|---|---|---|---|---|
| 300 ms | 0 | 3.7–3.9 s | 1 | 151 ms |
| 600 ms | 0 | 6.7–7.0 s | 1 | 301 ms |
| 600 ms | 1.5 s | 9.7–10.0 s | 1 | 301 ms |
| 600 ms | 3 s | 12.7–13.0 s | 1 | 301 ms |

Link up is given for both adapters. The signalling crosses the slow uplink as well (the proxies sit on the lab's internet). The Java adapter never
connected at 600 ms with 2.5 s signalling (its finding 4); pioneer's 30 s attempt has room.

| Extra adapters on each player (dummy, private address, nothing answers) | Candidates offered | Link up | Attempts |
|---|---|---|---|
| 0 | 5 | 1.1 s | 1 |
| 8 | 13 | 1.2 s | 1 |
| 16 | 21 | 0.8 s | 1 |

The Java adapter's first attempt always failed from ~10 extra addresses (its finding 13); not here.

### Not done

No IPv6 / dual-stack sites, no blocked public STUN (pioneer has none built in), no TURN server restart, no long
match or lobby larger than two in the lab, no one-way outages or flapping links. The outage cases ran twice (once
before the lab got its silent default routes, same numbers within 1 s), the loss cases three times, the rest once.

## Fixes (2026-12-09)

All in the adapter unless noted; measured with the loopback suite and the network lab.

| Change | Where | Findings |
|---|---|---|
| Parsed GPGNet messages are new values | `gpgnet/message.go` | F4 |
| The offerer waits 12 s for an answer (`answerTimeout`), not the 30 s of the whole attempt | `peering/peer.go` | F1 |
| A player's (re)subscription announced by the icebreaker re-sends an unanswered offer, 1 s later (`remoteSubscribeSettle`); a new peer is offered after the same second | `peering/peer_manager.go` | F1 |
| When our own event stream reopens, unanswered offers are sent again | `peering/peer_manager.go`, `icebreaker/icebreaker.go` | F12 |
| Event stream reconnect backoff capped at 4 s (was 30 s) | `adapter/adapter.go` | F12 |
| A candidate send that fails abandons the attempt (a fresh one gathers again) instead of retrying stale candidates for 31 s | `peering/peer_manager.go` | F8 |
| Packets queued before a connection are dropped when it starts | `peering/peer.go` | F6 |
| TCP keepalive 5 s idle, 3 × 3 s probes on the event stream and the event posts | `icebreaker/icebreaker.go` | F5 |
| A failed event post is retried once on a new connection; each try gets 5 s | `icebreaker/icebreaker.go` | F13 |
| ICE failed timeout 10 s after disconnected (was 30 s) | `peering/peer_manager.go` | F9 |
| Connectivity checks of an attempt get 10 s (`connectTimeout`, was 30 s): an offer gathered while the line was down (host candidates only) but sent once it was back held the link for 20 s | `peering/peer.go` | F8 |
| Gathering deadline 3 s (was 5 s) | `peering/candidate_collector.go` | F10 |
| The game's UDP port stays reserved until CreateLobby hands it to the game | `util/port.go`, `adapter/adapter.go`, `faf/gpgnet_server.go` | F11 |
| icebreaker: send `connected` only once the subscriber receives the broadcast | faf-icebreaker worktree `../faf-icebreaker-subscribe-first`, branch `fix/subscribe-before-connected` | F1 |

Before / after (lab and loopback):

| Case | Before | After |
|---|---|---|
| Fast join, offer races the subscription | 30.1 s | 0.3–1.5 s |
| One offer or answer lost | 30.2 s | 13.1–13.3 s |
| Event stream down while someone joins | 22 s, then data up to 29 s old | 7.7 s, no stale data |
| Outage 40 s (offerer / answerer), data again after the restore | 0.8 s / 0.8 s (old pair) | 5.1–5.2 s / 2.3–2.4 s (new attempt) |
| Outage 60 s (offerer / answerer), data again after the restore | 32 s / 2.3 s | 2.4–2.6 s / 4.1–6.0 s |
| Public address change (offerer / answerer) | 42.7 s / 28.5 s | 21–23 s / 23 s |
| LAN address change (offerer / answerer) | 3 min 13 s | 23 s / 13.9 s |
| TURN unreachable, direct path possible | 11.1 s | 8.1 s |

Trade-offs:

- An outage between ~20 and ~40 s used to recover on the old pair within a second; with the 10 s failed timeout
  the link fails during it and a new attempt runs once the line is back (2.3–5.2 s). Outages up to 15 s are
  unchanged (data again within 1 s). Longer outages and address changes are much faster.
- Offers wait 1 s after a player's subscription is announced; links come up ~1 s later than before when nothing
  goes wrong (signalling latency test: 2.6 s instead of 1.7 s at 0.5 s each way). The lobby join itself is not
  delayed, as links are usually up before the game reaches the lobby.
- One 60 s outage run ended on a relayed pair (relay/prflx) where it was direct before: the first pair to validate
  wins (`TestLabOutage/1m0s_offerer`). Not caused by the fixes, but now visible as outages are survived by new
  attempts; worth a look at the nomination.

The icebreaker fix could not be shown by a test: after the adapter changes, the race no longer happened even with
the stock icebreaker and the 1 s settle set to 0 (0 lost offers in 9 joins each, `TestOfferWhileJoinerSubscribes`).
It is still worth merging; the order it fixes is a plain race in `SessionService.listenForEventMessages`.

Still open: F2 (GPGNet port opens late), F3, F5 for a live but silent server (icebreaker keepalives), and the
remaining ~20 s for an address change (reacting to Disconnected instead of Failed would need a parallel attempt,
or it slows down short outages).

Full lab run with all fixes (`it/.netlab/final-fixed`, then the outage, lossy, TURN-over-TCP and far-away cases
twice more with the 10 s check timeout, `it/.netlab/fixes5`): every `TestLab*` passes with the former
known-issue gates removed; the loopback suite passes except `TestEventStreamDiesSilently` (F5, server side).

## F14. Two offers in quick succession: the second attempt's checks failed (observed)

`TestSignallingLatency/500ms_each_way` against an icebreaker build of FAForever/faf-icebreaker#193, 2026-12-09:
the lobby's `ConnectToPeer` and the "player resubscribed" re-offer started attempts 1 and 2 of the offerer 35 ms
apart. The answerer answered both, the offerer dialed the answer to attempt 2 with matching credentials, and still
both sides' connectivity checks found no pair for 10 s (`connecting canceled by caller`); attempt 3 connected at once.
pion logged only read errors of the relay sockets of the agents closed in between. Not understood yet; suspect state
left over from closing an agent while it was still gathering (TURN allocations).

The double offer itself came from the re-offer: it repeated an offer that was sent after the resubscription was
announced, i.e. one the remote could not have missed. Fixed: only an attempt started before the announcement (or
before our own stream reopened) is repeated (`Peer.AwaitingAnswerSince`). The underlying failure of two quick
attempts remains open.
