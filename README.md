# faf-pioneer
FAF ICE Adapter based on plain [ICE](https://datatracker.ietf.org/doc/html/rfc8445) using [pion/ice](https://github.com/pion/ice) (no WebRTC).
To understand the problem we are trying to solve, please check our [network architecture](docs/network_architecture.md).


<details>

<summary>FAF Pioneer application architecture</summary>

![application-architecture.svg](docs/diagrams/application-architecture.svg)

</details>

#### Plain ICE, no WebRTC

Each remote player gets one `ice.Agent` (pion/ice). The agents gather host, server-reflexive (STUN) and relay (TURN)
candidates and exchange `{ufrag, pwd}` plus the candidate list through the faf-icebreaker (`candidates` event). The
selected candidate pair is a plain datagram connection: game UDP packets are written to it as they are, without SDP,
DTLS, SCTP or data channels.

The roles are strict, as in the Java ICE adapter: the player with the smaller user id is the offerer. It starts every
attempt, sends an offer and dials (controlling agent). The answerer creates its agent only when an offer arrives, answers
it and accepts; it never starts an attempt itself. Every ufrag carries its role and attempt number (`o12x…` is the offer
of attempt 12, `a12x…` the answer to it), so the offerer ignores answers to earlier attempts instead of dialing them.

Note: without DTLS the game datagrams are neither encrypted nor authenticated beyond the ICE address checks
(same as the Java/Kotlin ICE adapters).

With `--force-turn-relay` (or `forceRelay` from the faf-icebreaker session) only relay candidates are gathered and
sent, so the remote player never learns the local or public addresses. There is no fallback: if no TURN server is
reachable, the connection fails and is retried relay-only.

Connection loss is detected by the ICE keepalives (disconnected/failed timeouts); a failed attempt is retried with a
fresh agent.

## How to run & test

**!!! This section is subject to change as we are still in a very early stage. !!!**

The docker-compose.yaml provides you with all services you need to run & test this application.

* The faf-icebreaker as our signalling server and turn server provider (along with MariaDB & RabbitMQ as dependencies)
* Eturnal as a STUN and TURN server

To set up everything just run

```shell script
docker compose up -d
```
This will start all services in the right order and with default configuration.

Now you need to run the faf-pioneer on 2 pcs / VMs. Both need to be able to contact the faf-icebreaker application. You can expose the app via tools like Ngrok.

So on local machine you run it via
```shell script
./run_test_as.sh 1
```

On the remote end you have to specify the icebreaker API. This is an example:
````shell script
API_ROOT=<ngrok-url>> ./run_test_as.sh 2
````

Now to receive data run netcat to listen on port 60000. To send data to the other side send it via netcat to localhost port 18ßßß.
Always use UDP here! Also, dependening on your version, you might need to specify IPv4.

### Testing with launcher

#### Using native FAF-Client
1. Download and checkout `pioneer` branch for [downlords-faf-client](https://github.com/FAForever/downlords-faf-client/tree/pioneer) repository.
2. Set the launcher environment variable `PIONEER_BIN_NAME` to output binary of `faf-ice`.

#### Using go-emulation of FAF-Client

1. Run the [faf-launcher-emulator](./cmd/faf-launcher-emulator/main.go) with the same arguments 
as [faf-ice](./cmd/faf-ice/main.go)
2. Run the [faf-ice](./cmd/faf-ice/main.go)
3. Start the game, an example:
```
cd /D C:\ProgramData\FAForever\bin
ForgedAlliance.exe /init init.lua /nobugreport /gpgnet 127.0.0.1:21000 /numgames 11 /numgames 12 /log "C:\ProgramData\FAForever\logs\test.log"
```

## Data flow

There is a continuous data flow between this application, the Forged Alliance game, the FAF client and (obviously) the whole stack of these 3 applications on other players computers.

More details can be found in [GPGnet protocol docs](docs/gpgnet.md).

### Local launch order
(Work in Progress)
1. The FAF client launches this ICE adapter and waits for it to signal readiness.
    * In prior iterations this was due to the ICE adapter running an RPC server and the FAF client successfully connecting to it. 
2. The FAF client launches the Forged Alliance game.
3. The Forged Alliance game connects to the TCP server for the GpgNet port, that the FAF client has passed to both the ICE adapter and the game.
4. The Forged Alliance game send a `GameState=Idle` message to the ICE adapter.
5. The FAF client tells the ICE adapter to host or join a game (using `CreateLobby` and right after it `HostGame` packets).
6. The ICE adapter tells the game to open a lobby with a predefined udp port.
7. The FAF client tells the game through the ICE adapter whom to connect to.

### faf-icebreaker REST API

The icebreaker API can be looked up in SwaggerUI. Once started via docker compose, you can find at
at http://localhost:8080/q/swagger-ui/.

## Glossary

Due to the long arching history of connectivity among the history of the Forged Alliance Forever, a confusing terminology has established.

* ICE Adapter
  * An adapter application between the FAF client and the game that orchestrates the communication so that connectivity to other players is done externally (in this iteration via pion/ice and local socket handling).
* Icebreaker
  * The new signalling server.
  * Grants access to the list of available STUN and TURN servers along with session based credentials.
* Lobby server
  * The service that the FAF client uses to manage game lobbies and initiate information on who plays with whom. In prior ICE adapter iterations it also had the role of the signalling server proxied via the FAF client.
* RPC connection
  * In prior iterations the FAF client communicated with the ICE adapter via JSON-RPC 2.0
  * The ICE adapter was the host.
* GpgNet
  * A binary TCP protocol for exchanging messages between the game and the lobby server.
  * The ICE adapter is acting as a server and the game connects to it. The port is specified as launch parameter of both applications.
  * Due to ICE changing ports and ip addresses, the ICE adapter has to read, intercept and modify some of the messages.
  * The protocol can be extended for more messages via SIM mods or game patches. Thus the adapter needs to handle and pass through all unknown messages to ensure compatibility.

## Contribute

This is the first Go application in FAForever project. We have absolutely no Go experience so far. If we do not follow best practices and you have improvements, all help is welcome.