package adapter

import (
	"context"
	"errors"
	"faf-pioneer/applog"
	"faf-pioneer/faf"
	"faf-pioneer/gpgnet"
	"faf-pioneer/icebreaker"
	"faf-pioneer/launcher"
	"faf-pioneer/peering"
	"faf-pioneer/util"
	"fmt"
	"go.uber.org/zap"
	"time"
)

const defaultStableConnectionThreshold = 30 * time.Second

type Adapter struct {
	gpgNetFromGame            chan gpgnet.Message
	gpgNetToGame              chan gpgnet.Message
	gpgNetToFafClient         chan gpgnet.Message
	gpgNetFromFafClient       chan gpgnet.Message
	gameDataToGame            chan *[]byte
	icebreakerClient          *icebreaker.Client
	ctx                       context.Context
	cancel                    context.CancelFunc
	launcherInfo              *launcher.Info
	stableConnectionThreshold time.Duration
}

func New(ctx context.Context, cancel context.CancelFunc, info *launcher.Info) *Adapter {
	instance := &Adapter{
		ctx:                       ctx,
		cancel:                    cancel,
		launcherInfo:              info,
		gpgNetFromGame:            make(chan gpgnet.Message),
		gpgNetToGame:              make(chan gpgnet.Message),
		gpgNetToFafClient:         make(chan gpgnet.Message),
		gpgNetFromFafClient:       make(chan gpgnet.Message),
		gameDataToGame:            make(chan *[]byte),
		icebreakerClient:          icebreaker.NewClient(ctx, info.ApiRoot, info.GameId, info.AccessToken),
		stableConnectionThreshold: defaultStableConnectionThreshold,
	}

	return instance
}

func (a *Adapter) WriteLogEntryToRemote(entries []*applog.LogEntry) error {
	return a.icebreakerClient.WriteLogEntryToRemote(entries)
}

// maxEventStreamBackoff caps the wait between reconnects of the icebreaker event stream. Every event sent while
// the stream is down is lost, so after a network outage the adapter must listen again quickly: with 30 s it often
// still waited long after the network was back, and missed the offers and answers of the recovery (FINDINGS F12).
const maxEventStreamBackoff = 4 * time.Second

func (a *Adapter) Start() error {
	// Gather ICE servers and listen for signalling events.
	sessionGameResponse, err := a.icebreakerClient.GetGameSession()
	if err != nil {
		return fmt.Errorf("could not query turn servers: %v", err)
	}

	// Start listening for ICE-Breaker events (SSE - server side event),
	// if listen are failed to connect or dropped connection after,
	// we should retry subscribing to "lobby" events.
	iceBreakerEventChannel := make(chan icebreaker.EventMessage)
	go func() {
		backoff := time.Second
		for {
			listenStartedAt := time.Now()
			connected, listenErr := a.icebreakerClient.Listen(iceBreakerEventChannel)
			if connected && time.Since(listenStartedAt) >= a.stableConnectionThreshold {
				backoff = time.Second
			}
			if listenErr != nil && !errors.Is(listenErr, context.Canceled) {
				applog.Error("Could not start listening ICE-Breaker API (server-side) events", zap.Error(listenErr))
			}
			select {
			case <-a.ctx.Done():
				return
			case <-time.After(backoff):
				if backoff < maxEventStreamBackoff {
					backoff *= 2
				}
			}
		}
	}()

	turnServer, err := peering.ParseIceServers(sessionGameResponse.Servers)
	if err != nil {
		return fmt.Errorf("could not parse ice servers: %v", err)
	}

	// Log the obtained ICE servers (credentials are separate fields and never logged).
	for _, server := range sessionGameResponse.Servers {
		applog.Info("Stun/turn server", zap.String("id", server.Id), zap.Strings("urls", server.Urls))
	}

	if len(sessionGameResponse.Servers) == 0 {
		applog.Error("No stun/turn servers available, potential server misconfiguration")
	}

	// The UDP port the game will use for all peers. It stays reserved until CreateLobby hands it to the game.
	gamePort, err := util.ReserveUdpPort()
	if err != nil {
		return fmt.Errorf("failed to find free udp game port: %v", err)
	}
	gameUdpPort := gamePort.Port
	applog.Debug("Selected UDP game port", zap.Uint("gamePort", gameUdpPort))

	// Create new ICE peer manager that would manage connections to other players (peers)
	// when we receive events from ICE-Breaker.
	peerManager := peering.NewPeerManager(
		a.ctx,
		a.icebreakerClient,
		a.launcherInfo,
		sessionGameResponse,
		gameUdpPort,
		turnServer,
		iceBreakerEventChannel,
		a.gpgNetToGame,
	)
	peerManager.SetGameUdpPortRelease(gamePort.Release)
	a.icebreakerClient.SetOnStreamReopened(peerManager.OnOwnStreamReopened)
	go func() {
		<-a.ctx.Done()
		gamePort.Release()
	}()

	if peerManager.IsTurnRelayForced() {
		applog.Debug("Forcing TURN relay on")
	}

	// Initialize GPG-Net control plane server (connects to FAF.exe) and client (connects to FAF-Client).
	gpgNetServer := faf.NewGpgNetServer(a.ctx, a.cancel, peerManager, a.launcherInfo.GpgNetPort)
	gpgNetClient := faf.NewGpgNetClient(a.ctx, a.launcherInfo.GpgNetClientPort)

	// Redirect messages from FAF.exe to FAF-Client
	go util.RedirectChannelWithContext(a.ctx, a.gpgNetFromGame, a.gpgNetToFafClient)
	// Redirect messages from FAF-Client to FAF.exe
	go func() {
		for {
			select {
			case msg, ok := <-a.gpgNetFromFafClient:
				if !ok {
					return
				}

				if baseMsg, isBase := msg.(*gpgnet.BaseMessage); isBase {
					parsedMsg, parseErr := baseMsg.TryParse()
					if parseErr == nil {
						processed := gpgNetServer.ProcessMessage(parsedMsg)
						a.gpgNetToGame <- processed
						continue
					}
				}

				a.gpgNetToGame <- msg
			case <-a.ctx.Done():
				return
			}
		}
	}()

	// Start the GPG-Net control server that acts like a primary bridge between game and this network adapter.
	go func() {
		if listenErr := gpgNetServer.Listen(a.gpgNetFromGame, a.gpgNetToGame); listenErr != nil {
			applog.Error("Failed to start listening GPG-Net control server connections", zap.Error(listenErr))
		}
	}()

	// Start the GPG-Net client that will proxy data from game to FAF-Client.
	go func() {
		if connectErr := gpgNetClient.Connect(a.gpgNetToFafClient, a.gpgNetFromFafClient); connectErr != nil {
			applog.Error("Failed to start listening GPG-Net client proxy connections", zap.Error(connectErr))
		}
		a.cancel()
	}()

	peerManager.Start()
	return nil
}
