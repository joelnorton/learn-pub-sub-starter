package main

import (
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	const rabbitConnString = "amqp://guest:guest@localhost:5672/"

	conn, err := amqp.Dial(rabbitConnString)
	if err != nil {
		log.Fatalf("could not connect to RabbitMQ: %v", err)
	}
	defer conn.Close()
	fmt.Println("Peril game client connected to RabbitMQ!")

	u, err := gamelogic.ClientWelcome()
	if err != nil {
		log.Fatalf("Client Welcome Failed %v", err)
	}

	gs := gamelogic.NewGameState(u)

	publishCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("could not create channel: %v", err)
	}

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilDirect,
		routing.PauseKey+"."+gs.GetUsername(),
		routing.PauseKey,
		pubsub.Transient,
		handlerPause(gs),
	)
	if err != nil {
		log.Fatalf("could not subscribe to ExchangePerilDirect Pause: %v", err)
	}

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		routing.WarRecognitionsPrefix,
		routing.WarRecognitionsPrefix+".*",
		pubsub.Durable,
		handlerWar(gs, publishCh),
	)
	if err != nil {
		log.Fatalf("could not subscribe to ExchangePerilDirect War: %v", err)
	}

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		routing.ArmyMovesPrefix+"."+gs.Player.Username,
		routing.ArmyMovesPrefix+".*",
		pubsub.Transient,
		handlerMove(gs, publishCh),
	)
	if err != nil {
		log.Fatalf("could not subscribe to ExchangePerilTopic Topic: %v", err)
	}

userInputLoop:
	for {
		s := gamelogic.GetInput()
		if len(s) == 0 {
			continue
		}
		fw := s[0]
		switch fw {
		case "spawn":
			err = gs.CommandSpawn(s)
			if err != nil {
				fmt.Printf("Failed to spawn: %v", err)
			}
		case "move":
			move, err := gs.CommandMove(s)
			if err != nil {
				fmt.Println("Failed to move")
				continue
			}
			err = pubsub.PublishJSON(publishCh, routing.ExchangePerilTopic, routing.ArmyMovesPrefix+"."+gs.Player.Username, move)
			if err == nil {
				fmt.Println("Move successfully published")
			}
		case "status":
			gs.CommandStatus()
		case "help":
			gamelogic.PrintClientHelp()
		case "spam":
			if len(s) < 2 {
				fmt.Println("Spamming requires a number")
				continue
			}
			c, err := strconv.Atoi(s[1])
			if err != nil {
				fmt.Println("Spamming requires a number")
				continue
			}
			for i := 0; i < c; i++ {
				message := gamelogic.GetMaliciousLog()
				pubsub.PublishGameLog(publishCh, routing.GameLog{Message: message, Username: gs.Player.Username, CurrentTime: time.Now()})
			}

		case "quit", "exit":
			gamelogic.PrintQuit()
			break userInputLoop
		default:
			fmt.Println("Unknown command")
		}
	}
}

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.AckType {
	return func(ps routing.PlayingState) pubsub.AckType {
		defer fmt.Print("> ")
		gs.HandlePause(ps)
		return pubsub.Ack
	}
}

func handlerMove(gs *gamelogic.GameState, channel *amqp.Channel) func(gamelogic.ArmyMove) pubsub.AckType {
	return func(move gamelogic.ArmyMove) pubsub.AckType {
		defer fmt.Print("> ")
		outcome := gs.HandleMove(move)
		if outcome == gamelogic.MoveOutComeSafe {
			return pubsub.Ack
		}
		if outcome == gamelogic.MoveOutcomeMakeWar {
			topic := fmt.Sprintf("%s.%s", routing.WarRecognitionsPrefix, move.Player.Username)
			data := gamelogic.RecognitionOfWar{Attacker: move.Player, Defender: gs.GetPlayerSnap()}
			err := pubsub.PublishJSON(channel, routing.ExchangePerilTopic, topic, data)
			if err != nil {
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		}
		if outcome == gamelogic.MoveOutcomeSamePlayer {
			return pubsub.NackDiscard
		}
		return pubsub.NackDiscard
	}
}

func handlerWar(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.RecognitionOfWar) pubsub.AckType {
	return func(rw gamelogic.RecognitionOfWar) pubsub.AckType {
		defer fmt.Print("> ")
		message := ""
		o, w, l := gs.HandleWar(rw)
		switch o {
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.NackRequeue
		case gamelogic.WarOutcomeNoUnits:
			return pubsub.NackDiscard
		case gamelogic.WarOutcomeOpponentWon, gamelogic.WarOutcomeYouWon:
			message = fmt.Sprintf("%s won a war against %s", w, l)
		case gamelogic.WarOutcomeDraw:
			message = fmt.Sprintf("A war between %s and %s resulted in a draw", w, l)
		default:
			fmt.Println("Invalid Outcome")
			return pubsub.NackDiscard
		}
		err := pubsub.PublishGameLog(ch, routing.GameLog{Message: message, Username: rw.Attacker.Username, CurrentTime: time.Now()})
		if err != nil {
			return pubsub.NackRequeue
		}
		return pubsub.Ack
	}
}
