package gpgnet

import (
	"reflect"
	"testing"
)

// Each parsed message must be a value of its own: a message waiting in a channel must not change when the next
// message of the same command is parsed.
func TestTryParseReturnsDistinctMessages(t *testing.T) {
	first, err := (&BaseMessage{Command: MessageCommandGameResult, Args: []interface{}{int32(1), "victory 10"}}).TryParse()
	if err != nil {
		t.Fatal(err)
	}
	second, err := (&BaseMessage{Command: MessageCommandGameResult, Args: []interface{}{int32(2), "defeat -10"}}).TryParse()
	if err != nil {
		t.Fatal(err)
	}

	r1, r2 := first.(*GameResultMessage), second.(*GameResultMessage)
	if r1 == r2 {
		t.Fatal("both parsed messages are the same value")
	}
	if r1.TeamId != 1 || r1.Result != "victory 10" {
		t.Errorf("the first message changed to %+v", *r1)
	}
	if r2.TeamId != 2 || r2.Result != "defeat -10" {
		t.Errorf("the second message is %+v", *r2)
	}
}

// Every command of the registry must build into a fresh value. Messages without fields (GameEnded, GameFull) are
// zero-sized, so Go may give them all one address; there is nothing in them to overwrite.
func TestEveryConstructorCreatesANewMessage(t *testing.T) {
	for command, newMessage := range messageConstructors {
		if reflect.TypeOf(newMessage()).Elem().Size() == 0 {
			continue
		}
		if newMessage() == newMessage() {
			t.Errorf("%s: the constructor returns the same message twice", command)
		}
	}
}
