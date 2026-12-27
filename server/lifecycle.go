package server

import "fmt"

// State represents the lifecycle phase of a DAP session.
type State int

const (
	// StateCreated is the initial state before an initialize request succeeds.
	StateCreated State = iota
	// StateInitialized is active after initialize succeeds and before configurationDone.
	StateInitialized
	// StateConfigured is active after configurationDone succeeds.
	StateConfigured
	// StateClosed indicates the session has disconnected or terminated.
	StateClosed
)

// String returns a human-readable state name.
func (s State) String() string {
	switch s {
	case StateCreated:
		return "created"
	case StateInitialized:
		return "initialized"
	case StateConfigured:
		return "configured"
	case StateClosed:
		return "closed"
	default:
		return fmt.Sprintf("unknown(%d)", int(s))
	}
}

// Transition validates and computes the next session State for a DAP command.
// It is a pure function so lifecycle transitions can be tested exhaustively
// without network or stream I/O.
func Transition(cur State, command string) (State, error) {
	if cur == StateClosed {
		return StateClosed, UserError(ErrInvalidState, fmt.Sprintf("cannot handle %q: session is closed", command))
	}

	switch command {
	case "initialize":
		if cur != StateCreated {
			return cur, UserError(ErrInvalidState, "initialize request already handled")
		}
		return StateInitialized, nil
	case "disconnect":
		return StateClosed, nil
	case "configurationDone":
		if cur == StateCreated {
			return cur, UserError(ErrInvalidState, "configurationDone received before initialize")
		}
		return StateConfigured, nil
	default:
		if cur == StateCreated {
			return cur, UserError(ErrInvalidState, fmt.Sprintf("%q received before initialize", command))
		}
		return cur, nil
	}
}
