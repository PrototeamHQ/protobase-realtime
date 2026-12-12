package hub

// Conn is one socket. User is empty for an anonymous session. ID is minted by the relay for the socket, so it
// identifies the sender to others without exposing the sign-in session. A LiveOnly socket only follows live queries:
// the hub holds it by session alone, so it is never present, never reached as its person and never added to a channel.
type Conn struct {
	ID        string
	User      string
	Anonymous bool
	LiveOnly  bool
	Session   string
	sink      Sink

	// Guarded by the app's mutex.
	allowed set[string]
	// receiveOnly are the allowed channels the socket may not send on.
	receiveOnly set[string]
	joined      map[string]*joined
	// away is set while the client says it is suspended.
	away bool
}

// person reports whether the hub holds the socket as its person's device: present, and reached by person.
func (c *Conn) person() bool { return !c.Anonymous && !c.LiveOnly }

type joined struct {
	ref *string
	// interest is nil while the socket has not said what it views: then nothing is filtered.
	interest set[string]
	// hears is set once the socket got an open channel's presence state, so it gets the changes after it;
	// presenceKey is what its own presence there is listed under.
	hears       bool
	presenceKey string
}

// sees reports whether a message about a key reaches this joined socket. An empty key reaches everyone.
func (j *joined) sees(about string) bool {
	if about == "" || j.interest == nil {
		return true
	}
	_, ok := j.interest[about]
	return ok
}
