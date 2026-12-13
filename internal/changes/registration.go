package changes

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
)

// Target is the socket topic a registration's frames go to. The client calls it from its one reader, outside its
// lock, so a target may call back into the client.
type Target interface {
	// Change hands on one entry of a transaction, as the service shaped it, its cursor included.
	Change(entry json.RawMessage)
	// End says the registration ended: the service ended it, with Gap, Revoked or Refused, or the client stopped
	// for good, with Stopped. The client has dropped it. A dropped connection ends nothing: the client registers it
	// again from its last cursor once the service is back.
	End(reason string)
}

// Registration is one live query registered with the service. Its fields are guarded by the client's mutex.
type Registration struct {
	client *Client
	app    string
	id     string
	start  Start
	target Target
	// sent is set while the current connection holds the registration.
	sent bool
}

type regKey struct{ app, id string }

func (r *Registration) key() regKey { return regKey{r.app, r.id} }

// advance moves the start past a delivered entry, so a registration made again resumes after it.
func (r *Registration) advance(cursor string) {
	r.start.Snapshot, r.start.Cursor = nil, cursor
}

// Unregister ends the registration; the service hears of it when it holds it. A second call does nothing.
func (r *Registration) Unregister() {
	c := r.client
	c.mu.Lock()
	defer c.mu.Unlock()
	r.unregisterLocked()
}

// unregisterLocked ends the registration, under its client's mutex.
func (r *Registration) unregisterLocked() {
	c := r.client
	if c.regs[r.key()] != r {
		return
	}
	delete(c.regs, r.key())
	if r.sent {
		// An unregister never counts against the app's bound, so the service never keeps a registration nobody holds.
		c.send(queued{app: r.app, msg: unregisterMessage(r.app, r.id)})
	}
}

func newRegistrationID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b) // crypto/rand.Read never returns an error
	return base64.RawURLEncoding.EncodeToString(b)
}
