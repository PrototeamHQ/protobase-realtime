// Two stock Phoenix clients on an open channel: one tracks its presence, the other follows it with Phoenix's own
// Presence until the first one's socket closes.
// Usage: node presence.mjs <endpoint> <tracker's ticket> <follower's ticket>. Prints one JSON line per sync.
import { Presence, Socket } from "phoenix"

const [endpoint, trackerTicket, followerTicket] = process.argv.slice(2)
const report = (step, detail) => console.log(JSON.stringify({ step, detail }))

const tracker = new Socket(endpoint, { params: { ticket: trackerTicket } })
tracker.connect()
const tracked = tracker.channel("sb:room", { presence: { key: "ann" } })
tracked.join().receive("ok", () => {
  tracked.push("presence_track", { name: "Ann" }).receive("ok", follow)
})

function follow() {
  const follower = new Socket(endpoint, { params: { ticket: followerTicket } })
  follower.connect()
  const channel = follower.channel("sb:room", {})
  const presence = new Presence(channel)
  let seen = false
  presence.onSync(() => {
    const list = presence.list((key, { metas }) => ({ key, names: metas.map((meta) => meta.name) }))
    report("sync", list)
    if (!seen && list.length > 0) {
      seen = true
      tracker.disconnect()
      return
    }
    if (seen && list.length === 0) {
      follower.disconnect(() => process.exit(0))
    }
  })
  channel.join()
}
