// Live subscription check for the Kascada + Koral stack (KOR-45: "the query API's live
// subscriptions work"). Over one graphql-transport-ws connection it subscribes to
// profileUpdates (profile job -> profile-updates) and liveEvents (unified-events), and exits 0
// once both have delivered; exits 1 on a protocol error, a malformed payload, or when either
// is missing after TIMEOUT_MS. The event producer must be running.
//
//   node koral/subscription-check.mjs [ws://localhost:8080/graphql/ws]
const url = process.argv[2] ?? "ws://localhost:8080/graphql/ws";
const timeoutMs = Number(process.env.TIMEOUT_MS ?? 60000);
const fail = (message) => { console.error(`FAILED: ${message}`); process.exit(1); };

const subscriptions = {
  profileUpdates: {
    id: "1", query: "subscription { profileUpdates { canonicalId tenantId action } }",
    valid: (d) => d?.canonicalId && d?.tenantId && ["create", "update"].includes(d?.action),
  },
  liveEvents: {
    id: "2", query: "subscription { liveEvents { eventId eventType tenantId canonicalId eventTime } }",
    valid: (d) => d?.eventId && d?.eventType && d?.tenantId && d?.canonicalId && d?.eventTime,
  },
};
const pending = new Set(Object.keys(subscriptions));

const ws = new WebSocket(url, "graphql-transport-ws");
setTimeout(() => fail(`no delivery within ${timeoutMs} ms from: ${[...pending].join(", ")}`), timeoutMs);
ws.onerror = (event) => fail(`WebSocket error: ${event.message ?? "connection failed"}`);
ws.onopen = () => ws.send(JSON.stringify({ type: "connection_init" }));
ws.onmessage = ({ data }) => {
  const message = JSON.parse(String(data));
  if (message.type === "connection_ack") {
    for (const { id, query } of Object.values(subscriptions)) {
      ws.send(JSON.stringify({ id, type: "subscribe", payload: { query } }));
    }
  } else if (message.type === "next") {
    const [name, subscription] = Object.entries(subscriptions).find(([, s]) => s.id === message.id) ?? [];
    if (!name) fail(`message for an unknown subscription ${JSON.stringify(message)}`);
    const payload = message.payload?.data?.[name];
    if (!subscription.valid(payload)) fail(`unexpected ${name} payload ${JSON.stringify(message)}`);
    if (pending.delete(name)) console.log(`OK: ${name} delivered ${JSON.stringify(payload)}`);
    if (pending.size === 0) process.exit(0);
  } else if (message.type === "error" || message.type === "complete") {
    fail(`subscription ended: ${JSON.stringify(message)}`);
  }
};
