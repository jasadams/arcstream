// Live subscription check for the Kascada + Koral stack (KOR-45: "the query API's live
// subscriptions work"). Subscribes to profileUpdates over graphql-transport-ws and exits 0
// once a profile update (from the profile job, through Kascada) arrives; exits 1 on a
// protocol error or when none arrives in TIMEOUT_MS. The event producer must be running.
//
//   node koral/subscription-check.mjs [ws://localhost:8080/graphql/ws]
const url = process.argv[2] ?? "ws://localhost:8080/graphql/ws";
const timeoutMs = Number(process.env.TIMEOUT_MS ?? 60000);
const fail = (message) => { console.error(`FAILED: ${message}`); process.exit(1); };

const ws = new WebSocket(url, "graphql-transport-ws");
setTimeout(() => fail(`no profile update within ${timeoutMs} ms`), timeoutMs);
ws.onerror = (event) => fail(`WebSocket error: ${event.message ?? "connection failed"}`);
ws.onopen = () => ws.send(JSON.stringify({ type: "connection_init" }));
ws.onmessage = ({ data }) => {
  const message = JSON.parse(String(data));
  if (message.type === "connection_ack") {
    ws.send(JSON.stringify({
      id: "1", type: "subscribe",
      payload: { query: "subscription { profileUpdates { canonicalId tenantId action } }" },
    }));
  } else if (message.type === "next") {
    const update = message.payload?.data?.profileUpdates;
    if (!update?.canonicalId || !update?.tenantId || !["create", "update"].includes(update?.action)) {
      fail(`unexpected payload ${JSON.stringify(message)}`);
    }
    console.log(`OK: live profile update received ${JSON.stringify(update)}`);
    process.exit(0);
  } else if (message.type === "error" || message.type === "complete") {
    fail(`subscription ended: ${JSON.stringify(message)}`);
  }
};
