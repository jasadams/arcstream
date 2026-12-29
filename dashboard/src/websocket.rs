use serde::de::DeserializeOwned;
use serde::Deserialize;
use std::rc::{Rc, Weak};
use std::cell::RefCell;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use web_sys::{Event, MessageEvent, WebSocket};
use leptos::prelude::*;

use crate::components::pipeline::TopicRecord;
use crate::server::api::LiveProfile;

#[derive(Clone, Debug, Deserialize)]
pub struct ProfileUpdateMessage {
    #[serde(alias = "canonicalId")]
    pub canonical_id: String,
    #[serde(alias = "tenantId")]
    pub tenant_id: String,
    pub profile: LiveProfile,
    #[serde(default)]
    pub action: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct LiveEventMessage {
    #[serde(alias = "eventId")]
    pub event_id: String,
    #[serde(alias = "eventType")]
    pub event_type: String,
    #[serde(alias = "tenantId")]
    pub tenant_id: String,
    #[serde(alias = "eventTime")]
    pub event_time: String,
    #[serde(alias = "canonicalId")]
    pub canonical_id: String,
    #[serde(alias = "anonymousId")]
    pub anonymous_id: String,
    #[serde(alias = "userId")]
    pub user_id: String,
    #[serde(alias = "pageUrl")]
    pub page_url: String,
    #[serde(alias = "deviceType")]
    pub device_type: String,
    pub browser: String,
    pub country: String,
}

#[derive(Clone, Copy)]
pub struct ProfileStream(pub RwSignal<Option<ProfileUpdateMessage>>);

#[derive(Clone, Copy)]
pub struct EventStream(pub RwSignal<Option<LiveEventMessage>>);

/// One subscription. It owns the current socket, the callbacks registered on it
/// and any pending reconnect; disconnecting or dropping it releases them all.
pub struct WsHandle {
    subscription: Rc<RefCell<Subscription>>,
}

#[derive(Default)]
struct Subscription {
    connection: Option<Connection>,
    reconnect: Option<Reconnect>,
}

/// A socket and the callbacks it may call.
struct Connection {
    socket: WebSocket,
    _on_open: Closure<dyn FnMut()>,
    _on_message: Closure<dyn FnMut(MessageEvent)>,
    _on_close: Closure<dyn FnMut()>,
}

struct Reconnect {
    timer: i32,
    _callback: Closure<dyn FnMut()>,
}

thread_local! {
    /// Closes a socket that was released before it had connected. It is shared by
    /// every socket, so it outlives all of them.
    static CLOSE_ON_OPEN: Closure<dyn FnMut(Event)> = Closure::new(|event: Event| {
        if let Some(socket) = event.target().and_then(|t| t.dyn_into::<WebSocket>().ok()) {
            let _ = socket.close();
        }
    });
}

/// Drops callbacks after the current task, as one of them may be the caller.
fn drop_later<T: 'static>(value: T) {
    leptos::task::spawn_local(async move { drop(value) });
}

impl Connection {
    fn release(self) {
        self.socket.set_onmessage(None);
        self.socket.set_onclose(None);
        // Closing a socket that is still connecting logs a browser warning, so
        // that one is closed when it opens.
        if self.socket.ready_state() == WebSocket::CONNECTING {
            CLOSE_ON_OPEN.with(|close| self.socket.set_onopen(Some(close.as_ref().unchecked_ref())));
        } else {
            self.socket.set_onopen(None);
            let _ = self.socket.close();
        }
        drop_later(self);
    }
}

impl WsHandle {
    pub fn disconnect(&self) {
        let mut subscription = self.subscription.borrow_mut();
        if let Some(connection) = subscription.connection.take() {
            connection.release();
        }
        if let Some(reconnect) = subscription.reconnect.take() {
            web_sys::window().expect("no window").clear_timeout_with_handle(reconnect.timer);
            drop_later(reconnect);
        }
    }
}

impl Drop for WsHandle {
    fn drop(&mut self) {
        self.disconnect();
    }
}

pub fn provide_stream_contexts() {
    let profile_signal: RwSignal<Option<ProfileUpdateMessage>> = RwSignal::new(None);
    let event_signal: RwSignal<Option<LiveEventMessage>> = RwSignal::new(None);
    provide_context(ProfileStream(profile_signal));
    provide_context(EventStream(event_signal));
}

const PROFILE_FIELDS: &str = "canonicalId tenantId profile { canonicalId userId tenantId firstSeen lastSeen totalEvents events1D events7D events30D events90D avgSessionDurationSec pageViews clicks logins featureUses lastPage lastCountry lastDevice lastBrowser topPages topFeatures } action";

const EVENT_FIELDS: &str = "eventId eventType tenantId eventTime canonicalId anonymousId userId pageUrl deviceType browser country";

pub fn subscribe_profile_updates(
    signal: RwSignal<Option<ProfileUpdateMessage>>,
) -> WsHandle {
    let query = format!("subscription {{ profileUpdates {{ {} }} }}", PROFILE_FIELDS);
    let msg = serde_json::json!({
        "type": "subscribe", "id": "1",
        "payload": { "query": query }
    })
    .to_string();
    connect_graphql_ws(msg, "profileUpdates", make_profile_cb(signal))
}

pub fn subscribe_profile_update(
    tenant_id: &str,
    canonical_id: &str,
    signal: RwSignal<Option<ProfileUpdateMessage>>,
) -> WsHandle {
    let query = format!(
        "subscription($tenantId: String!, $canonicalId: String!) {{ profileUpdate(tenantId: $tenantId, canonicalId: $canonicalId) {{ {} }} }}",
        PROFILE_FIELDS
    );
    let msg = serde_json::json!({
        "type": "subscribe", "id": "1",
        "payload": {
            "query": query,
            "variables": { "tenantId": tenant_id, "canonicalId": canonical_id }
        }
    })
    .to_string();
    connect_graphql_ws(msg, "profileUpdate", make_profile_cb(signal))
}

pub fn subscribe_live_events(
    signal: RwSignal<Option<LiveEventMessage>>,
) -> WsHandle {
    let query = format!("subscription {{ liveEvents {{ {} }} }}", EVENT_FIELDS);
    let msg = serde_json::json!({
        "type": "subscribe", "id": "1",
        "payload": { "query": query }
    })
    .to_string();
    connect_graphql_ws(msg, "liveEvents", make_event_cb(signal))
}

pub fn subscribe_live_events_filtered(
    tenant_id: &str,
    signal: RwSignal<Option<LiveEventMessage>>,
) -> WsHandle {
    let query = format!(
        "subscription($tenantId: String) {{ liveEvents(tenantId: $tenantId) {{ {} }} }}",
        EVENT_FIELDS
    );
    let msg = serde_json::json!({
        "type": "subscribe", "id": "1",
        "payload": {
            "query": query,
            "variables": { "tenantId": tenant_id }
        }
    })
    .to_string();
    connect_graphql_ws(msg, "liveEvents", make_event_cb(signal))
}

/// A sample of one of the pipeline's topics; `topic` is the query API's name for it.
pub fn subscribe_topic_records(
    topic: &str,
    on_record: impl Fn(TopicRecord) + 'static,
) -> WsHandle {
    let msg = serde_json::json!({
        "type": "subscribe", "id": "1",
        "payload": {
            "query": "subscription($topic: Topic!) { topicRecords(topic: $topic) { json time backlog } }",
            "variables": { "topic": topic }
        }
    })
    .to_string();
    connect_graphql_ws(msg, "topicRecords", Rc::new(on_record))
}

fn make_profile_cb(
    signal: RwSignal<Option<ProfileUpdateMessage>>,
) -> Rc<dyn Fn(ProfileUpdateMessage)> {
    Rc::new(move |msg: ProfileUpdateMessage| {
        leptos::task::spawn_local(async move {
            let _ = signal.try_set(Some(msg));
        });
    })
}

fn make_event_cb(signal: RwSignal<Option<LiveEventMessage>>) -> Rc<dyn Fn(LiveEventMessage)> {
    Rc::new(move |msg: LiveEventMessage| {
        leptos::task::spawn_local(async move {
            let _ = signal.try_set(Some(msg));
        });
    })
}

#[derive(Deserialize)]
struct GqlWsMessage {
    #[serde(rename = "type")]
    msg_type: String,
    #[serde(default)]
    _id: Option<String>,
    #[serde(default)]
    payload: Option<serde_json::Value>,
}

fn build_ws_url(path: &str) -> String {
    let window = web_sys::window().expect("no window");
    let location = window.location();
    let protocol = location.protocol().unwrap_or_else(|_| "http:".into());
    let host = location.host().unwrap_or_else(|_| "localhost".into());
    let ws_protocol = if protocol == "https:" { "wss:" } else { "ws:" };
    format!("{ws_protocol}//{host}{path}")
}

fn connect_graphql_ws<T: DeserializeOwned + 'static>(
    subscribe_msg: String,
    data_field: &'static str,
    on_update: Rc<dyn Fn(T)>,
) -> WsHandle {
    let subscription = Rc::new(RefCell::new(Subscription::default()));
    do_connect(subscribe_msg, data_field, on_update, Rc::downgrade(&subscription));
    WsHandle { subscription }
}

// The callbacks are owned by the subscription, so they hold it weakly.
fn do_connect<T: DeserializeOwned + 'static>(
    subscribe_msg: String,
    data_field: &'static str,
    on_update: Rc<dyn Fn(T)>,
    subscription: Weak<RefCell<Subscription>>,
) {
    let Some(state) = subscription.upgrade() else { return };

    let url = build_ws_url("/graphql/ws");

    let socket = match WebSocket::new_with_str(&url, "graphql-transport-ws") {
        Ok(socket) => socket,
        Err(_) => {
            schedule_reconnect(subscribe_msg, data_field, on_update, subscription);
            return;
        }
    };

    let ws_clone = socket.clone();
    let msg_for_open = subscribe_msg.clone();
    let on_open = Closure::<dyn FnMut()>::new(move || {
        let init = r#"{"type":"connection_init"}"#;
        let _ = ws_clone.send_with_str(init);
        let _ = ws_clone.send_with_str(&msg_for_open);
    });
    socket.set_onopen(Some(on_open.as_ref().unchecked_ref()));

    let on_update_msg = on_update.clone();
    let on_message = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
        if let Some(text) = event.data().as_string() {
            if let Ok(msg) = serde_json::from_str::<GqlWsMessage>(&text) {
                match msg.msg_type.as_str() {
                    "connection_ack" => {}
                    "ping" => {
                        if let Some(ws) = event
                            .target()
                            .and_then(|t| t.dyn_into::<WebSocket>().ok())
                        {
                            let _ = ws.send_with_str(r#"{"type":"pong"}"#);
                        }
                    }
                    "next" => {
                        if let Some(payload) = msg.payload {
                            if let Some(data) = payload.get("data") {
                                if let Some(update_val) = data.get(data_field) {
                                    if let Ok(update) =
                                        serde_json::from_value::<T>(update_val.clone())
                                    {
                                        on_update_msg(update);
                                    }
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    });
    socket.set_onmessage(Some(on_message.as_ref().unchecked_ref()));

    // A socket that fails also closes, so this covers errors as well.
    let on_close = Closure::<dyn FnMut()>::new(move || {
        schedule_reconnect(
            subscribe_msg.clone(),
            data_field,
            on_update.clone(),
            subscription.clone(),
        );
    });
    socket.set_onclose(Some(on_close.as_ref().unchecked_ref()));

    let replaced = state.borrow_mut().connection.replace(Connection {
        socket,
        _on_open: on_open,
        _on_message: on_message,
        _on_close: on_close,
    });
    if let Some(replaced) = replaced {
        replaced.release();
    }
}

fn schedule_reconnect<T: DeserializeOwned + 'static>(
    subscribe_msg: String,
    data_field: &'static str,
    on_update: Rc<dyn Fn(T)>,
    subscription: Weak<RefCell<Subscription>>,
) {
    let Some(state) = subscription.upgrade() else { return };

    let callback = Closure::<dyn FnMut()>::new(move || {
        do_connect(
            subscribe_msg.clone(),
            data_field,
            on_update.clone(),
            subscription.clone(),
        );
    });
    let window = web_sys::window().expect("no window");
    let timer = window
        .set_timeout_with_callback_and_timeout_and_arguments_0(
            callback.as_ref().unchecked_ref(),
            3000,
        )
        .expect("set the reconnect timer");
    let replaced = state.borrow_mut().reconnect.replace(Reconnect { timer, _callback: callback });
    if let Some(replaced) = replaced {
        drop_later(replaced);
    }
}
