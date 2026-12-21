use crate::market_data::{TbankBookSubscription, TbankOrderBookSnapshot};
use nautilus_core::string::secret::SecretString;
use std::{
    any::Any,
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    pin::Pin,
    str::FromStr,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;

use crate::{
    common::venue::TbankVenue,
    common::{
        Result, TbankAdapterError,
        consts::TBANK_CLIENT_ID,
        ids::{TbankInstrumentIdParts, instrument_id_from_ticker_class_for_venue},
        time::unix_nanos_to_timestamp,
    },
    config::{TbankCredentialSource, TbankDataClientConfig, TbankIndicativeInstrumentConfig},
    grpc::{
        TbankAuthInterceptor, TbankGrpcClients, connect_channel,
        generated::{
            Candle, CandleInstrument, CandleInterval, GetCandlesRequest, GetLastPricesRequest,
            GetLastPricesResponse, GetOrderBookRequest, GetOrderBookResponse, LastPriceType,
            MarketDataRequest, MarketDataResponse, MarketDataServerSideStreamRequest, OrderBook,
            OrderBookInstrument, OrderBookType, SubscribeCandlesRequest, SubscribeOrderBookRequest,
            SubscribeTradesRequest, SubscriptionAction, SubscriptionInterval, SubscriptionStatus,
            Trade, TradeInstrument, TradeSourceType, get_candles_request, market_data_request,
            market_data_response,
        },
        with_timeout,
    },
    instruments::{TbankInstrumentMetadata, TbankInstrumentProvider},
    market_data::{
        MarketDataInstrumentMetadata, TbankBar, TbankCandleReadinessState, TbankMarketDataEvent,
        TbankMarketDataStreamState, TbankQuoteTick, TbankSubscriptionRegistry,
        TbankWireOrderBookSnapshot,
        candles::{ONE_MINUTE_NANOS, one_minute_candle_query_chunks},
        continuity::{BarContinuityDecision, BarContinuityTracker},
        converters::{candle_to_bar, last_price_to_quote, orderbook_to_snapshot, trade_to_tick},
        events::register_tbank_market_data_custom_data,
        supervisor::{
            BackfillCoordinator, HistoricalRequestLimiter, MarketDataClient, RecoveryPublication,
            RecoveryRangeResult, retryable_stream_status,
        },
    },
};

use anyhow::Context;
use async_trait::async_trait;
use chrono::Utc;
use futures_util::{FutureExt, future::join_all};
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    live::{
        runner::{get_data_event_sender, try_get_data_event_sender},
        sender::EventSender,
    },
    messages::{
        DataEvent,
        data::{
            BarsResponse, DataResponse, RequestBars, RequestTrades, SubscribeBars,
            SubscribeBookDepth, SubscribeQuotes, SubscribeTrades, TradesResponse, UnsubscribeBars,
            UnsubscribeBookDepth, UnsubscribeQuotes, UnsubscribeTrades,
        },
    },
    msgbus::{self, TypedHandler, switchboard},
    providers::InstrumentProvider,
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::task::{
    TaskGroup, TaskGroupGuard, TaskJoinOutcome, TaskSlot, TaskSpawner, finish_task,
};
use nautilus_model::{
    data::{Bar, BarType, BookOrder, DEPTH10_LEN, Data, OrderBookDepth, QuoteTick, TradeTick},
    enums::{AggressorSide, BarAggregation, BookType, OrderSide},
    identifiers::{ClientId, InstrumentId, TradeId, Venue},
    instruments::InstrumentAny,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

type MarketDataStreamClient =
    crate::grpc::generated::market_data_stream_service_client::MarketDataStreamServiceClient<
        tonic::codegen::InterceptedService<
            crate::grpc::limited_channel::TbankLimitedChannel,
            TbankAuthInterceptor,
        >,
    >;
type DataEventSender = EventSender<DataEvent>;

enum TbankDataConnection {
    HistoricalDownload(TbankGrpcClients<TbankAuthInterceptor>),
    Live(TbankGrpcClients<TbankAuthInterceptor>),
}

impl TbankDataConnection {
    fn clients(&self) -> &TbankGrpcClients<TbankAuthInterceptor> {
        match self {
            Self::HistoricalDownload(clients) | Self::Live(clients) => clients,
        }
    }

    fn clients_mut(&mut self) -> &mut TbankGrpcClients<TbankAuthInterceptor> {
        match self {
            Self::HistoricalDownload(clients) | Self::Live(clients) => clients,
        }
    }

    fn is_live(&self) -> bool {
        matches!(self, Self::Live(_))
    }
}

const MAX_SUBSCRIPTIONS_PER_STREAM: usize = 300;
const MAX_PRE_ACK_MESSAGES: usize = 2_048;
type SharedInstrumentMetadata = Arc<RwLock<HashMap<String, MarketDataInstrumentMetadata>>>;
type SharedInstrumentStreamIds = Arc<RwLock<HashMap<String, String>>>;

struct ResolvedInstrumentCatalogue {
    definitions: Vec<InstrumentAny>,
    stream_ids: HashMap<String, String>,
    metadata: HashMap<String, MarketDataInstrumentMetadata>,
}

#[derive(Debug, Default)]
struct SessionPublicationFence {
    generation: AtomicU64,
    publication_gate: std::sync::Mutex<()>,
}

/// Cancellation for replaceable work; `session_tasks` retains its join ownership.
#[derive(Clone, Debug)]
struct TaskCancellation(watch::Sender<bool>);

struct SingularStreamTask {
    cancellation: TaskCancellation,
    task: TaskSlot<()>,
}

impl TaskCancellation {
    fn new() -> Self {
        Self(watch::channel(false).0)
    }

    fn cancel(&self) {
        self.0.send_replace(true);
    }

    #[cfg(test)]
    fn is_cancelled(&self) -> bool {
        *self.0.borrow()
    }

    async fn cancelled(&self) {
        let mut receiver = self.0.subscribe();
        loop {
            if *receiver.borrow() {
                return;
            }
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
}

fn spawn_task_in_generation<F>(
    spawner: &TaskSpawner,
    name: &'static str,
    cancellation: TaskCancellation,
    future: F,
) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let generation_cancellation = spawner.cancellation_token();
    spawner
        .spawn_named(name, async move {
            tokio::select! {
                biased;
                () = generation_cancellation.cancelled() => {},
                () = cancellation.cancelled() => {},
                () = future => {},
            }
        })
        .map(|_| ())
        .map_err(anyhow::Error::from)
}

fn spawn_task_in_scoped_generation<F>(
    spawner: &TaskSpawner,
    session_cancellation: TaskCancellation,
    name: &'static str,
    cancellation: TaskCancellation,
    future: F,
) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let snapshot_cancellation = spawner.cancellation_token();
    spawner
        .spawn_named(name, async move {
            tokio::select! {
                biased;
                () = session_cancellation.cancelled() => {},
                () = snapshot_cancellation.cancelled() => {},
                () = cancellation.cancelled() => {},
                () = future => {},
            }
        })
        .map(|_| ())
        .map_err(anyhow::Error::from)
}

fn spawn_snapshot_task<F>(
    spawner: &TaskSpawner,
    session_cancellation: TaskCancellation,
    name: &'static str,
    future: F,
) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let snapshot_cancellation = spawner.cancellation_token();
    spawner
        .spawn_named(name, async move {
            tokio::select! {
                biased;
                () = session_cancellation.cancelled() => {},
                () = snapshot_cancellation.cancelled() => {},
                () = future => {},
            }
        })
        .map(|_| ())
        .map_err(anyhow::Error::from)
}

type RetiredSnapshotGroup = (&'static str, TaskGroup);

struct SnapshotTaskReaper {
    sender: Option<mpsc::UnboundedSender<RetiredSnapshotGroup>>,
    task: TaskSlot<()>,
    failed: bool,
}

impl SnapshotTaskReaper {
    fn new(failures: Arc<Mutex<Vec<String>>>) -> anyhow::Result<Self> {
        let (sender, receiver) = mpsc::unbounded_channel();
        let mut task = TaskSlot::new();
        task.spawn(reap_retired_snapshot_groups(receiver, failures))
            .map_err(anyhow::Error::from)
            .context("failed to start T-Bank snapshot task reaper")?;
        Ok(Self {
            sender: Some(sender),
            task,
            failed: false,
        })
    }

    fn retire(
        &mut self,
        group: RetiredSnapshotGroup,
    ) -> std::result::Result<(), RetiredSnapshotGroup> {
        let result = match &self.sender {
            Some(sender) => sender.send(group).map_err(|error| error.0),
            None => Err(group),
        };
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn is_failed(&self) -> bool {
        self.failed
    }

    async fn finish(&mut self) -> Option<TaskJoinOutcome<()>> {
        self.sender.take();
        finish_task(
            &mut self.task,
            Duration::from_secs(5),
            Duration::from_secs(1),
        )
        .await
    }
}

async fn reap_retired_snapshot_groups(
    mut receiver: mpsc::UnboundedReceiver<RetiredSnapshotGroup>,
    failures: Arc<Mutex<Vec<String>>>,
) {
    let mut draining = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            outcome = draining.join_next(), if !draining.is_empty() => {
                if let Some(outcome) = outcome {
                    record_retired_snapshot_outcome(outcome, &failures);
                }
            }
            retired = receiver.recv() => match retired {
                Some((name, tasks)) => {
                    draining.spawn(async move {
                        let result = tasks
                            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
                            .await
                            .map_err(|error| error.to_string());
                        (name, result)
                    });
                }
                None => break,
            }
        }
    }

    while let Some(outcome) = draining.join_next().await {
        record_retired_snapshot_outcome(outcome, &failures);
    }
}

fn record_retired_snapshot_outcome(
    outcome: std::result::Result<
        (&'static str, std::result::Result<(), String>),
        tokio::task::JoinError,
    >,
    failures: &Mutex<Vec<String>>,
) {
    let failure = match outcome {
        Ok((_, Ok(()))) => return,
        Ok((name, Err(error))) => {
            format!("failed to finish a retired T-Bank {name} snapshot task group: {error}")
        }
        Err(error) => format!("retired T-Bank snapshot task drain failed: {error}"),
    };
    tracing::error!(%failure, "T-Bank snapshot task reaper failed");
    failures
        .lock()
        .expect("market-data task failures lock")
        .push(failure);
}

fn retire_snapshot_group_to_reaper(
    tasks: &mut TaskGroup,
    active: &mut bool,
    name: &'static str,
    reaper: Option<&mut SnapshotTaskReaper>,
    fallback: &mut Vec<RetiredSnapshotGroup>,
    failures: &Mutex<Vec<String>>,
) -> anyhow::Result<()> {
    if !*active {
        return Ok(());
    }
    let previous = std::mem::replace(tasks, TaskGroup::new());
    previous.begin_shutdown();
    let retired = (name, previous);
    match reaper {
        Some(reaper) => match reaper.retire(retired) {
            Ok(()) => {
                *active = false;
                return Ok(());
            }
            Err(retired) => fallback.push(retired),
        },
        None => fallback.push(retired),
    }

    failures
        .lock()
        .expect("market-data task failures lock")
        .push(format!(
            "T-Bank {name} snapshot task reaper was unavailable; retaining group for lifecycle drain"
        ));
    *active = false;
    Err(anyhow::anyhow!(
        "T-Bank {name} snapshot task reaper is unavailable; session drain is required"
    ))
}

fn spawn_singular_task<F>(
    spawner: &TaskSpawner,
    name: &'static str,
    cancellation: TaskCancellation,
    future: F,
) -> anyhow::Result<TaskSlot<()>>
where
    F: Future<Output = ()> + Send + 'static,
{
    let session_cancellation = spawner.cancellation_token();
    let mut task = TaskSlot::new();
    task.spawn(async move {
        tokio::select! {
            biased;
            () = session_cancellation.cancelled() => {},
            () = cancellation.cancelled() => {},
            () = future => {},
        }
    })
    .map_err(anyhow::Error::from)
    .map_err(|error| anyhow::anyhow!("failed to start {name}: {error}"))?;
    Ok(task)
}

fn drain_singular_task(
    spawner: &TaskSpawner,
    mut task: TaskSlot<()>,
    name: &'static str,
    incomplete_tasks: Arc<tokio::sync::Mutex<Vec<TaskSlot<()>>>>,
    failures: Arc<Mutex<Vec<String>>>,
) -> anyhow::Result<()> {
    spawner
        .spawn_named(name, async move {
            match finish_task(&mut task, Duration::from_secs(1), Duration::from_secs(2)).await {
                Some(TaskJoinOutcome::Completed(())) | Some(TaskJoinOutcome::Aborted) | None => {}
                Some(TaskJoinOutcome::Failed(error)) => {
                    tracing::error!(task = name, %error, "T-Bank stream task failed during drain");
                    failures
                        .lock()
                        .expect("market-data task failures lock")
                        .push(format!("{name}: {error}"));
                }
                Some(TaskJoinOutcome::Incomplete) => {
                    tracing::error!(task = name, "T-Bank stream task exceeded its bounded drain");
                    incomplete_tasks.lock().await.push(task);
                }
            }
        })
        .map(|_| ())
        .map_err(anyhow::Error::from)
}

fn panic_payload_message(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

impl SessionPublicationFence {
    fn advance(&self) -> u64 {
        let _gate = self
            .publication_gate
            .lock()
            .expect("market-data session publication lock");
        self.generation
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1)
    }

    fn current(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn if_current(&self, generation: u64, publish: impl FnOnce()) -> bool {
        let _gate = self
            .publication_gate
            .lock()
            .expect("market-data session publication lock");
        if self.generation.load(Ordering::Acquire) != generation {
            return false;
        }
        publish();
        true
    }

    fn try_if_current(
        &self,
        generation: u64,
        publish: impl FnOnce() -> Result<()>,
    ) -> Result<bool> {
        let _gate = self
            .publication_gate
            .lock()
            .expect("market-data session publication lock");
        if self.generation.load(Ordering::Acquire) != generation {
            return Ok(false);
        }
        publish()?;
        Ok(true)
    }
}

/// The continuity cursor belongs to the stable Nautilus subscription, not to a broker route.
/// Broker instrument UIDs can change after catalogue refresh while `BarType` retains the
/// InstrumentId that owns the subscription.
#[derive(Default, Debug)]
struct BarWatermark {
    confirmed: Option<i128>,
    // Pin the first unchecked minute across failed requests and worker replacement.
    checking_from: Option<i128>,
}

impl BarWatermark {
    fn confirm(&mut self, through: i128) {
        self.confirmed = Some(self.confirmed.unwrap_or(through).max(through));
        if self.checking_from.is_some_and(|from| from <= through) {
            self.checking_from = None;
        }
    }

    fn requires_recovery(&self, stamp: i128) -> bool {
        self.checking_from.is_some()
            || self
                .confirmed
                .is_some_and(|through| stamp > through.saturating_add(ONE_MINUTE_NANOS))
    }
}

type SharedBarWatermarks = Arc<Mutex<HashMap<BarType, BarWatermark>>>;

fn snapshot_bar_watermarks(watermarks: &SharedBarWatermarks) -> HashMap<BarType, i128> {
    watermarks
        .lock()
        .expect("market-data watermark lock")
        .iter()
        .filter_map(|(ty, state)| state.confirmed.map(|ts| (*ty, ts)))
        .collect()
}

fn record_bar_watermark(watermarks: &SharedBarWatermarks, bar_type: BarType, ts_event: i128) {
    watermarks
        .lock()
        .expect("market-data watermark lock")
        .entry(bar_type)
        .or_default()
        .confirm(ts_event);
}

fn commit_live_bar(
    bar_watermarks: &SharedBarWatermarks,
    continuity: &mut HashMap<String, BarContinuityTracker>,
    instrument_uid: &str,
    bar_type: BarType,
    ts_event: i128,
) {
    continuity
        .entry(instrument_uid.to_string())
        .or_default()
        .record_live_bar(ts_event);
    record_bar_watermark(bar_watermarks, bar_type, ts_event);
}

#[derive(Debug, Default)]
struct MarketDataStreamHealthState {
    /// Every task/readiness key owned by the current subscription snapshot.
    current_task_keys: HashSet<String>,
    /// Keys whose lifecycle contributes to client operational health.
    expected_groups: HashSet<String>,
    non_operational_groups: HashSet<String>,
}

#[derive(Debug, Default)]
struct MarketDataStreamHealth {
    state: std::sync::Mutex<MarketDataStreamHealthState>,
    event_sender: std::sync::Mutex<Option<EventSender<DataEvent>>>,
}

impl MarketDataStreamHealth {
    fn bind_event_sender(&self, sender: EventSender<DataEvent>) {
        *self
            .event_sender
            .lock()
            .expect("market-data event sender lock") = Some(sender);
    }

    fn publish_event(&self, event: TbankMarketDataEvent) {
        let sender = self
            .event_sender
            .lock()
            .expect("market-data event sender lock")
            .clone();
        let Some(sender) = sender else {
            tracing::debug!(event = ?event, "T-Bank lifecycle event sender is not bound");
            return;
        };
        if let Err(error) = sender.send(event.into_data_event()) {
            tracing::error!(%error, "failed to publish T-Bank lifecycle event");
        }
    }

    fn register(&self, task_key: &str) {
        let mut state = self.state.lock().expect("market-data lifecycle lock");
        Self::register_task_key(&mut state, task_key);
    }

    fn register_task_key(state: &mut MarketDataStreamHealthState, task_key: &str) {
        state.current_task_keys.insert(task_key.to_string());
        state.expected_groups.insert(task_key.to_string());
        state.non_operational_groups.insert(task_key.to_string());
    }

    fn register_current(&self, task_key: &str) {
        self.state
            .lock()
            .expect("market-data lifecycle lock")
            .current_task_keys
            .insert(task_key.to_string());
    }

    fn mark_reconnecting(&self, task_key: &str) {
        self.mark_non_operational(task_key);
    }

    fn mark_terminal(&self, task_key: &str) {
        self.mark_non_operational(task_key);
    }

    fn mark_non_operational(&self, task_key: &str) {
        let mut state = self.state.lock().expect("market-data lifecycle lock");
        if !state.expected_groups.contains(task_key) {
            return;
        }
        state.non_operational_groups.insert(task_key.to_string());
    }

    fn mark_operational(&self, task_key: &str) {
        let mut state = self.state.lock().expect("market-data lifecycle lock");
        if !state.expected_groups.contains(task_key) {
            return;
        }
        state.non_operational_groups.remove(task_key);
    }

    fn retire_task_key(&self, task_key: &str, reason: &str) {
        let mut state = self.state.lock().expect("market-data lifecycle lock");
        self.retire_task_key_locked(&mut state, task_key, None, reason);
    }

    fn retire_task_key_locked(
        &self,
        state: &mut MarketDataStreamHealthState,
        task_key: &str,
        stage: Option<&str>,
        reason: &str,
    ) -> bool {
        if !state.expected_groups.contains(task_key) {
            return false;
        }

        let readiness_ids = Self::readiness_ids_for_task_key_locked(state, task_key);
        if let Some(stage) = stage {
            trace_market_data_stream_event(
                self,
                MarketDataStreamEventInput {
                    stage,
                    task_key,
                    stream_kind: stream_kind_from_task_key(task_key),
                    instrument_count: 0,
                    status: None,
                    reason: reason.to_string(),
                    delay_ms: None,
                    attempt: 0,
                },
                readiness_ids.clone(),
            );
        }
        trace_market_data_stream_event(
            self,
            MarketDataStreamEventInput {
                stage: "stream_snapshot_replaced",
                task_key,
                stream_kind: stream_kind_from_task_key(task_key),
                instrument_count: 0,
                status: None,
                reason: reason.to_string(),
                delay_ms: None,
                attempt: 0,
            },
            readiness_ids,
        );
        state.current_task_keys.remove(task_key);
        state.expected_groups.remove(task_key);
        state.non_operational_groups.remove(task_key);
        true
    }

    fn retire_prefix(&self, prefix: &str, stage: Option<&str>, reason: &str) {
        let mut state = self.state.lock().expect("market-data lifecycle lock");
        let task_keys = state
            .expected_groups
            .iter()
            .filter(|task_key| task_key.starts_with(prefix))
            .cloned()
            .collect::<Vec<_>>();
        for task_key in task_keys {
            self.retire_task_key_locked(&mut state, &task_key, stage, reason);
        }
        state
            .current_task_keys
            .retain(|task_key| !task_key.starts_with(prefix));
    }

    fn replace_expected<'a>(&self, prefix: &str, task_keys: impl IntoIterator<Item = &'a str>) {
        let task_keys = task_keys
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>();
        let mut state = self.state.lock().expect("market-data lifecycle lock");
        let old_task_keys = state
            .expected_groups
            .iter()
            .filter(|task_key| task_key.starts_with(prefix))
            .cloned()
            .collect::<Vec<_>>();
        for old_task_key in old_task_keys {
            self.retire_task_key_locked(
                &mut state,
                &old_task_key,
                None,
                "stream subscription snapshot was replaced",
            );
        }
        state
            .current_task_keys
            .retain(|task_key| !task_key.starts_with(prefix));
        for task_key in task_keys {
            Self::register_task_key(&mut state, &task_key);
        }
    }

    #[cfg(test)]
    fn advance_bar_generation(&self, generation: u64) {
        self.advance_bar_generation_with_stage(
            generation,
            None,
            "bar stream snapshot was replaced",
        );
    }

    fn advance_bar_generation_with_stage(
        &self,
        generation: u64,
        stage: Option<&str>,
        reason: &str,
    ) {
        let reason = format!("{reason} (bar generation {generation})");
        self.retire_prefix("bars:", stage, &reason);
    }

    fn retire_all(&self, stage: &str, reason: &str) {
        let mut state = self.state.lock().expect("market-data lifecycle lock");
        let task_keys = state.expected_groups.iter().cloned().collect::<Vec<_>>();
        for task_key in task_keys {
            self.retire_task_key_locked(&mut state, &task_key, Some(stage), reason);
        }
        state.current_task_keys.clear();
        state.expected_groups.clear();
        state.non_operational_groups.clear();
    }

    /// Registers and starts an isolated child while holding the same lifecycle lock that checks
    /// the parent lease. Snapshot replacement therefore cannot remove the parent between the
    /// ownership check, child registration, and `spawn`.
    fn spawn_child_if_current<F>(
        &self,
        parent_task_key: &str,
        child_task_key: &str,
        spawner: &TaskSpawner,
        spawn: F,
    ) -> anyhow::Result<bool>
    where
        F: FnOnce(&TaskSpawner) -> anyhow::Result<()>,
    {
        let mut state = self.state.lock().expect("market-data lifecycle lock");
        if !task_key_is_current(&state, parent_task_key) {
            return Ok(false);
        }
        Self::register_task_key(&mut state, child_task_key);
        if !task_key_is_current(&state, parent_task_key) {
            state.current_task_keys.remove(child_task_key);
            state.expected_groups.remove(child_task_key);
            state.non_operational_groups.remove(child_task_key);
            return Ok(false);
        }
        if let Err(error) = spawn(spawner) {
            state.current_task_keys.remove(child_task_key);
            state.expected_groups.remove(child_task_key);
            state.non_operational_groups.remove(child_task_key);
            return Err(error);
        }
        Ok(true)
    }

    #[cfg(test)]
    fn expected_task_keys(&self) -> Vec<String> {
        let state = self.state.lock().expect("market-data lifecycle lock");
        let mut task_keys = state.expected_groups.iter().cloned().collect::<Vec<_>>();
        task_keys.sort();
        task_keys
    }

    fn is_current_task_key(&self, task_key: &str) -> bool {
        let state = self.state.lock().expect("market-data lifecycle lock");
        task_key_is_current(&state, task_key)
    }

    fn with_current_task_key(&self, task_key: &str, operation: impl FnOnce()) -> bool {
        let state = self.state.lock().expect("market-data lifecycle lock");
        if task_key_is_current(&state, task_key) {
            operation();
            true
        } else {
            false
        }
    }

    fn with_current_task_key_and_readiness(
        &self,
        task_key: &str,
        operation: impl FnOnce(Vec<String>),
    ) -> bool {
        let state = self.state.lock().expect("market-data lifecycle lock");
        if !task_key_is_current(&state, task_key) {
            return false;
        }
        operation(Self::readiness_ids_for_task_key_locked(&state, task_key));
        true
    }

    fn readiness_ids_for_task_key_locked(
        state: &MarketDataStreamHealthState,
        task_key: &str,
    ) -> Vec<String> {
        let prefix = format!("{task_key}:instrument:");
        let mut readiness_ids = state
            .current_task_keys
            .iter()
            .filter(|key| key.starts_with(&prefix))
            .map(|key| logical_readiness_id(key))
            .collect::<Vec<_>>();
        if task_key.contains(":poll:") {
            readiness_ids.push(logical_readiness_id(task_key));
        }
        readiness_ids.sort();
        readiness_ids.dedup();
        readiness_ids
    }

    /// Runs publication and its cursor commit while holding the lifecycle ownership lock.
    ///
    /// A snapshot replacement must not be able to observe a published event before its
    /// continuity cursor is committed. The commit is therefore invoked only after publication
    /// succeeds and before the current task key can be replaced.
    fn with_current_task_key_after_publish<P, C>(
        &self,
        task_key: &str,
        publish: P,
        commit: C,
    ) -> anyhow::Result<bool>
    where
        P: FnOnce() -> anyhow::Result<()>,
        C: FnOnce(),
    {
        let mut publication_error = None;
        let published = self.with_current_task_key(task_key, || match publish() {
            Ok(()) => commit(),
            Err(error) => publication_error = Some(error),
        });
        if let Some(error) = publication_error {
            Err(error)
        } else {
            Ok(published)
        }
    }

    fn is_operational(&self) -> bool {
        self.state
            .lock()
            .expect("market-data lifecycle lock")
            .non_operational_groups
            .is_empty()
    }
}

fn task_key_is_current(state: &MarketDataStreamHealthState, task_key: &str) -> bool {
    state.current_task_keys.contains(task_key)
}

fn instrument_metadata_snapshot(
    metadata: &SharedInstrumentMetadata,
) -> HashMap<String, MarketDataInstrumentMetadata> {
    metadata.read().expect("market-data metadata lock").clone()
}

fn merge_resolved_instrument_stream_ids(
    stream_ids: &SharedInstrumentStreamIds,
    refreshed_stream_ids: HashMap<String, String>,
) {
    stream_ids
        .write()
        .expect("market-data stream IDs lock")
        .extend(refreshed_stream_ids);
}

fn bar_watermarks_for_streams(
    subscriptions: &[(String, BarType)],
    watermarks: &HashMap<BarType, i128>,
) -> HashMap<BarType, i128> {
    subscriptions
        .iter()
        .filter_map(|(_, bar_type)| {
            watermarks
                .get(bar_type)
                .copied()
                .map(|watermark| (*bar_type, watermark))
        })
        .collect()
}

type BarStreamSubscriptions = Vec<(String, BarType)>;

fn partition_bar_stream_subscriptions(
    subscriptions: Vec<(String, BarType)>,
    periodic_instrument_ids: &HashSet<String>,
) -> (BarStreamSubscriptions, BarStreamSubscriptions) {
    subscriptions
        .into_iter()
        .partition(|(stream_id, _)| periodic_instrument_ids.contains(stream_id))
}

fn should_restore_market_data_streams(
    replacing_clients: bool,
    subscriptions_on_reconnect: bool,
) -> bool {
    !replacing_clients || subscriptions_on_reconnect
}

fn quote_subscription_groups(
    subscriptions: &[(String, InstrumentId)],
) -> Vec<(Vec<String>, HashMap<String, InstrumentId>)> {
    let mut entries = subscriptions.to_vec();
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    entries
        .chunks(MAX_SUBSCRIPTIONS_PER_STREAM)
        .map(|chunk| {
            let stream_ids = chunk
                .iter()
                .map(|(stream_id, _)| stream_id.clone())
                .collect::<Vec<_>>();
            let instrument_ids = chunk
                .iter()
                .map(|(stream_id, instrument_id)| (stream_id.clone(), *instrument_id))
                .collect();
            (stream_ids, instrument_ids)
        })
        .collect()
}

fn required_data_event_sender(cached_sender: Option<DataEventSender>) -> Result<DataEventSender> {
    try_get_data_event_sender()
        .or(cached_sender)
        .ok_or_else(|| {
            TbankAdapterError::DataEventPublicationFailed(
                "Nautilus data-event sender is not initialized".to_string(),
            )
        })
}

fn publish_instrument_definitions(
    instruments: impl IntoIterator<Item = InstrumentAny>,
    sender: &DataEventSender,
) -> Result<()> {
    for instrument in instruments {
        sender
            .send(DataEvent::Data(nautilus_model::data::Data::from(
                instrument,
            )))
            .map_err(|error| TbankAdapterError::DataEventPublicationFailed(error.to_string()))?;
    }
    Ok(())
}

fn commit_refreshed_instrument_catalogue(
    lifecycle: &SessionPublicationFence,
    generation: u64,
    sender: &DataEventSender,
    catalogue: ResolvedInstrumentCatalogue,
    resolved_stream_ids: &SharedInstrumentStreamIds,
    instrument_metadata: &SharedInstrumentMetadata,
) -> Result<bool> {
    lifecycle.try_if_current(generation, || {
        // The node must receive definitions before routes or decoder metadata expose them.
        publish_instrument_definitions(catalogue.definitions, sender)?;
        merge_resolved_instrument_stream_ids(resolved_stream_ids, catalogue.stream_ids);
        instrument_metadata
            .write()
            .expect("market-data metadata lock")
            .extend(catalogue.metadata);
        Ok(())
    })
}

struct InstrumentCatalogueRefreshContext<'a> {
    session: Option<&'a crate::grpc::TbankSession>,
    config: &'a TbankDataClientConfig,
    configured_stream_ids: &'a HashMap<String, String>,
    credentials: Arc<SecretString>,
    resolved_stream_ids: &'a SharedInstrumentStreamIds,
    instrument_metadata: &'a SharedInstrumentMetadata,
    sender: &'a DataEventSender,
    lifecycle: &'a SessionPublicationFence,
    generation: u64,
}

async fn refresh_published_instrument_catalogue(
    context: InstrumentCatalogueRefreshContext<'_>,
) -> Result<bool> {
    let InstrumentCatalogueRefreshContext {
        session,
        config,
        configured_stream_ids,
        credentials,
        resolved_stream_ids,
        instrument_metadata,
        sender,
        lifecycle,
        generation,
    } = context;
    let catalogue =
        load_resolved_instrument_catalogue(config, configured_stream_ids, credentials, session)
            .await?;

    // Successful refreshes merge so a transient miss cannot remove an active route.
    commit_refreshed_instrument_catalogue(
        lifecycle,
        generation,
        sender,
        catalogue,
        resolved_stream_ids,
        instrument_metadata,
    )
}

fn catalogue_from_instruments(
    instruments: &[InstrumentAny],
    configured_stream_ids: &HashMap<String, String>,
) -> Result<ResolvedInstrumentCatalogue> {
    let mut stream_ids = configured_stream_ids.clone();
    let mut metadata = HashMap::new();
    for definition in instruments {
        let instrument = TbankInstrumentMetadata::from_instrument(definition)
            .filter(|metadata| metadata.is_supported())
            .ok_or_else(|| {
                TbankAdapterError::ConfigError("instrument lacks supported T-Bank metadata".into())
            })?;
        stream_ids.insert(
            instrument.instrument_id.clone(),
            instrument.instrument_uid.clone(),
        );
        let resolved = MarketDataInstrumentMetadata {
            lot_size: instrument.lot,
            price_precision: u8::try_from(instrument.price_precision).map_err(|_| {
                TbankAdapterError::ConfigError("invalid initialized price precision".into())
            })?,
            preserve_instrument_id: false,
        };
        metadata.insert(instrument.instrument_id, resolved);
        metadata.insert(instrument.instrument_uid, resolved);
    }
    Ok(ResolvedInstrumentCatalogue {
        definitions: instruments.to_vec(),
        stream_ids,
        metadata,
    })
}

async fn catalogue_from_initialized_instruments(
    instruments: &[InstrumentAny],
    config: &TbankDataClientConfig,
    credentials: Arc<SecretString>,
    session: Option<&crate::grpc::TbankSession>,
) -> Result<ResolvedInstrumentCatalogue> {
    let mut catalogue = catalogue_from_instruments(instruments, &config.instrument_stream_ids)?;
    let configured_cets_stream_ids = config
        .instrument_stream_ids
        .iter()
        .filter(|(id, _)| id.ends_with("_CETS.MOEX"))
        .map(|(id, uid)| (id.clone(), uid.clone()))
        .collect::<HashMap<_, _>>();
    if configured_cets_stream_ids.is_empty() {
        return Ok(catalogue);
    }

    // CETS has no Nautilus instrument definition, so resolve only its provider context while
    // keeping the caller-supplied instrument catalogue intact.
    let mut provider_config = config.clone();
    provider_config.instrument_stream_ids = configured_cets_stream_ids.clone();
    let mut provider = TbankInstrumentProvider::new_with_credentials(provider_config, credentials);
    if let Some(session) = session {
        provider = provider.with_session(session.clone())?;
    }
    provider
        .load_configured_cets_metadata_current()
        .await
        .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?;
    extend_catalogue_with_provider_metadata(
        &mut catalogue,
        &configured_cets_stream_ids,
        &config.indicative_instruments,
        provider.market_data_metadata(),
    )?;
    Ok(catalogue)
}

fn extend_catalogue_with_provider_metadata<'a>(
    catalogue: &mut ResolvedInstrumentCatalogue,
    configured_stream_ids: &HashMap<String, String>,
    indicative_instruments: &HashMap<String, TbankIndicativeInstrumentConfig>,
    provider_metadata: impl IntoIterator<
        Item = &'a crate::instruments::TbankMarketDataInstrumentMetadata,
    >,
) -> Result<()> {
    let (stream_ids, metadata) = resolve_instrument_metadata(
        configured_stream_ids,
        indicative_instruments,
        provider_metadata,
    )?;
    catalogue.stream_ids.extend(stream_ids);
    catalogue.metadata.extend(metadata);
    Ok(())
}

async fn load_resolved_instrument_catalogue(
    config: &TbankDataClientConfig,
    configured_stream_ids: &HashMap<String, String>,
    credentials: Arc<SecretString>,
    session: Option<&crate::grpc::TbankSession>,
) -> Result<ResolvedInstrumentCatalogue> {
    // Keep provider selection tied to the immutable user configuration. Runtime stream routing
    // may contain auto-discovered shares after connect, but must never widen futures enrichment.
    let mut provider_config = config.clone();
    provider_config.instrument_stream_ids = configured_stream_ids.clone();
    let mut provider = TbankInstrumentProvider::new_with_credentials(provider_config, credentials);
    if let Some(session) = session {
        provider = provider.with_session(session.clone())?;
    }
    provider
        .load_all_current(None)
        .await
        .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?;
    provider.ensure_configured_futures_resolved(configured_stream_ids)?;
    let (resolved_stream_ids, resolved_metadata) = resolve_instrument_metadata(
        configured_stream_ids,
        &config.indicative_instruments,
        provider.market_data_metadata(),
    )?;
    Ok(ResolvedInstrumentCatalogue {
        definitions: provider.store().list_all().into_iter().cloned().collect(),
        stream_ids: resolved_stream_ids,
        metadata: resolved_metadata,
    })
}

fn resolve_instrument_metadata<'a>(
    configured_stream_ids: &HashMap<String, String>,
    indicative_instruments: &HashMap<String, TbankIndicativeInstrumentConfig>,
    provider_metadata: impl IntoIterator<
        Item = &'a crate::instruments::TbankMarketDataInstrumentMetadata,
    >,
) -> Result<(
    HashMap<String, String>,
    HashMap<String, MarketDataInstrumentMetadata>,
)> {
    let mut resolved_stream_ids = configured_stream_ids.clone();
    let mut instrument_metadata = HashMap::new();
    for metadata in provider_metadata {
        if let Some(configured_uid) = configured_stream_ids.get(&metadata.instrument_id)
            && configured_uid != &metadata.instrument_uid
        {
            return Err(TbankAdapterError::ConfigError(format!(
                "configured stream ID {configured_uid} does not match provider UID {} for {}",
                metadata.instrument_uid, metadata.instrument_id
            )));
        }
        resolved_stream_ids.insert(
            metadata.instrument_id.clone(),
            metadata.instrument_uid.clone(),
        );
        let resolved_metadata = MarketDataInstrumentMetadata {
            lot_size: metadata.lot_size,
            price_precision: metadata.price_precision,
            preserve_instrument_id: indicative_instruments.contains_key(&metadata.instrument_id),
        };
        instrument_metadata.insert(metadata.instrument_id.clone(), resolved_metadata);
        instrument_metadata.insert(metadata.instrument_uid.clone(), resolved_metadata);
    }
    Ok((resolved_stream_ids, instrument_metadata))
}

/// Nautilus market-data client backed by T-Bank gRPC streams.
pub struct TbankDataClient {
    session: Option<crate::grpc::TbankSession>,
    initialized_instruments: Option<Vec<InstrumentAny>>,
    client_id: ClientId,
    config: TbankDataClientConfig,
    credential_source: TbankCredentialSource,
    active_credentials: Option<Arc<SecretString>>,
    /// Captured from the Nautilus runner so session tasks can publish off-thread.
    data_event_sender: Option<DataEventSender>,
    /// The runtime map includes canonical broker UIDs discovered by the catalogue refresh.
    resolved_instrument_stream_ids: SharedInstrumentStreamIds,
    subscriptions: TbankSubscriptionRegistry,
    cache: Option<CacheView>,
    instrument_metadata: SharedInstrumentMetadata,
    instrument_subscriptions: Vec<(Venue, TypedHandler<InstrumentAny>)>,
    connection: Option<TbankDataConnection>,
    /// Owns every data worker in the current connection generation. Drop closes admission and
    /// requests abort; `disconnect_async` is required to observe bounded completion.
    session_tasks: TaskGroup,
    /// Singular workers use TaskSlot; their bounded drain futures belong to the session group.
    stream_tasks: HashMap<String, SingularStreamTask>,
    /// Current multi-worker subscription snapshots.
    bar_snapshot_tasks: TaskGroup,
    quote_snapshot_tasks: TaskGroup,
    /// Reaps replaced snapshot groups continuously during the session.
    snapshot_task_reaper: Option<SnapshotTaskReaper>,
    /// Preserves groups if the reaper unexpectedly stops before accepting them.
    retired_snapshot_tasks: Vec<RetiredSnapshotGroup>,
    bar_snapshot_active: bool,
    quote_snapshot_active: bool,
    session_cancellation: TaskCancellation,
    /// Retains TaskSlots whose bounded drain needs a later retry.
    incomplete_stream_tasks: Arc<tokio::sync::Mutex<Vec<TaskSlot<()>>>>,
    stream_task_failures: Arc<Mutex<Vec<String>>>,
    instrument_refresh_task: Option<TaskCancellation>,
    session_publication: Arc<SessionPublicationFence>,
    message_sequence: Arc<AtomicU64>,
    /// Desired Nautilus subscriptions. Broker stream IDs are derived only while building a
    /// concrete stream request, because catalogue discovery can change them between sessions.
    bar_subscriptions: HashMap<InstrumentId, nautilus_model::data::BarType>,
    /// Instrument-scoped readiness keys for the currently scheduled bar snapshot.
    scheduled_bar_continuity_keys: HashMap<String, String>,
    quote_subscriptions: HashSet<InstrumentId>,
    trade_subscriptions: HashSet<InstrumentId>,
    order_book_depth_subscriptions: HashMap<InstrumentId, i32>,
    custom_book_subscriptions: HashSet<TbankBookSubscription>,
    historical_request_limiter: HistoricalRequestLimiter,
    stream_health: Arc<MarketDataStreamHealth>,
    /// Watermarks belong to the client lifecycle, not to one replaceable stream supervisor.
    bar_watermarks: SharedBarWatermarks,
    /// Monotonic ownership generations for logical non-bar stream tasks.
    stream_task_generations: HashMap<String, u64>,
    /// Maps a logical non-bar stream to the currently owned generation-qualified task key.
    active_stream_task_keys: HashMap<String, String>,
    bar_stream_generation: u64,
}

impl TbankDataClient {
    /// Uses a session whose lifetime is managed by the embedding application.
    pub fn with_session(mut self, session: crate::grpc::TbankSession) -> Result<Self> {
        self.bind_session(session)?;
        Ok(self)
    }

    /// Binds the runtime transport before connecting, without recreating the client.
    pub fn bind_session(&mut self, session: crate::grpc::TbankSession) -> Result<()> {
        if self.connection.is_some() {
            return Err(TbankAdapterError::ConfigError(
                "bind the session before connecting the client".into(),
            ));
        }
        session.validate_settings(self.config.environment, &self.config.endpoint_uri()?)?;
        self.credential_source.bind_session(&session)?;
        self.session = Some(session);
        Ok(())
    }

    /// Initializes canonical instrument definitions before connecting, without broker discovery.
    pub fn initialize_instruments(&mut self, instruments: Vec<InstrumentAny>) -> Result<()> {
        if self.connection.is_some() {
            return Err(TbankAdapterError::ConfigError(
                "initialize instruments before connecting".into(),
            ));
        }
        catalogue_from_instruments(&instruments, &self.config.instrument_stream_ids)?;
        self.initialized_instruments = Some(instruments);
        Ok(())
    }

    /// Creates a new instance.
    pub fn new(mut config: TbankDataClientConfig) -> Self {
        register_tbank_market_data_custom_data();
        crate::market_data::snapshot::register_tbank_book_custom_data();
        let credential_source = TbankCredentialSource::take_from_config(&mut config.token);
        let resolved_instrument_stream_ids =
            Arc::new(RwLock::new(config.instrument_stream_ids.clone()));
        let historical_request_limiter =
            HistoricalRequestLimiter::new(config.historical_candle_request_delay);
        Self {
            session: None,
            initialized_instruments: None,
            client_id: *TBANK_CLIENT_ID,
            config,
            credential_source,
            active_credentials: None,
            data_event_sender: try_get_data_event_sender(),
            resolved_instrument_stream_ids,
            subscriptions: TbankSubscriptionRegistry::default(),
            cache: None,
            instrument_metadata: Arc::new(RwLock::new(HashMap::new())),
            instrument_subscriptions: Vec::new(),
            connection: None,
            session_tasks: TaskGroup::new(),
            stream_tasks: HashMap::new(),
            bar_snapshot_tasks: TaskGroup::new(),
            quote_snapshot_tasks: TaskGroup::new(),
            snapshot_task_reaper: None,
            retired_snapshot_tasks: Vec::new(),
            bar_snapshot_active: false,
            quote_snapshot_active: false,
            session_cancellation: TaskCancellation::new(),
            incomplete_stream_tasks: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            stream_task_failures: Arc::new(Mutex::new(Vec::new())),
            instrument_refresh_task: None,
            session_publication: Arc::new(SessionPublicationFence::default()),
            message_sequence: Arc::new(AtomicU64::new(0)),
            bar_subscriptions: HashMap::new(),
            scheduled_bar_continuity_keys: HashMap::new(),
            quote_subscriptions: HashSet::new(),
            trade_subscriptions: HashSet::new(),
            order_book_depth_subscriptions: HashMap::new(),
            custom_book_subscriptions: HashSet::new(),
            historical_request_limiter,
            stream_health: Arc::new(MarketDataStreamHealth::default()),
            bar_watermarks: Arc::new(std::sync::Mutex::new(HashMap::new())),
            stream_task_generations: HashMap::new(),
            active_stream_task_keys: HashMap::new(),
            bar_stream_generation: 0,
        }
    }

    /// Sets the Nautilus client ID and returns the updated client.
    #[must_use]
    pub fn with_client_id(mut self, client_id: ClientId) -> Self {
        self.client_id = client_id;
        self
    }

    pub(crate) fn with_cache(mut self, cache: CacheView) -> Self {
        self.cache = Some(cache);
        self
    }

    fn spawn_session_task<F>(
        &self,
        spawner: &TaskSpawner,
        name: &'static str,
        cancellation: TaskCancellation,
        future: F,
    ) -> anyhow::Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        spawn_task_in_generation(spawner, name, cancellation, future)
    }

    async fn prepare_session_generation(&mut self) -> anyhow::Result<()> {
        if self.has_live_connection() {
            self.begin_background_shutdown("replacing T-Bank market-data session", false);
        } else if self.connection.is_some() {
            // Historical downloads own only the unary gRPC channel and have no session tasks
            // or subscriptions to shut down before the live session is initialized.
            self.connection = None;
        }
        if !self.session_tasks.is_open() {
            self.finish_session_tasks().await?;
            self.session_tasks.start_generation().map_err(|error| {
                anyhow::anyhow!("failed to open T-Bank data session generation: {error}")
            })?;
            self.bar_snapshot_tasks
                .start_generation()
                .map_err(|error| {
                    anyhow::anyhow!("failed to open T-Bank bar snapshot generation: {error}")
                })?;
            self.quote_snapshot_tasks
                .start_generation()
                .map_err(|error| {
                    anyhow::anyhow!("failed to open T-Bank quote snapshot generation: {error}")
                })?;
            self.bar_snapshot_active = false;
            self.quote_snapshot_active = false;
            self.session_cancellation = TaskCancellation::new();
        }
        Ok(())
    }

    fn start_snapshot_task_reaper(&mut self) -> anyhow::Result<()> {
        if self.snapshot_task_reaper.is_none() {
            self.snapshot_task_reaper = Some(SnapshotTaskReaper::new(Arc::clone(
                &self.stream_task_failures,
            ))?);
        }
        Ok(())
    }

    async fn finish_session_tasks(&mut self) -> anyhow::Result<()> {
        let (session, bars, quotes) = tokio::join!(
            self.session_tasks
                .finish_shutdown(Duration::from_secs(5), Duration::from_secs(1)),
            self.bar_snapshot_tasks
                .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2)),
            self.quote_snapshot_tasks
                .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2)),
        );
        let mut errors = Vec::new();
        if let Err(error) = session {
            errors.push(format!(
                "failed to finish T-Bank data session tasks: {error}"
            ));
        }
        if let Err(error) = bars {
            errors.push(format!(
                "failed to finish T-Bank bar snapshot tasks: {error}"
            ));
        }
        if let Err(error) = quotes {
            errors.push(format!(
                "failed to finish T-Bank quote snapshot tasks: {error}"
            ));
        }

        let retired = join_all(self.retired_snapshot_tasks.iter().map(
            |(name, tasks)| async move {
                (
                    *name,
                    tasks
                        .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
                        .await,
                )
            },
        ))
        .await;
        for (name, result) in retired {
            if let Err(error) = result {
                errors.push(format!(
                    "failed to finish a retired T-Bank {name} snapshot task group: {error}"
                ));
            }
        }
        self.retired_snapshot_tasks
            .retain(|(_, tasks)| !tasks.is_empty());

        let mut clear_snapshot_task_reaper = false;
        if let Some(reaper) = &mut self.snapshot_task_reaper {
            match reaper.finish().await {
                Some(TaskJoinOutcome::Completed(())) | None => {
                    clear_snapshot_task_reaper = true;
                }
                Some(TaskJoinOutcome::Aborted) => {
                    errors.push("T-Bank snapshot task reaper was aborted during drain".to_string());
                    clear_snapshot_task_reaper = true;
                }
                Some(TaskJoinOutcome::Failed(error)) => {
                    errors.push(format!("T-Bank snapshot task reaper failed: {error}"));
                    clear_snapshot_task_reaper = true;
                }
                Some(TaskJoinOutcome::Incomplete) => {
                    errors.push(
                        "T-Bank snapshot task reaper remains owned after bounded drain".to_string(),
                    );
                }
            }
        }
        if clear_snapshot_task_reaper {
            self.snapshot_task_reaper = None;
        }

        let mut incomplete = {
            let mut tasks = self.incomplete_stream_tasks.lock().await;
            std::mem::take(&mut *tasks)
        };
        let outcomes = join_all(
            incomplete
                .iter_mut()
                .map(|task| finish_task(task, Duration::from_secs(1), Duration::from_secs(2))),
        )
        .await;
        let mut still_incomplete = Vec::new();
        for (task, outcome) in incomplete.into_iter().zip(outcomes) {
            match outcome {
                Some(TaskJoinOutcome::Completed(())) | Some(TaskJoinOutcome::Aborted) | None => {}
                Some(TaskJoinOutcome::Failed(error)) => {
                    errors.push(format!(
                        "T-Bank singular stream task failed during retry drain: {error}"
                    ));
                }
                Some(TaskJoinOutcome::Incomplete) => still_incomplete.push(task),
            }
        }
        let incomplete_count = still_incomplete.len();
        self.incomplete_stream_tasks
            .lock()
            .await
            .extend(still_incomplete);
        errors.extend(std::mem::take(
            &mut *self
                .stream_task_failures
                .lock()
                .expect("market-data task failures lock"),
        ));
        if incomplete_count > 0 {
            errors.push(format!(
                "{incomplete_count} T-Bank singular stream task(s) remain owned after bounded drain"
            ));
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!(errors.join("; ")))
        }
    }

    fn begin_background_shutdown(&mut self, reason: &str, terminal: bool) {
        self.session_publication.advance();
        self.session_cancellation.cancel();
        self.stop_market_data_streams(reason, terminal);
        if let Some(task) = self.instrument_refresh_task.take() {
            task.cancel();
        }
        self.bar_snapshot_tasks.begin_shutdown();
        self.quote_snapshot_tasks.begin_shutdown();
        self.bar_snapshot_active = false;
        self.quote_snapshot_active = false;
        self.session_tasks.begin_shutdown();
        self.unsubscribe_instrument_updates();
        self.connection = None;
        *self
            .resolved_instrument_stream_ids
            .write()
            .expect("market-data stream IDs lock") = self.config.instrument_stream_ids.clone();
    }

    fn subscribe_instrument_updates(&mut self) {
        if !self.instrument_subscriptions.is_empty() {
            return;
        }

        let configured_indicatives = Arc::new(
            self.config
                .indicative_instruments
                .keys()
                .cloned()
                .collect::<HashSet<_>>(),
        );
        for configured_venue in TbankVenue::all() {
            let venue = configured_venue.venue();
            let metadata = Arc::downgrade(&self.instrument_metadata);
            let configured_indicatives = configured_indicatives.clone();
            let handler = TypedHandler::from(move |instrument: &InstrumentAny| {
                let Some(metadata_store) = metadata.upgrade() else {
                    return;
                };
                let Some(instrument_metadata) =
                    TbankInstrumentMetadata::from_instrument(instrument)
                else {
                    return;
                };
                if instrument_metadata.venue != configured_venue
                    || !instrument_metadata.is_supported()
                {
                    return;
                }
                let Ok(price_precision) = u8::try_from(instrument_metadata.price_precision) else {
                    tracing::warn!(
                        instrument_id = %instrument_metadata.instrument_id,
                        price_precision = instrument_metadata.price_precision,
                        "ignoring T-Bank instrument update with unsupported price precision"
                    );
                    return;
                };
                let mut store = metadata_store.write().expect("market-data metadata lock");
                let preserve_instrument_id = configured_indicatives
                    .contains(&instrument_metadata.instrument_id)
                    || store
                        .get(&instrument_metadata.instrument_id)
                        .is_some_and(|value| value.preserve_instrument_id);
                let resolved = MarketDataInstrumentMetadata {
                    lot_size: instrument_metadata.lot,
                    price_precision,
                    preserve_instrument_id,
                };
                store.insert(instrument_metadata.instrument_id.clone(), resolved);
                store.insert(instrument_metadata.instrument_uid.clone(), resolved);
            });
            msgbus::subscribe_instruments(
                switchboard::get_instruments_pattern(venue),
                handler.clone(),
                None,
            );
            self.instrument_subscriptions.push((venue, handler));
        }
    }

    fn unsubscribe_instrument_updates(&mut self) {
        for (venue, handler) in self.instrument_subscriptions.drain(..) {
            msgbus::unsubscribe_instruments(switchboard::get_instruments_pattern(venue), &handler);
        }
    }

    /// Connects the client to the configured T-Bank endpoint.
    pub async fn connect(&mut self) -> Result<()> {
        if self.is_connected() {
            return Ok(());
        }
        let endpoint = self.config.endpoint_uri()?;
        let credentials = self.credential_source.resolve(self.config.environment)?;
        self.config.validate_settings()?;
        let data_event_sender = required_data_event_sender(
            try_get_data_event_sender().or_else(|| self.data_event_sender.clone()),
        )?;
        self.data_event_sender = Some(data_event_sender.clone());
        let replacing_clients = self.has_live_connection();
        self.prepare_session_generation()
            .await
            .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?;
        let catalogue = if let Some(instruments) = &self.initialized_instruments {
            catalogue_from_initialized_instruments(
                instruments,
                &self.config,
                Arc::clone(&credentials),
                self.session.as_ref(),
            )
            .await?
        } else {
            load_resolved_instrument_catalogue(
                &self.config,
                &self.config.instrument_stream_ids,
                Arc::clone(&credentials),
                self.session.as_ref(),
            )
            .await?
        };
        let channel = match &self.session {
            Some(channel) => channel.channel(),
            None => connect_channel(&endpoint, self.config.request_timeout).await?,
        };
        let interceptor = TbankAuthInterceptor::new(Arc::clone(&credentials))?;

        let catalogue_generation = self.session_publication.advance();
        let session_publication = Arc::clone(&self.session_publication);
        let published = session_publication.try_if_current(catalogue_generation, || {
            publish_instrument_definitions(catalogue.definitions, &data_event_sender)?;
            *self
                .resolved_instrument_stream_ids
                .write()
                .expect("market-data stream IDs lock") = catalogue.stream_ids;
            *self
                .instrument_metadata
                .write()
                .expect("market-data metadata lock") = catalogue.metadata;
            Ok(())
        })?;
        if !published {
            return Err(TbankAdapterError::DataEventPublicationFailed(
                "connection generation changed before initial instrument publication".to_string(),
            ));
        }

        self.start_snapshot_task_reaper()
            .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?;
        let stream_health = Arc::clone(&self.stream_health);
        let setup_guard = TaskGroupGuard::new(
            &[
                &self.session_tasks,
                &self.bar_snapshot_tasks,
                &self.quote_snapshot_tasks,
            ],
            move || {
                stream_health.retire_all(
                    "stream_subscriptions_stopped",
                    "T-Bank data session setup rolled back",
                );
            },
        );
        self.connection = Some(TbankDataConnection::Live(
            TbankGrpcClients::new_with_quota_scope(
                channel,
                interceptor,
                self.config.quota_scope.clone(),
            ),
        ));
        self.active_credentials = Some(credentials);
        let setup_result = (|| -> anyhow::Result<()> {
            self.subscribe_instrument_updates();
            let spawner = self.session_tasks.spawner().map_err(anyhow::Error::from)?;
            self.schedule_instrument_refresh(
                &spawner,
                catalogue_generation,
                data_event_sender.clone(),
            )?;
            if should_restore_market_data_streams(
                replacing_clients,
                self.config.subscriptions_on_reconnect,
            ) {
                self.restore_market_data_streams()?;
            } else if replacing_clients {
                // Explicit opt-out also drops the desired state so later subscriptions do not
                // resurrect streams from before the reconnect.
                self.clear_market_data_subscription_state();
            }
            Ok(())
        })();
        if let Err(error) = setup_result {
            self.session_publication.advance();
            self.session_cancellation.cancel();
            self.stop_market_data_streams("T-Bank data session setup rolled back", false);
            if let Some(task) = self.instrument_refresh_task.take() {
                task.cancel();
            }
            drop(setup_guard);
            self.unsubscribe_instrument_updates();
            self.connection = None;
            self.finish_session_tasks()
                .await
                .map_err(|shutdown_error| {
                    TbankAdapterError::ConfigError(format!(
                        "{error}; setup rollback drain failed: {shutdown_error}"
                    ))
                })?;
            self.active_credentials = None;
            return Err(TbankAdapterError::ConfigError(error.to_string()));
        }
        setup_guard.disarm();
        tracing::info!(
            environment = ?self.config.environment,
            endpoint = endpoint.as_str(),
            token_present = true,
            "connected T-Bank data client"
        );
        Ok(())
    }

    /// Connects the client for standalone historical downloads outside a live node.
    ///
    /// Opens only the gRPC channel required by unary historical requests such as
    /// [`Self::get_1m_bars`]. Unlike [`Self::connect`], this path requires no Nautilus
    /// data-event sender, publishes no instrument definitions, and starts no session or
    /// stream tasks. Use it for warmup downloaders that run before a `LiveNode` is built;
    /// live data clients must always connect through [`Self::connect`].
    ///
    /// # Errors
    ///
    /// Returns an error when the configuration is invalid, credentials cannot be
    /// resolved, or the gRPC channel cannot be established.
    pub async fn connect_historical_download(&mut self) -> Result<()> {
        if self.connection.is_some() {
            return Ok(());
        }
        let endpoint = self.config.endpoint_uri()?;
        let credentials = self.credential_source.resolve(self.config.environment)?;
        self.config.validate_settings()?;
        let channel = match &self.session {
            Some(channel) => channel.channel(),
            None => connect_channel(&endpoint, self.config.request_timeout).await?,
        };
        let interceptor = TbankAuthInterceptor::new(Arc::clone(&credentials))?;
        self.connection = Some(TbankDataConnection::HistoricalDownload(
            TbankGrpcClients::new_with_quota_scope(
                channel,
                interceptor,
                self.config.quota_scope.clone(),
            ),
        ));
        self.active_credentials = Some(credentials);
        tracing::info!(
            environment = ?self.config.environment,
            endpoint = endpoint.as_str(),
            token_present = true,
            "connected T-Bank data client for historical download"
        );
        Ok(())
    }

    /// Disconnects and requests nonblocking cancellation of its background tasks.
    pub fn disconnect(&mut self) {
        self.begin_background_shutdown("market data client disconnected", false);
        tracing::info!("disconnected T-Bank data client");
    }

    /// Disconnects the client and observes bounded completion of every session task.
    pub async fn disconnect_async(&mut self) -> anyhow::Result<()> {
        self.begin_background_shutdown("market data client disconnected", false);
        self.finish_session_tasks().await?;
        self.active_credentials = None;
        tracing::info!("disconnected T-Bank data client");
        Ok(())
    }

    fn stop_market_data_streams(&mut self, reason: &str, terminal: bool) {
        let stage = if terminal {
            "stream_subscriptions_disabled"
        } else {
            "stream_subscriptions_stopped"
        };
        self.advance_bar_stream_generation_with_stage(Some(stage), reason);
        self.stream_health.retire_all(stage, reason);
        let session_spawner = self.session_tasks.spawner().ok();
        for (_, mut owner) in self.stream_tasks.drain() {
            owner.cancellation.cancel();
            if let Some(spawner) = session_spawner.as_ref()
                && let Err(error) = drain_singular_task(
                    spawner,
                    std::mem::take(&mut owner.task),
                    "market-data-stream-task-drain",
                    Arc::clone(&self.incomplete_stream_tasks),
                    Arc::clone(&self.stream_task_failures),
                )
            {
                tracing::error!(%error, "failed to register T-Bank stream task drain");
            }
        }
        self.active_stream_task_keys.clear();
        self.bar_snapshot_tasks.begin_shutdown();
        self.quote_snapshot_tasks.begin_shutdown();
        self.bar_snapshot_active = false;
        self.quote_snapshot_active = false;
    }

    fn advance_bar_stream_generation_with_stage(
        &mut self,
        stage: Option<&str>,
        reason: &str,
    ) -> u64 {
        self.bar_stream_generation = self.bar_stream_generation.saturating_add(1);
        self.stream_health.advance_bar_generation_with_stage(
            self.bar_stream_generation,
            stage,
            reason,
        );
        self.bar_stream_generation
    }

    fn invalidate_bar_snapshot(&mut self, stream_reason: &str) -> u64 {
        self.advance_bar_stream_generation_with_stage(None, stream_reason)
    }

    fn clear_market_data_subscription_state(&mut self) {
        self.subscriptions = TbankSubscriptionRegistry::default();
        self.bar_subscriptions.clear();
        self.scheduled_bar_continuity_keys.clear();
        self.quote_subscriptions.clear();
        self.trade_subscriptions.clear();
        self.order_book_depth_subscriptions.clear();
        self.custom_book_subscriptions.clear();
        self.active_stream_task_keys.clear();
        self.bar_watermarks
            .lock()
            .expect("market-data watermark lock")
            .clear();
    }

    fn restore_market_data_streams(&mut self) -> anyhow::Result<()> {
        self.schedule_bar_streams()?;
        self.schedule_quote_stream()?;

        let trade_subscriptions = self.trade_subscriptions.iter().copied().collect::<Vec<_>>();
        for instrument_id in trade_subscriptions {
            self.schedule_trade_stream(instrument_id)?;
        }

        let order_book_depth_subscriptions = self
            .order_book_depth_subscriptions
            .iter()
            .map(|(instrument_id, depth)| (*instrument_id, *depth))
            .collect::<Vec<_>>();
        for (instrument_id, depth) in order_book_depth_subscriptions {
            self.schedule_order_book_depth_stream(instrument_id, depth)?;
        }
        if !self.custom_book_subscriptions.is_empty() {
            self.schedule_custom_book_stream()?;
        }

        Ok(())
    }

    fn schedule_instrument_refresh(
        &mut self,
        spawner: &TaskSpawner,
        generation: u64,
        data_event_sender: DataEventSender,
    ) -> anyhow::Result<()> {
        if let Some(task) = self.instrument_refresh_task.take() {
            task.cancel();
        }
        let refresh_interval = self.config.instrument_refresh_interval;
        if refresh_interval.is_zero() || self.initialized_instruments.is_some() {
            return Ok(());
        }
        let config = self.config.clone();
        let session = self.session.clone();
        let credentials = self
            .active_credentials
            .as_ref()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("data client credentials are not connected"))?;
        let configured_stream_ids = config.instrument_stream_ids.clone();
        let resolved_stream_ids = Arc::clone(&self.resolved_instrument_stream_ids);
        let instrument_metadata = Arc::clone(&self.instrument_metadata);
        let session_publication = Arc::clone(&self.session_publication);
        let sender = data_event_sender;
        let cancellation = TaskCancellation::new();
        let task_cancellation = cancellation.clone();
        let future = async move {
            let mut interval = tokio::time::interval(refresh_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // The connect path has just loaded and published the same authoritative catalogue.
            interval.tick().await;
            loop {
                interval.tick().await;
                if let Err(error) =
                    refresh_published_instrument_catalogue(InstrumentCatalogueRefreshContext {
                        session: session.as_ref(),
                        config: &config,
                        configured_stream_ids: &configured_stream_ids,
                        credentials: Arc::clone(&credentials),
                        resolved_stream_ids: &resolved_stream_ids,
                        instrument_metadata: &instrument_metadata,
                        sender: &sender,
                        lifecycle: &session_publication,
                        generation,
                    })
                    .await
                {
                    tracing::warn!(
                        %error,
                        interval_ms = refresh_interval.as_millis(),
                        "failed to refresh T-Bank instrument catalogue"
                    );
                }
            }
        };
        self.spawn_session_task(
            spawner,
            "instrument-catalogue-refresh",
            task_cancellation,
            future,
        )?;
        self.instrument_refresh_task = Some(cancellation);
        Ok(())
    }

    /// Returns whether the live data session is connected and operational.
    pub fn is_connected(&self) -> bool {
        self.has_live_connection() && self.stream_health.is_operational()
    }

    fn has_live_connection(&self) -> bool {
        self.connection
            .as_ref()
            .is_some_and(TbankDataConnection::is_live)
    }

    /// Loads one-minute bars for an instrument and time range.
    pub async fn get_1m_bars(
        &mut self,
        instrument_uid: &str,
        from_unix_nanos: i128,
        to_unix_nanos: i128,
    ) -> Result<Vec<TbankBar>> {
        let requests =
            Self::build_1m_candle_requests(instrument_uid, from_unix_nanos, to_unix_nanos)?;
        let mut bars = Vec::new();
        let request_count = requests.len();
        let request_timeout = self.config.historical_candle_request_timeout;
        for (request_index, request) in requests.into_iter().enumerate() {
            let response = {
                let mut attempt = 0_u32;
                loop {
                    self.throttle_historical_candle_request().await;
                    let request_result = {
                        let clients = self.clients_mut()?;
                        tokio::time::timeout(
                            request_timeout,
                            clients
                                .market_data
                                .get_candles(with_timeout(request.clone(), request_timeout)),
                        )
                        .await
                    };
                    match request_result {
                        Ok(Ok(response)) => break response.into_inner(),
                        Err(_) if attempt < self.config.historical_candle_max_retries => {
                            let multiplier = 1_u32 << attempt.min(6);
                            let delay = self
                                .config
                                .historical_candle_retry_base_delay
                                .saturating_mul(multiplier);
                            tracing::warn!(
                                instrument_uid = %instrument_uid,
                                chunk_index = request_index + 1,
                                chunk_count = request_count,
                                attempt = attempt + 1,
                                delay_ms = delay.as_millis(),
                                timeout_ms = request_timeout.as_millis(),
                                "retrying T-Bank GetCandles chunk after timeout"
                            );
                            tokio::time::sleep(delay).await;
                            attempt += 1;
                        }
                        Err(_) => return Err(historical_candle_timeout_error(request_timeout)),
                        Ok(Err(status))
                            if attempt < self.config.historical_candle_max_retries
                                && retryable_candle_request_status(&status) =>
                        {
                            let multiplier = 1_u32 << attempt.min(6);
                            let delay = self
                                .config
                                .historical_candle_retry_base_delay
                                .saturating_mul(multiplier);
                            tracing::warn!(
                                instrument_uid = %instrument_uid,
                                chunk_index = request_index + 1,
                                chunk_count = request_count,
                                attempt = attempt + 1,
                                delay_ms = delay.as_millis(),
                                code = %status.code(),
                                reason = %status.message(),
                                "retrying T-Bank GetCandles chunk"
                            );
                            tokio::time::sleep(delay).await;
                            attempt += 1;
                        }
                        Ok(Err(status)) => return Err(TbankAdapterError::from(status)),
                    }
                }
            };

            let received_at = i128::from(now_unix_nanos().as_u64());
            let mut chunk_bars = response
                .candles
                .into_iter()
                .map(|candle| {
                    let instrument_uid = instrument_uid.to_string();
                    candle_to_bar(
                        &crate::grpc::generated::Candle {
                            open: candle.open,
                            high: candle.high,
                            low: candle.low,
                            close: candle.close,
                            volume: candle.volume,
                            time: candle.time,
                            instrument_uid,
                            ..crate::grpc::generated::Candle::default()
                        },
                        self.config.candle_timestamp_mode,
                        received_at,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            bars.append(&mut chunk_bars);
        }
        bars.sort_by_key(|bar| bar.ts_event);
        bars.dedup_by_key(|bar| bar.ts_event);
        Ok(bars)
    }

    async fn throttle_historical_candle_request(&self) {
        self.historical_request_limiter.acquire().await;
    }

    fn build_1m_candle_requests(
        instrument_uid: &str,
        from_unix_nanos: i128,
        to_unix_nanos: i128,
    ) -> Result<Vec<GetCandlesRequest>> {
        one_minute_candle_query_chunks(from_unix_nanos, to_unix_nanos)
            .into_iter()
            .map(|(chunk_from, chunk_to)| {
                Ok(GetCandlesRequest {
                    #[allow(deprecated)]
                    figi: None,
                    from: Some(unix_nanos_to_timestamp(chunk_from)?),
                    to: Some(unix_nanos_to_timestamp(chunk_to)?),
                    interval: CandleInterval::CandleInterval1Min as i32,
                    instrument_id: Some(instrument_uid.to_string()),
                    candle_source_type: Some(get_candles_request::CandleSource::Exchange as i32),
                    limit: None,
                })
            })
            .collect()
    }

    /// Loads the latest prices for the requested instruments.
    pub async fn get_last_prices(
        &mut self,
        instrument_uids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<GetLastPricesResponse> {
        let request = GetLastPricesRequest {
            #[allow(deprecated)]
            figi: Vec::new(),
            instrument_id: instrument_uids.into_iter().map(Into::into).collect(),
            last_price_type: LastPriceType::LastPriceExchange as i32,
            instrument_status: None,
        };
        let request = with_timeout(request, self.config.request_timeout);
        Ok(self
            .clients_mut()?
            .market_data
            .get_last_prices(request)
            .await
            .map_err(TbankAdapterError::from)?
            .into_inner())
    }

    /// Loads the latest price as an adapter quote tick.
    pub async fn get_last_price_quote(&mut self, instrument_uid: &str) -> Result<TbankQuoteTick> {
        let response = self.get_last_prices([instrument_uid.to_string()]).await?;
        let price = response
            .last_prices
            .first()
            .ok_or_else(|| TbankAdapterError::InstrumentNotFound(instrument_uid.to_string()))?;
        last_price_to_quote(price, i128::from(now_unix_nanos().as_u64()))
    }

    /// Returns broker trading flags without interpreting strategy/session eligibility.
    pub async fn get_trading_status(
        &mut self,
        instrument_id: &str,
    ) -> Result<crate::grpc::generated::GetTradingStatusResponse> {
        let request = crate::grpc::generated::GetTradingStatusRequest {
            instrument_id: Some(instrument_id.to_string()),
            ..Default::default()
        };
        let timeout = self.config.request_timeout;
        Ok(self
            .clients_mut()?
            .market_data
            .get_trading_status(with_timeout(request, timeout))
            .await
            .map_err(TbankAdapterError::from)?
            .into_inner())
    }

    /// Returns broker schedules verbatim, including optional session boundaries.
    pub async fn trading_schedules(
        &mut self,
        request: crate::grpc::generated::TradingSchedulesRequest,
    ) -> Result<crate::grpc::generated::TradingSchedulesResponse> {
        let timeout = self.config.request_timeout;
        Ok(self
            .clients_mut()?
            .instruments
            .trading_schedules(with_timeout(request, timeout))
            .await
            .map_err(TbankAdapterError::from)?
            .into_inner())
    }

    /// Loads a raw T-Bank order-book snapshot. The broker RPC has no source selector.
    pub async fn get_order_book(
        &mut self,
        instrument_uid: &str,
        depth: i32,
    ) -> Result<GetOrderBookResponse> {
        let request = GetOrderBookRequest {
            #[allow(deprecated)]
            figi: None,
            depth,
            instrument_id: Some(instrument_uid.to_string()),
        };
        let request = with_timeout(request, self.config.request_timeout);
        Ok(self
            .clients_mut()?
            .market_data
            .get_order_book(request)
            .await
            .map_err(TbankAdapterError::from)?
            .into_inner())
    }

    /// Loads and converts a T-Bank order-book snapshot.
    pub async fn get_order_book_snapshot(
        &mut self,
        instrument_uid: &str,
        depth: i32,
    ) -> Result<TbankWireOrderBookSnapshot> {
        let response = self.get_order_book(instrument_uid, depth).await?;
        orderbook_to_snapshot(
            &crate::grpc::generated::OrderBook {
                depth: response.depth,
                is_consistent: true,
                bids: response.bids,
                asks: response.asks,
                time: response.orderbook_ts,
                instrument_uid: response.instrument_uid,
                ..crate::grpc::generated::OrderBook::default()
            },
            i128::from(now_unix_nanos().as_u64()),
        )
    }

    /// Opens a T-Bank server-side market-data stream.
    pub async fn open_server_side_stream(
        &mut self,
        request: MarketDataServerSideStreamRequest,
    ) -> Result<tonic::Streaming<MarketDataResponse>> {
        Ok(self
            .clients_mut()?
            .market_data_stream
            .market_data_server_side_stream(request)
            .await
            .map_err(TbankAdapterError::from)?
            .into_inner())
    }

    /// Registers a one-minute bar subscription.
    pub fn subscribe_bars_1m(&mut self, instrument_uid: impl Into<String>) -> MarketDataRequest {
        self.subscriptions.subscribe_bars_1m(instrument_uid)
    }

    /// Removes a one-minute bar subscription.
    pub fn unsubscribe_bars_1m(&mut self, instrument_uid: &str) -> MarketDataRequest {
        self.subscriptions.unsubscribe_bars_1m(instrument_uid)
    }

    /// Registers a trade subscription.
    pub fn subscribe_trades(&mut self, instrument_uid: impl Into<String>) -> MarketDataRequest {
        self.subscriptions.subscribe_trades(instrument_uid)
    }

    /// Removes a trade subscription.
    pub fn unsubscribe_trades(&mut self, instrument_uid: &str) -> MarketDataRequest {
        self.subscriptions.unsubscribe_trades(instrument_uid)
    }

    /// Registers a quote subscription.
    pub fn subscribe_quotes(&mut self, instrument_uid: impl Into<String>) -> MarketDataRequest {
        self.subscriptions.subscribe_quotes(instrument_uid)
    }

    /// Removes a quote subscription.
    pub fn unsubscribe_quotes(&mut self, instrument_uid: &str) -> MarketDataRequest {
        self.subscriptions.unsubscribe_quotes(instrument_uid)
    }

    /// Registers an order-book subscription.
    pub fn subscribe_order_book(
        &mut self,
        instrument_uid: impl Into<String>,
        depth: i32,
    ) -> MarketDataRequest {
        self.subscriptions
            .subscribe_order_book(instrument_uid, depth)
    }

    /// Removes an order-book subscription.
    pub fn unsubscribe_order_book(
        &mut self,
        instrument_uid: &str,
        depth: i32,
    ) -> MarketDataRequest {
        self.subscriptions
            .unsubscribe_order_book(instrument_uid, depth)
    }

    /// Removes all depth-book subscriptions for an instrument.
    pub fn unsubscribe_depth_books(&mut self, instrument_uid: &str) -> MarketDataRequest {
        self.subscriptions.unsubscribe_depth_books(instrument_uid)
    }

    /// Builds requests that restore current subscriptions after reconnect.
    pub fn restore_subscription_requests(&self) -> Vec<crate::grpc::generated::MarketDataRequest> {
        self.subscriptions
            .restore_requests_with_stream_ids(|instrument_id| self.stream_id(instrument_id))
    }

    fn stream_id(&self, instrument_id: InstrumentId) -> String {
        let instrument_id_string = instrument_id.to_string();
        self.resolved_instrument_stream_ids
            .read()
            .expect("market-data stream IDs lock")
            .get(&instrument_id_string)
            .cloned()
            .unwrap_or_else(|| instrument_stream_id(instrument_id))
    }

    /// Wraps a subscription request for the server-side streaming API.
    pub fn server_side_request_from_subscription(
        request: MarketDataRequest,
    ) -> Result<MarketDataServerSideStreamRequest> {
        match request.payload {
            Some(market_data_request::Payload::SubscribeCandlesRequest(request)) => {
                Ok(MarketDataServerSideStreamRequest {
                    subscribe_candles_request: Some(request),
                    ..MarketDataServerSideStreamRequest::default()
                })
            }
            Some(market_data_request::Payload::SubscribeOrderBookRequest(request)) => {
                Ok(MarketDataServerSideStreamRequest {
                    subscribe_order_book_request: Some(request),
                    ..MarketDataServerSideStreamRequest::default()
                })
            }
            Some(market_data_request::Payload::SubscribeTradesRequest(request)) => {
                Ok(MarketDataServerSideStreamRequest {
                    subscribe_trades_request: Some(request),
                    ..MarketDataServerSideStreamRequest::default()
                })
            }
            Some(market_data_request::Payload::SubscribeLastPriceRequest(request)) => {
                Ok(MarketDataServerSideStreamRequest {
                    subscribe_last_price_request: Some(request),
                    ..MarketDataServerSideStreamRequest::default()
                })
            }
            _ => Err(TbankAdapterError::ConfigError(
                "unsupported server-side stream subscription request".to_string(),
            )),
        }
    }

    fn clients_mut(&mut self) -> Result<&mut TbankGrpcClients<TbankAuthInterceptor>> {
        self.connection
            .as_mut()
            .map(TbankDataConnection::clients_mut)
            .ok_or_else(|| {
                TbankAdapterError::ConfigError("data client is not connected".to_string())
            })
    }

    fn grpc_clients_ref(&self) -> Option<&TbankGrpcClients<TbankAuthInterceptor>> {
        self.connection.as_ref().map(TbankDataConnection::clients)
    }

    fn live_clients_ref(&self) -> Option<&TbankGrpcClients<TbankAuthInterceptor>> {
        match self.connection.as_ref() {
            Some(TbankDataConnection::Live(clients)) => Some(clients),
            Some(TbankDataConnection::HistoricalDownload(_)) | None => None,
        }
    }

    fn seed_bar_watermarks_from_cache(&self, subscriptions: &[(String, BarType)]) {
        let Some(cache) = &self.cache else { return };
        let cache = cache.borrow();
        let mut watermarks = self
            .bar_watermarks
            .lock()
            .expect("market-data watermark lock");
        for (_, bar_type) in subscriptions {
            // Cache::bar borrows the newest bar. Never replace a live or recovered cursor.
            if let Some(latest) = cache.bar(bar_type) {
                watermarks.entry(*bar_type).or_insert_with(|| BarWatermark {
                    confirmed: Some(i128::from(latest.ts_event.as_u64())),
                    ..Default::default()
                });
            }
        }
    }

    fn next_stream_generation(&mut self, logical_task_key: &str) -> u64 {
        let generation = self
            .stream_task_generations
            .entry(logical_task_key.to_string())
            .or_default();
        *generation = generation.saturating_add(1);
        *generation
    }

    fn generation_task_key(logical_task_key: &str, generation: u64) -> String {
        format!("{logical_task_key}:generation:{generation}")
    }

    fn schedule_bar_streams(&mut self) -> anyhow::Result<()> {
        if self
            .snapshot_task_reaper
            .as_ref()
            .is_some_and(SnapshotTaskReaper::is_failed)
        {
            anyhow::bail!("T-Bank bar snapshot task reaper failed; reconnect is required");
        }
        let session_cancellation = self.session_cancellation.clone();
        if self.bar_snapshot_active {
            retire_snapshot_group_to_reaper(
                &mut self.bar_snapshot_tasks,
                &mut self.bar_snapshot_active,
                "bar",
                self.snapshot_task_reaper.as_mut(),
                &mut self.retired_snapshot_tasks,
                &self.stream_task_failures,
            )?;
        }
        let generation = self.invalidate_bar_snapshot("bar stream snapshot was replaced");
        if self.bar_subscriptions.is_empty() {
            self.scheduled_bar_continuity_keys.clear();
            self.stream_health
                .replace_expected("bars:", std::iter::empty());
            return Ok(());
        }

        let market_data_stream = self
            .live_clients_ref()
            .ok_or_else(|| anyhow::anyhow!("data client is not connected"))?
            .market_data_stream
            .clone();
        let market_data_client = self
            .live_clients_ref()
            .ok_or_else(|| anyhow::anyhow!("data client is not connected"))?
            .market_data
            .clone();
        let sender = get_data_event_sender();
        self.stream_health.bind_event_sender(sender.clone());
        let timestamp_mode = self.config.candle_timestamp_mode;
        let config = self.config.clone();
        let session = self.session.clone();
        let instrument_metadata = self.instrument_metadata.clone();
        let historical_request_limiter = self.historical_request_limiter.clone();
        let batch_size = self.config.max_candle_instruments_per_stream.max(1);

        let mut subscriptions = self
            .bar_subscriptions
            .iter()
            .map(|(instrument_id, bar_type)| (self.stream_id(*instrument_id), *bar_type))
            .collect::<Vec<_>>();
        subscriptions.sort_by(|left, right| {
            left.0
                .to_string()
                .cmp(&right.0.to_string())
                .then_with(|| left.1.to_string().cmp(&right.1.to_string()))
        });
        self.seed_bar_watermarks_from_cache(&subscriptions);
        let initial_bar_watermarks = snapshot_bar_watermarks(&self.bar_watermarks);

        let (poll_subscriptions, stream_subscriptions) = partition_bar_stream_subscriptions(
            subscriptions,
            &config.periodic_candle_poll_instrument_ids,
        );

        let groups = stream_subscriptions
            .chunks(batch_size)
            .enumerate()
            .map(|(group_index, chunk)| {
                let stream_ids = chunk
                    .iter()
                    .map(|(stream_id, _)| stream_id.clone())
                    .collect::<Vec<_>>();
                let bar_types = chunk
                    .iter()
                    .map(|(stream_id, bar_type)| (stream_id.clone(), *bar_type))
                    .collect::<HashMap<_, _>>();
                let request = MarketDataServerSideStreamRequest {
                    subscribe_candles_request: Some(SubscribeCandlesRequest {
                        subscription_action: SubscriptionAction::Subscribe as i32,
                        instruments: stream_ids
                            .iter()
                            .cloned()
                            .map(|instrument_uid| CandleInstrument {
                                instrument_id: instrument_uid,
                                interval: SubscriptionInterval::OneMinute as i32,
                                ..CandleInstrument::default()
                            })
                            .collect(),
                        waiting_close: true,
                        candle_source_type: Some(
                            get_candles_request::CandleSource::Exchange as i32,
                        ),
                    }),
                    ..MarketDataServerSideStreamRequest::default()
                };
                (
                    format!("bars:generation:{generation}:group:{group_index}:1m"),
                    request,
                    TbankStreamKind::Bars { bar_types },
                )
            })
            .collect::<Vec<_>>();

        let mut next_continuity_keys = HashMap::new();
        for (task_key, _, kind) in &groups {
            let TbankStreamKind::Bars { bar_types } = kind else {
                unreachable!("bar scheduler only creates bar stream groups");
            };
            next_continuity_keys.extend(bar_types.keys().map(|instrument_uid| {
                (
                    instrument_uid.clone(),
                    bar_continuity_key(task_key, instrument_uid),
                )
            }));
        }
        next_continuity_keys.extend(poll_subscriptions.iter().map(|(instrument_uid, _)| {
            (
                instrument_uid.clone(),
                periodic_candle_stream_key(generation, instrument_uid),
            )
        }));

        // Replace the desired lifecycle snapshot synchronously. `invalidate_bar_snapshot` has
        // already fenced the old generation and invalidated its readiness before this new set is
        // registered or the old task is aborted.
        let mut health_task_keys = groups
            .iter()
            .map(|(task_key, _, _)| task_key.clone())
            .collect::<Vec<_>>();
        health_task_keys.extend(
            poll_subscriptions
                .iter()
                .map(|(instrument_uid, _)| periodic_candle_stream_key(generation, instrument_uid)),
        );
        self.stream_health
            .replace_expected("bars:", health_task_keys.iter().map(String::as_str));
        for (instrument_uid, continuity_key) in &next_continuity_keys {
            if !poll_subscriptions
                .iter()
                .any(|(poll_uid, _)| poll_uid == instrument_uid)
            {
                // Live-bar readiness is fenced by the current snapshot but is not itself a
                // separate health group; the parent stream group carries the operational gate.
                self.stream_health.register_current(continuity_key);
            }
        }
        self.scheduled_bar_continuity_keys = next_continuity_keys;
        if !groups.is_empty() || !poll_subscriptions.is_empty() {
            if self.has_live_connection() && self.snapshot_task_reaper.is_none() {
                anyhow::bail!("T-Bank bar snapshot task reaper is not running");
            }
            let spawner = self
                .bar_snapshot_tasks
                .spawner()
                .map_err(anyhow::Error::from)?;
            self.bar_snapshot_active = true;
            let stream_market_data_client = market_data_client.clone();
            let stream_config = config.clone();
            let stream_credentials = self
                .active_credentials
                .as_ref()
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("data client credentials are not connected"))?;
            let stream_sender = sender.clone();
            let stream_instrument_metadata = instrument_metadata.clone();
            let stream_historical_request_limiter = historical_request_limiter.clone();
            let stream_message_sequence = self.message_sequence.clone();
            let stream_health = self.stream_health.clone();
            let stream_bar_watermarks = self.bar_watermarks.clone();
            let poll_watermarks =
                bar_watermarks_for_streams(&poll_subscriptions, &initial_bar_watermarks);
            tracing::info!(
                stream_subscriptions = stream_subscriptions.len(),
                poll_subscriptions = poll_subscriptions.len(),
                groups = groups.len(),
                max_candle_instruments_per_stream = batch_size,
                "starting batched T-Bank candle subscription snapshot"
            );
            for (task_key, request, kind) in groups {
                let future = run_market_data_stream(MarketDataStreamContext {
                    session: session.clone(),
                    market_data_stream: market_data_stream.clone(),
                    market_data_client: stream_market_data_client.clone(),
                    sender: stream_sender.clone(),
                    request,
                    kind,
                    config: stream_config.clone(),
                    credentials: Arc::clone(&stream_credentials),
                    historical_request_limiter: stream_historical_request_limiter.clone(),
                    instrument_metadata: stream_instrument_metadata.clone(),
                    task_key,
                    bar_watermarks: stream_bar_watermarks.clone(),
                    bar_continuity_key_overrides: HashMap::new(),
                    reconnect_attempt: Arc::new(AtomicU32::new(0)),
                    message_sequence: stream_message_sequence.clone(),
                    stream_health: stream_health.clone(),
                    task_spawner: spawner.clone(),
                    session_cancellation: session_cancellation.clone(),
                });
                let future = async move {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    future.await;
                };
                spawn_snapshot_task(
                    &spawner,
                    session_cancellation.clone(),
                    "market-data-bar-stream-supervisor",
                    future,
                )?;
            }
            if !poll_subscriptions.is_empty() {
                let poll_stream_health = stream_health;
                let poll_bar_watermarks = stream_bar_watermarks;
                let future = async move {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    run_periodic_candle_poll(
                        market_data_client,
                        sender,
                        timestamp_mode,
                        config,
                        historical_request_limiter,
                        instrument_metadata,
                        poll_subscriptions,
                        poll_watermarks,
                        poll_bar_watermarks,
                        HashMap::new(),
                        generation,
                        poll_stream_health,
                    )
                    .await;
                };
                spawn_snapshot_task(
                    &spawner,
                    session_cancellation,
                    "market-data-periodic-candle-poll",
                    future,
                )?;
            }
        }
        Ok(())
    }

    fn schedule_quote_stream(&mut self) -> anyhow::Result<()> {
        if self
            .snapshot_task_reaper
            .as_ref()
            .is_some_and(SnapshotTaskReaper::is_failed)
        {
            anyhow::bail!("T-Bank quote snapshot task reaper failed; reconnect is required");
        }
        let session_cancellation = self.session_cancellation.clone();
        if self.quote_snapshot_active {
            retire_snapshot_group_to_reaper(
                &mut self.quote_snapshot_tasks,
                &mut self.quote_snapshot_active,
                "quote",
                self.snapshot_task_reaper.as_mut(),
                &mut self.retired_snapshot_tasks,
                &self.stream_task_failures,
            )?;
        }
        self.stream_health.retire_prefix(
            "quotes:",
            None,
            "quote stream subscription snapshot was replaced",
        );
        let generation = self.next_stream_generation("quotes:snapshot");
        if self.quote_subscriptions.is_empty() {
            return Ok(());
        }

        if self.has_live_connection() && self.snapshot_task_reaper.is_none() {
            anyhow::bail!("T-Bank quote snapshot task reaper is not running");
        }

        let market_data_stream = self
            .live_clients_ref()
            .ok_or_else(|| anyhow::anyhow!("data client is not connected"))?
            .market_data_stream
            .clone();
        let market_data_client = self
            .live_clients_ref()
            .ok_or_else(|| anyhow::anyhow!("data client is not connected"))?
            .market_data
            .clone();
        let subscriptions = self
            .quote_subscriptions
            .iter()
            .map(|instrument_id| (self.stream_id(*instrument_id), *instrument_id))
            .collect::<Vec<_>>();
        let groups = quote_subscription_groups(&subscriptions);
        let expected_task_keys = (0..groups.len())
            .map(|group_index| format!("quotes:generation:{generation}:group:{group_index}:depth1"))
            .collect::<Vec<_>>();
        // Register the complete desired snapshot synchronously. `run_market_data_stream` must
        // not own this transition because the parent task intentionally waits before opening the
        // broker stream.
        self.stream_health
            .replace_expected("quotes:", expected_task_keys.iter().map(String::as_str));
        let sender = get_data_event_sender();
        self.stream_health.bind_event_sender(sender.clone());
        let config = self.config.clone();
        let session = self.session.clone();
        let credentials = self
            .active_credentials
            .as_ref()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("data client credentials are not connected"))?;
        let instrument_metadata = self.instrument_metadata.clone();
        let historical_request_limiter = self.historical_request_limiter.clone();
        let message_sequence = self.message_sequence.clone();
        let stream_health = self.stream_health.clone();
        let bar_watermarks = self.bar_watermarks.clone();
        let spawner = self
            .quote_snapshot_tasks
            .spawner()
            .map_err(anyhow::Error::from)?;
        self.quote_snapshot_active = true;
        for (group_index, (stream_ids, instrument_ids)) in groups.into_iter().enumerate() {
            let request = MarketDataServerSideStreamRequest {
                subscribe_order_book_request: Some(SubscribeOrderBookRequest {
                    subscription_action: SubscriptionAction::Subscribe as i32,
                    instruments: stream_ids
                        .into_iter()
                        .map(|instrument_id| OrderBookInstrument {
                            instrument_id,
                            depth: 1,
                            order_book_type: OrderBookType::OrderbookTypeExchange as i32,
                            ..OrderBookInstrument::default()
                        })
                        .collect(),
                }),
                ..MarketDataServerSideStreamRequest::default()
            };
            let future = run_market_data_stream(MarketDataStreamContext {
                session: session.clone(),
                market_data_stream: market_data_stream.clone(),
                market_data_client: market_data_client.clone(),
                sender: sender.clone(),
                request,
                kind: TbankStreamKind::Quotes { instrument_ids },
                config: config.clone(),
                credentials: Arc::clone(&credentials),
                historical_request_limiter: historical_request_limiter.clone(),
                instrument_metadata: instrument_metadata.clone(),
                task_key: format!("quotes:generation:{generation}:group:{group_index}:depth1"),
                bar_watermarks: bar_watermarks.clone(),
                bar_continuity_key_overrides: HashMap::new(),
                reconnect_attempt: Arc::new(AtomicU32::new(0)),
                message_sequence: message_sequence.clone(),
                stream_health: stream_health.clone(),
                task_spawner: spawner.clone(),
                session_cancellation: session_cancellation.clone(),
            });
            let future = async move {
                tokio::time::sleep(Duration::from_millis(250)).await;
                future.await;
            };
            spawn_snapshot_task(
                &spawner,
                session_cancellation.clone(),
                "market-data-quote-stream-supervisor",
                future,
            )?;
        }
        Ok(())
    }

    fn schedule_trade_stream(&mut self, instrument_id: InstrumentId) -> anyhow::Result<()> {
        let instrument_uid = self.stream_id(instrument_id);
        let request = MarketDataServerSideStreamRequest {
            subscribe_trades_request: Some(SubscribeTradesRequest {
                subscription_action: SubscriptionAction::Subscribe as i32,
                instruments: vec![TradeInstrument {
                    instrument_id: instrument_uid.clone(),
                    ..TradeInstrument::default()
                }],
                trade_source: TradeSourceType::TradeSourceExchange as i32,
                with_open_interest: false,
            }),
            ..MarketDataServerSideStreamRequest::default()
        };
        self.spawn_stream(
            stream_task_key("trades", &instrument_id.to_string(), "all"),
            request,
            TbankStreamKind::Trades {
                instrument_id,
                instrument_uid,
            },
        )
    }

    fn custom_book_task_key() -> String {
        TbankBookSubscription::STREAM_ID.to_string()
    }

    fn schedule_custom_book_stream(&mut self) -> anyhow::Result<()> {
        let mut subscriptions = self
            .custom_book_subscriptions
            .iter()
            .copied()
            .map(|key| (key, self.stream_id(key.instrument_id)))
            .collect::<Vec<_>>();
        subscriptions.sort_by_key(|(key, instrument_uid)| {
            (instrument_uid.clone(), key.source.as_str(), key.depth)
        });
        let instruments = subscriptions
            .iter()
            .map(|(key, instrument_uid)| OrderBookInstrument {
                instrument_id: instrument_uid.clone(),
                depth: key.depth,
                order_book_type: key.source.broker_type(),
                ..Default::default()
            })
            .collect();
        let request = MarketDataServerSideStreamRequest {
            subscribe_order_book_request: Some(SubscribeOrderBookRequest {
                subscription_action: SubscriptionAction::Subscribe as i32,
                instruments,
            }),
            ..Default::default()
        };
        self.spawn_stream_after(
            Self::custom_book_task_key(),
            request,
            TbankStreamKind::CustomBooks { subscriptions },
            Duration::from_millis(50),
        )
    }

    fn schedule_order_book_depth_stream(
        &mut self,
        instrument_id: InstrumentId,
        depth: i32,
    ) -> anyhow::Result<()> {
        let instrument_uid = self.stream_id(instrument_id);
        let request = MarketDataServerSideStreamRequest {
            subscribe_order_book_request: Some(SubscribeOrderBookRequest {
                subscription_action: SubscriptionAction::Subscribe as i32,
                instruments: vec![OrderBookInstrument {
                    instrument_id: instrument_uid.clone(),
                    depth,
                    order_book_type: OrderBookType::OrderbookTypeExchange as i32,
                    ..OrderBookInstrument::default()
                }],
            }),
            ..MarketDataServerSideStreamRequest::default()
        };
        self.spawn_stream(
            stream_task_key("book_depth", &instrument_id.to_string(), "book"),
            request,
            TbankStreamKind::BookDepth {
                instrument_id,
                instrument_uid,
            },
        )
    }

    fn spawn_stream(
        &mut self,
        logical_task_key: String,
        request: MarketDataServerSideStreamRequest,
        kind: TbankStreamKind,
    ) -> anyhow::Result<()> {
        self.spawn_stream_after(logical_task_key, request, kind, Duration::ZERO)
    }

    fn spawn_stream_after(
        &mut self,
        logical_task_key: String,
        request: MarketDataServerSideStreamRequest,
        kind: TbankStreamKind,
        initial_delay: Duration,
    ) -> anyhow::Result<()> {
        let spawner = self.session_tasks.spawner().map_err(anyhow::Error::from)?;
        let (market_data_stream, market_data_client) = self
            .live_clients_ref()
            .map(|clients| {
                (
                    clients.market_data_stream.clone(),
                    clients.market_data.clone(),
                )
            })
            .ok_or_else(|| anyhow::anyhow!("data client is not connected"))?;
        let credentials = self
            .active_credentials
            .as_ref()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("data client credentials are not connected"))?;
        let generation = self.next_stream_generation(&logical_task_key);
        let task_key = Self::generation_task_key(&logical_task_key, generation);
        // Keep the current generation registered until its replacement has been admitted. This
        // lets a failed setup leave the running stream and its readiness untouched.
        self.stream_health.register(&task_key);
        let sender = get_data_event_sender();
        self.stream_health.bind_event_sender(sender.clone());
        let config = self.config.clone();
        let session = self.session.clone();
        let instrument_metadata = self.instrument_metadata.clone();
        let historical_request_limiter = self.historical_request_limiter.clone();
        let message_sequence = self.message_sequence.clone();
        let cancellation = TaskCancellation::new();
        let (start_sender, start_receiver) = oneshot::channel();
        let context = MarketDataStreamContext {
            session,
            market_data_stream,
            market_data_client,
            sender,
            request,
            kind,
            config,
            credentials,
            historical_request_limiter,
            instrument_metadata,
            task_key: task_key.clone(),
            bar_watermarks: self.bar_watermarks.clone(),
            bar_continuity_key_overrides: HashMap::new(),
            reconnect_attempt: Arc::new(AtomicU32::new(0)),
            message_sequence,
            stream_health: self.stream_health.clone(),
            task_spawner: spawner.clone(),
            session_cancellation: self.session_cancellation.clone(),
        };
        let future = async move {
            if start_receiver.await.is_ok() {
                if !initial_delay.is_zero() {
                    tokio::time::sleep(initial_delay).await;
                }
                run_market_data_stream(context).await
            }
        };
        let task = match spawn_singular_task(
            &spawner,
            "market-data-stream-supervisor",
            cancellation.clone(),
            future,
        ) {
            Ok(task) => task,
            Err(error) => {
                self.stream_health
                    .retire_task_key(&task_key, "market-data stream admission was rejected");
                return Err(error);
            }
        };
        self.stream_tasks
            .insert(task_key.clone(), SingularStreamTask { cancellation, task });
        let previous_task_key = self
            .active_stream_task_keys
            .insert(logical_task_key, task_key);
        if let Some(previous_task_key) = previous_task_key {
            self.stream_health.retire_task_key(
                &previous_task_key,
                "logical market-data stream generation was replaced",
            );
            if let Some(mut existing) = self.stream_tasks.remove(&previous_task_key) {
                existing.cancellation.cancel();
                if let Err(error) = drain_singular_task(
                    &spawner,
                    std::mem::take(&mut existing.task),
                    "market-data-stream-task-drain",
                    Arc::clone(&self.incomplete_stream_tasks),
                    Arc::clone(&self.stream_task_failures),
                ) {
                    let failure = format!(
                        "failed to register retired market-data stream task drain: {error}"
                    );
                    tracing::error!(%error, "failed to register T-Bank stream task drain");
                    self.stream_task_failures
                        .lock()
                        .expect("market-data task failures lock")
                        .push(failure);
                }
            }
        }
        // Do not run the new stream until the old generation is retired and cancellation requested.
        let _ = start_sender.send(());
        Ok(())
    }

    fn abort_stream(&mut self, logical_task_key: &str) -> anyhow::Result<()> {
        let Some(task_key) = self.active_stream_task_keys.remove(logical_task_key) else {
            return Ok(());
        };
        self.stream_health
            .retire_task_key(&task_key, "market-data stream subscription was removed");
        if let Some(mut owner) = self.stream_tasks.remove(&task_key) {
            owner.cancellation.cancel();
            let spawner = self.session_tasks.spawner().map_err(anyhow::Error::from)?;
            drain_singular_task(
                &spawner,
                std::mem::take(&mut owner.task),
                "market-data-stream-task-drain",
                Arc::clone(&self.incomplete_stream_tasks),
                Arc::clone(&self.stream_task_failures),
            )?;
        }
        Ok(())
    }
}

fn retryable_candle_request_status(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::ResourceExhausted
            | tonic::Code::Unavailable
            | tonic::Code::DeadlineExceeded
            | tonic::Code::Unknown
            | tonic::Code::Internal
    )
}

fn historical_candle_timeout_error(timeout: Duration) -> TbankAdapterError {
    TbankAdapterError::GrpcStatus {
        code: tonic::Code::DeadlineExceeded,
        message: format!(
            "T-Bank GetCandles timed out after {} ms",
            timeout.as_millis()
        ),
    }
}

enum StreamMessageOutcome<T> {
    Message(T),
    Closed,
    Error(tonic::Status),
    IdleTimeout,
}

async fn next_stream_message_with_idle_timeout<T, F>(
    future: F,
    timeout: Duration,
) -> StreamMessageOutcome<T>
where
    F: Future<Output = std::result::Result<Option<T>, tonic::Status>>,
{
    match tokio::time::timeout(timeout, future).await {
        Ok(Ok(Some(message))) => StreamMessageOutcome::Message(message),
        Ok(Ok(None)) => StreamMessageOutcome::Closed,
        Ok(Err(status)) => StreamMessageOutcome::Error(status),
        Err(_) => StreamMessageOutcome::IdleTimeout,
    }
}

fn market_data_stream_idle_timeout_reason(timeout: Duration) -> String {
    format!(
        "no T-Bank market data stream message within {} ms",
        timeout.as_millis()
    )
}

#[derive(Default)]
struct CancelTasksOnDrop(Vec<(TaskCancellation, Arc<MarketDataStreamHealth>, String)>);

impl CancelTasksOnDrop {
    fn push_with_health_cleanup(
        &mut self,
        task: TaskCancellation,
        health: Arc<MarketDataStreamHealth>,
        task_key: String,
    ) {
        self.0.push((task, health, task_key));
    }
}

impl Drop for CancelTasksOnDrop {
    fn drop(&mut self) {
        for (task, health, task_key) in &self.0 {
            task.cancel();
            health.retire_task_key(task_key, "isolated stream task owner exited");
        }
    }
}

fn periodic_candle_stream_key(generation: u64, instrument_uid: &str) -> String {
    format!("bars:generation:{generation}:poll:indicative:1m:instrument:{instrument_uid}")
}

fn periodic_candle_poll_from(
    next_from: &mut HashMap<BarType, i128>,
    bar_type: BarType,
    to_ts_event: i128,
) -> i128 {
    *next_from.entry(bar_type).or_insert(to_ts_event)
}

fn publish_recovery_batch_if_current<C>(
    stream_health: &MarketDataStreamHealth,
    task_key: &str,
    sender: &EventSender<DataEvent>,
    bars: &[Bar],
    commit: C,
) -> anyhow::Result<RecoveryPublication>
where
    C: FnOnce(&[Bar]),
{
    let published = stream_health.with_current_task_key_after_publish(
        task_key,
        || {
            for bar in bars {
                sender
                    .send(DataEvent::Data(Data::from(*bar)))
                    .map_err(|error| anyhow::anyhow!("data event receiver dropped: {error}"))?;
            }
            Ok(())
        },
        || commit(bars),
    )?;
    Ok(if published {
        RecoveryPublication::Published
    } else {
        RecoveryPublication::Superseded
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_periodic_candle_poll(
    mut market_data_client: MarketDataClient,
    sender: EventSender<DataEvent>,
    timestamp_mode: crate::config::TbankCandleTimestampMode,
    config: TbankDataClientConfig,
    historical_request_limiter: HistoricalRequestLimiter,
    instrument_metadata: SharedInstrumentMetadata,
    subscriptions: Vec<(String, BarType)>,
    initial_bar_watermarks: HashMap<BarType, i128>,
    bar_watermarks: SharedBarWatermarks,
    continuity_key_overrides: HashMap<String, String>,
    generation: u64,
    stream_health: Arc<MarketDataStreamHealth>,
) {
    let mut next_from = initial_bar_watermarks
        .into_iter()
        .map(|(bar_type, latest)| (bar_type, latest.saturating_add(ONE_MINUTE_NANOS)))
        .collect::<HashMap<_, _>>();

    loop {
        let to_ts_event = latest_closed_minute_bar_ts_event(Utc::now());
        let mut backfill = BackfillCoordinator {
            market_data_client: market_data_client.clone(),
            timestamp_mode,
            request_timeout: config.historical_candle_request_timeout,
            max_retries: config.historical_candle_max_retries,
            retry_base_delay: config.historical_candle_retry_base_delay,
            require_complete_candles: true,
            instrument_metadata: instrument_metadata_snapshot(&instrument_metadata),
            request_limiter: historical_request_limiter.clone(),
        };

        for (instrument_uid, bar_type) in &subscriptions {
            let from_ts_event = periodic_candle_poll_from(&mut next_from, *bar_type, to_ts_event);
            let continuity_key = continuity_key_overrides
                .get(instrument_uid)
                .cloned()
                .unwrap_or_else(|| periodic_candle_stream_key(generation, instrument_uid));
            if !stream_health.is_current_task_key(&continuity_key) {
                return;
            }
            if from_ts_event > to_ts_event {
                stream_health.mark_operational(&continuity_key);
                publish_candle_readiness_if_current(
                    &stream_health,
                    TbankCandleReadinessState::Ready,
                    &continuity_key,
                    instrument_uid,
                    Some(to_ts_event),
                    "periodic candle watermark already covers the latest closed minute".to_string(),
                );
                continue;
            }
            let recovery = backfill
                .recover_range(
                    instrument_uid,
                    *bar_type,
                    from_ts_event,
                    to_ts_event,
                    |bars| {
                        publish_recovery_batch_if_current(
                            &stream_health,
                            &continuity_key,
                            &sender,
                            bars,
                            |bars| {
                                for bar in bars {
                                    record_bar_watermark(
                                        &bar_watermarks,
                                        *bar_type,
                                        i128::from(bar.ts_event.as_u64()),
                                    );
                                }
                                record_bar_watermark(&bar_watermarks, *bar_type, to_ts_event);
                            },
                        )
                    },
                )
                .await;
            if !stream_health.is_current_task_key(&continuity_key) {
                return;
            }
            match recovery {
                Ok(RecoveryRangeResult::Published(published_ts)) => {
                    next_from.insert(*bar_type, to_ts_event.saturating_add(ONE_MINUTE_NANOS));
                    stream_health.mark_operational(&continuity_key);
                    publish_candle_readiness_if_current(
                        &stream_health,
                        TbankCandleReadinessState::Ready,
                        &continuity_key,
                        instrument_uid,
                        Some(to_ts_event),
                        format!(
                            "periodic GetCandles checked through the latest closed minute and published {} bars",
                            published_ts.len()
                        ),
                    );
                    if !published_ts.is_empty() {
                        tracing::debug!(
                            instrument_uid,
                            bars = published_ts.len(),
                            "T-Bank periodic GetCandles published indicative bars"
                        );
                    }
                }
                Ok(RecoveryRangeResult::Superseded) => return,
                Err(error) => {
                    stream_health.mark_non_operational(&continuity_key);
                    let reason = format!("periodic GetCandles failed: {error}");
                    publish_candle_readiness_if_current(
                        &stream_health,
                        TbankCandleReadinessState::Failed,
                        &continuity_key,
                        instrument_uid,
                        None,
                        reason.clone(),
                    );
                    if stream_health.is_current_task_key(&continuity_key) {
                        trace_market_data_stream_event(
                            &stream_health,
                            MarketDataStreamEventInput {
                                stage: "periodic_get_candles_failed",
                                task_key: &continuity_key,
                                stream_kind: "bars_poll",
                                instrument_count: 1,
                                status: None,
                                reason,
                                delay_ms: Some(config.periodic_candle_poll_interval.as_millis()),
                                attempt: 0,
                            },
                            Vec::new(),
                        );
                    }
                }
            }
        }
        market_data_client = backfill.market_data_client;
        tokio::time::sleep(config.periodic_candle_poll_interval).await;
    }
}

#[derive(Clone)]
struct MarketDataStreamContext {
    session: Option<crate::grpc::TbankSession>,
    market_data_stream: MarketDataStreamClient,
    market_data_client: MarketDataClient,
    sender: EventSender<DataEvent>,
    request: MarketDataServerSideStreamRequest,
    kind: TbankStreamKind,
    config: TbankDataClientConfig,
    credentials: Arc<SecretString>,
    historical_request_limiter: HistoricalRequestLimiter,
    instrument_metadata: SharedInstrumentMetadata,
    task_key: String,
    bar_watermarks: SharedBarWatermarks,
    bar_continuity_key_overrides: HashMap<String, String>,
    reconnect_attempt: Arc<AtomicU32>,
    message_sequence: Arc<AtomicU64>,
    stream_health: Arc<MarketDataStreamHealth>,
    task_spawner: TaskSpawner,
    session_cancellation: TaskCancellation,
}

fn run_market_data_stream(
    context: MarketDataStreamContext,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let instrument_count = context.kind.instrument_count();
        trace_market_data_stream_event_if_current(
            &context.stream_health,
            MarketDataStreamEventInput {
                stage: "stream_supervisor_started",
                task_key: &context.task_key,
                stream_kind: context.kind.name(),
                instrument_count,
                status: None,
                reason: "market data stream supervisor started".to_string(),
                delay_ms: None,
                attempt: 0,
            },
        );
        let mut restart_after_worker_exit = false;
        loop {
            match std::panic::AssertUnwindSafe(run_market_data_stream_worker(
                context.clone(),
                restart_after_worker_exit,
            ))
            .catch_unwind()
            .await
            {
                Ok(Ok(())) => {
                    context.stream_health.mark_reconnecting(&context.task_key);
                    tracing::error!(
                        task_key = context.task_key.as_str(),
                        "T-Bank market data stream worker exited normally"
                    );
                    trace_market_data_stream_event_if_current(
                        &context.stream_health,
                        MarketDataStreamEventInput {
                            stage: "stream_worker_normal_exit",
                            task_key: &context.task_key,
                            stream_kind: context.kind.name(),
                            instrument_count,
                            status: None,
                            reason: "unexpected normal worker completion".to_string(),
                            delay_ms: None,
                            attempt: context.reconnect_attempt.load(Ordering::Relaxed),
                        },
                    );
                    restart_after_worker_exit = true;
                }
                Ok(Err(StreamWorkerExit::RetryBudgetExhausted)) => {
                    context.stream_health.mark_reconnecting(&context.task_key);
                    tokio::time::sleep(crate::grpc::retry::backoff_duration(
                        &context.config.reconnect_policy,
                        context.config.max_market_data_reconnect_attempts,
                    ))
                    .await;
                    context.reconnect_attempt.store(0, Ordering::Release);
                    restart_after_worker_exit = false;
                }
                Ok(Err(StreamWorkerExit::Permanent(reason))) => {
                    context.stream_health.mark_terminal(&context.task_key);
                    trace_market_data_stream_event_if_current(
                        &context.stream_health,
                        MarketDataStreamEventInput {
                            stage: "stream_supervisor_exhausted",
                            task_key: &context.task_key,
                            stream_kind: context.kind.name(),
                            instrument_count,
                            status: None,
                            reason,
                            delay_ms: None,
                            attempt: context.reconnect_attempt.load(Ordering::Relaxed),
                        },
                    );
                    return;
                }
                Err(error) => {
                    context.stream_health.mark_reconnecting(&context.task_key);
                    let reason = format!(
                        "stream worker panicked: {}",
                        panic_payload_message(error.as_ref())
                    );
                    tracing::error!(
                        task_key = context.task_key.as_str(),
                        %reason,
                        "T-Bank market data stream task panicked"
                    );
                    trace_market_data_stream_event_if_current(
                        &context.stream_health,
                        MarketDataStreamEventInput {
                            stage: "stream_task_panicked",
                            task_key: &context.task_key,
                            stream_kind: context.kind.name(),
                            instrument_count,
                            status: Some("panic".to_string()),
                            reason,
                            delay_ms: None,
                            attempt: context.reconnect_attempt.load(Ordering::Relaxed),
                        },
                    );
                    restart_after_worker_exit = true;
                }
            }
        }
    })
}

#[derive(Debug)]
enum StreamWorkerExit {
    RetryBudgetExhausted,
    Permanent(String),
}

fn permanent_stream_status(status: &tonic::Status) -> Option<StreamWorkerExit> {
    (!retryable_stream_status(status))
        .then(|| StreamWorkerExit::Permanent(format!("non-retryable stream status: {status}")))
}

fn run_market_data_stream_worker(
    context: MarketDataStreamContext,
    restart_after_worker_exit: bool,
) -> Pin<Box<dyn Future<Output = std::result::Result<(), StreamWorkerExit>> + Send>> {
    Box::pin(async move {
        let MarketDataStreamContext {
            session,
            mut market_data_stream,
            mut market_data_client,
            sender,
            mut request,
            mut kind,
            config,
            credentials,
            historical_request_limiter,
            instrument_metadata,
            task_key,
            bar_continuity_key_overrides,
            reconnect_attempt,
            message_sequence: message_sequence_counter,
            stream_health,
            bar_watermarks,
            task_spawner,
            session_cancellation,
        } = context;
        let timestamp_mode = config.candle_timestamp_mode;
        let mut instrument_count = kind.instrument_count();

        if restart_after_worker_exit {
            if !wait_for_market_data_reconnect(MarketDataReconnectContext {
                task_key: &task_key,
                kind: &kind,
                instrument_count,
                config: &config,
                attempt: &reconnect_attempt,
                stream_health: &stream_health,
                reason: "restarting market data stream after worker exit",
                exhausted_stage: "stream_supervisor_reconnect_exhausted",
            })
            .await
            {
                return Err(StreamWorkerExit::RetryBudgetExhausted);
            }
            match reconnect_market_data_clients(&config, Arc::clone(&credentials), session.as_ref())
                .await
            {
                Ok((next_stream, next_data)) => {
                    market_data_stream = next_stream;
                    market_data_client = next_data;
                }
                Err(error) => {
                    trace_market_data_stream_event_if_current(
                        &stream_health,
                        MarketDataStreamEventInput {
                            stage: "stream_supervisor_reconnect_failed",
                            task_key: &task_key,
                            stream_kind: kind.name(),
                            instrument_count,
                            status: None,
                            reason: error.to_string(),
                            delay_ms: None,
                            attempt: reconnect_attempt.load(Ordering::Relaxed),
                        },
                    );
                }
            }
        }
        let mut attempt = reconnect_attempt.load(Ordering::Relaxed);
        let mut isolated_subscription_tasks = CancelTasksOnDrop::default();
        let initial_bar_watermarks = snapshot_bar_watermarks(&bar_watermarks);
        let mut continuity = continuity_from_bar_watermarks(&kind, &initial_bar_watermarks);
        // Never let historical recovery prevent the real-time stream from opening. The broker
        // subscription acknowledgement establishes transport readiness first; recovery then runs
        // under the shared request limiter while the open HTTP/2 stream buffers live messages.
        let mut pending_recovery = Some(RecoveryCause::Startup);
        let mut has_permanent_bar_rejection = false;
        loop {
            let _reconnect_trigger = match market_data_stream
                .market_data_server_side_stream(request.clone())
                .await
            {
                Ok(response) => {
                    let mut stream = response.into_inner();
                    let mut subscription_ready = false;
                    let mut pre_ack_messages = VecDeque::new();
                    let mut check_at = next_candle_check();
                    loop {
                        // Keep the same receive and idle deadline across candle checks. A
                        // successful unary RPC is not evidence that the stream is alive.
                        let idle_deadline =
                            tokio::time::Instant::now() + config.market_data_stream_idle_timeout;
                        let receive = next_stream_message_with_idle_timeout(
                            stream.message(),
                            config.market_data_stream_idle_timeout,
                        );
                        tokio::pin!(receive);
                        let message = loop {
                            tokio::select! {
                                message = &mut receive => break message,
                                () = tokio::time::sleep_until(check_at),
                                    if subscription_ready && matches!(kind, TbankStreamKind::Bars { .. }) => {
                                    // As on ACK, serialize publication with the stream so a
                                    // backfill cannot overtake or duplicate an incoming bar.
                                    let check = reconnect_catch_up_bars(
                                        RecoveryCause::Periodic(Utc::now()), &task_key, &kind,
                                        &mut market_data_client, &bar_watermarks,
                                        &bar_continuity_key_overrides, timestamp_mode,
                                        &sender, &mut continuity, instrument_count, &config,
                                        &historical_request_limiter, &instrument_metadata,
                                        &stream_health, true,
                                    );
                                    // Bound the time spent buffering live data during an outage.
                                    // Unfinished instruments keep their old cursor and retry.
                                    let deadline = idle_deadline.min(tokio::time::Instant::now() + Duration::from_secs(40));
                                    if tokio::time::timeout_at(deadline, check).await.is_err() {
                                        tracing::warn!(task_key, "periodic candle check timed out");
                                    }
                                    check_at = next_candle_check();
                                }
                            }
                        };
                        match message {
                            StreamMessageOutcome::Message(response) => {
                                if !stream_health.is_current_task_key(&task_key) {
                                    // The supervisor may have completed a receive concurrently
                                    // with unsubscribe/replacement. Its ownership lease is gone,
                                    // so it must not process the response or spawn retry children.
                                    continue;
                                }
                                let received_at = now_unix_nanos();
                                let message_sequence =
                                    message_sequence_counter.fetch_add(1, Ordering::Relaxed);
                                let subscription_ack =
                                    is_market_data_subscription_ack(&response, &kind);
                                if let Err(rejection) =
                                    validate_market_data_subscription_ack(&response, &kind)
                                {
                                    if !rejection.is_partial()
                                        && rejection.has_mixed_retryability()
                                        && matches!(kind, TbankStreamKind::Bars { .. })
                                    {
                                        has_permanent_bar_rejection |=
                                            mark_permanent_bar_rejections(
                                                &task_key,
                                                &kind,
                                                &rejection,
                                                &bar_continuity_key_overrides,
                                                &stream_health,
                                            );
                                        if let Some(candles_request) =
                                            request.subscribe_candles_request.as_mut()
                                        {
                                            candles_request.instruments.retain(|instrument| {
                                                !rejection.failures.iter().any(|failure| {
                                                    !failure.retryable
                                                        && failure.instrument_uid
                                                            == instrument.instrument_id
                                                })
                                            });
                                        }
                                        if let TbankStreamKind::Bars { bar_types } = &mut kind {
                                            for failure in rejection
                                                .failures
                                                .iter()
                                                .filter(|failure| !failure.retryable)
                                            {
                                                bar_types.remove(&failure.instrument_uid);
                                            }
                                        }
                                        instrument_count = kind.instrument_count();
                                        trace_market_data_stream_event_if_current(
                                            &stream_health,
                                            MarketDataStreamEventInput {
                                                stage: "subscription_rejection_partitioned",
                                                task_key: &task_key,
                                                stream_kind: kind.name(),
                                                instrument_count,
                                                status: None,
                                                reason: rejection.reason.clone(),
                                                delay_ms: None,
                                                attempt,
                                            },
                                        );
                                        break ReconnectTrigger::SubscriptionRejected;
                                    }
                                    if rejection.is_partial()
                                        && matches!(kind, TbankStreamKind::Bars { .. })
                                    {
                                        has_permanent_bar_rejection |=
                                            mark_permanent_bar_rejections(
                                                &task_key,
                                                &kind,
                                                &rejection,
                                                &bar_continuity_key_overrides,
                                                &stream_health,
                                            );
                                        let reason = rejection.reason.clone();
                                        tracing::warn!(
                                            task_key = task_key.as_str(),
                                            %reason,
                                            "T-Bank partially rejected a batched candle subscription; preserving accepted instruments"
                                        );
                                        trace_market_data_stream_event_if_current(
                                            &stream_health,
                                            MarketDataStreamEventInput {
                                                stage: "subscription_partially_rejected",
                                                task_key: &task_key,
                                                stream_kind: kind.name(),
                                                instrument_count,
                                                status: None,
                                                reason: reason.clone(),
                                                delay_ms: None,
                                                attempt,
                                            },
                                        );

                                        let failed_bar_types = match &kind {
                                            TbankStreamKind::Bars { bar_types } => rejection
                                                .failures
                                                .iter()
                                                .filter_map(|failure| {
                                                    bar_types
                                                        .get(&failure.instrument_uid)
                                                        .copied()
                                                        .map(|bar_type| (failure.clone(), bar_type))
                                                })
                                                .collect::<Vec<_>>(),
                                            _ => Vec::new(),
                                        };
                                        if let Some(candles_request) =
                                            request.subscribe_candles_request.as_mut()
                                        {
                                            candles_request.instruments.retain(|instrument| {
                                                !rejection.failures.iter().any(|failure| {
                                                    failure.instrument_uid
                                                        == instrument.instrument_id
                                                })
                                            });
                                        }
                                        if let TbankStreamKind::Bars { bar_types } = &mut kind {
                                            for failure in &rejection.failures {
                                                bar_types.remove(&failure.instrument_uid);
                                            }
                                        }
                                        instrument_count = kind.instrument_count();

                                        for (failure, bar_type) in failed_bar_types {
                                            if !failure.retryable {
                                                continue;
                                            }

                                            let (
                                                isolated_task_key,
                                                isolated_request,
                                                isolated_kind,
                                                isolated_continuity_keys,
                                            ) = isolated_retryable_bar_stream(
                                                &task_key,
                                                &failure.instrument_uid,
                                                bar_type,
                                            );
                                            let isolated_stream_kind = isolated_kind.name();
                                            let isolated_cancellation = TaskCancellation::new();
                                            let task_cancellation = isolated_cancellation.clone();
                                            let spawned = stream_health.spawn_child_if_current(
                                                &task_key,
                                                &isolated_task_key,
                                                &task_spawner,
                                                |spawner| {
                                                    trace_market_data_stream_event(
                                                        &stream_health,
                                                        MarketDataStreamEventInput {
                                                            stage: "subscription_retry_isolated",
                                                            task_key: &isolated_task_key,
                                                            stream_kind: isolated_stream_kind,
                                                            instrument_count: 1,
                                                            status: None,
                                                            reason: failure.reason,
                                                            delay_ms: None,
                                                            attempt,
                                                        },
                                                        Vec::new(),
                                                    );
                                                    let future = run_market_data_stream(
                                                        MarketDataStreamContext {
                                                            session: session.clone(),
                                                            market_data_stream: market_data_stream
                                                                .clone(),
                                                            market_data_client: market_data_client
                                                                .clone(),
                                                            sender: sender.clone(),
                                                            request: isolated_request,
                                                            kind: isolated_kind,
                                                            config: config.clone(),
                                                            credentials: Arc::clone(&credentials),
                                                            historical_request_limiter:
                                                                historical_request_limiter.clone(),
                                                            instrument_metadata:
                                                                instrument_metadata.clone(),
                                                            task_key: isolated_task_key.clone(),
                                                            bar_watermarks: bar_watermarks.clone(),
                                                            bar_continuity_key_overrides:
                                                                isolated_continuity_keys,
                                                            reconnect_attempt: Arc::new(
                                                                AtomicU32::new(0),
                                                            ),
                                                            message_sequence:
                                                                message_sequence_counter.clone(),
                                                            stream_health: stream_health.clone(),
                                                            task_spawner: spawner.clone(),
                                                            session_cancellation: session_cancellation
                                                                .clone(),
                                                        },
                                                    );
                                                    spawn_task_in_scoped_generation(
                                                        spawner,
                                                        session_cancellation.clone(),
                                                        "market-data-isolated-bar-retry",
                                                        task_cancellation,
                                                        future,
                                                    )
                                                },
                                            )
                                            .map_err(|error| {
                                                StreamWorkerExit::Permanent(format!(
                                                    "failed to admit isolated retry worker: {error}"
                                                ))
                                            })?;
                                            if !spawned {
                                                continue;
                                            }
                                            isolated_subscription_tasks.push_with_health_cleanup(
                                                isolated_cancellation,
                                                stream_health.clone(),
                                                isolated_task_key,
                                            );
                                        }
                                        if instrument_count == 0 {
                                            stream_health.mark_terminal(&task_key);
                                            return Err(StreamWorkerExit::Permanent(
                                                "all instruments in the stream group were rejected"
                                                    .to_string(),
                                            ));
                                        }
                                        let recovery_ready = recover_pending_bars_after_stream_ack(
                                            &mut pending_recovery,
                                            &task_key,
                                            &kind,
                                            &mut market_data_client,
                                            &bar_watermarks,
                                            &bar_continuity_key_overrides,
                                            timestamp_mode,
                                            &sender,
                                            &mut continuity,
                                            instrument_count,
                                            &config,
                                            &historical_request_limiter,
                                            &instrument_metadata,
                                            &stream_health,
                                            attempt,
                                            !has_permanent_bar_rejection,
                                        )
                                        .await;
                                        if !recovery_ready {
                                            stream_health.mark_reconnecting(&task_key);
                                            break ReconnectTrigger::RecoveryFailed;
                                        }
                                        if !has_permanent_bar_rejection {
                                            stream_health.mark_operational(&task_key);
                                        }
                                        if !subscription_ready {
                                            check_at = next_candle_check();
                                        }
                                        subscription_ready = true;
                                        drain_pre_ack_messages(
                                            &mut pre_ack_messages,
                                            &sender,
                                            &kind,
                                            &instrument_metadata,
                                            &bar_watermarks,
                                            timestamp_mode,
                                            &task_key,
                                            &stream_health,
                                            &bar_continuity_key_overrides,
                                            &mut continuity,
                                            &mut attempt,
                                        );
                                        reconnect_attempt.store(attempt, Ordering::Relaxed);
                                        continue;
                                    }
                                    let reason = rejection.reason.clone();
                                    tracing::error!(
                                        task_key = task_key.as_str(),
                                        %reason,
                                        "T-Bank rejected market data subscription"
                                    );
                                    trace_market_data_stream_event_if_current(
                                        &stream_health,
                                        MarketDataStreamEventInput {
                                            stage: "subscription_rejected",
                                            task_key: &task_key,
                                            stream_kind: kind.name(),
                                            instrument_count,
                                            status: None,
                                            reason: reason.clone(),
                                            delay_ms: None,
                                            attempt,
                                        },
                                    );
                                    if !rejection.retryable {
                                        mark_permanent_bar_rejections(
                                            &task_key,
                                            &kind,
                                            &rejection,
                                            &bar_continuity_key_overrides,
                                            &stream_health,
                                        );
                                        tracing::error!(
                                            task_key = task_key.as_str(),
                                            %reason,
                                            "T-Bank market data subscription was permanently rejected"
                                        );
                                        trace_market_data_stream_event_if_current(
                                            &stream_health,
                                            MarketDataStreamEventInput {
                                                stage: "subscription_permanently_rejected",
                                                task_key: &task_key,
                                                stream_kind: kind.name(),
                                                instrument_count,
                                                status: None,
                                                reason: reason.clone(),
                                                delay_ms: None,
                                                attempt,
                                            },
                                        );
                                        stream_health.mark_terminal(&task_key);
                                        return Err(StreamWorkerExit::Permanent(reason));
                                    }
                                    break ReconnectTrigger::SubscriptionRejected;
                                }
                                if subscription_ack {
                                    let recovery_ready = recover_pending_bars_after_stream_ack(
                                        &mut pending_recovery,
                                        &task_key,
                                        &kind,
                                        &mut market_data_client,
                                        &bar_watermarks,
                                        &bar_continuity_key_overrides,
                                        timestamp_mode,
                                        &sender,
                                        &mut continuity,
                                        instrument_count,
                                        &config,
                                        &historical_request_limiter,
                                        &instrument_metadata,
                                        &stream_health,
                                        attempt,
                                        !has_permanent_bar_rejection,
                                    )
                                    .await;
                                    if !recovery_ready {
                                        stream_health.mark_reconnecting(&task_key);
                                        break ReconnectTrigger::RecoveryFailed;
                                    }
                                    if !has_permanent_bar_rejection {
                                        stream_health.mark_operational(&task_key);
                                    }
                                    if !subscription_ready {
                                        check_at = next_candle_check();
                                    }
                                    subscription_ready = true;
                                    drain_pre_ack_messages(
                                        &mut pre_ack_messages,
                                        &sender,
                                        &kind,
                                        &instrument_metadata,
                                        &bar_watermarks,
                                        timestamp_mode,
                                        &task_key,
                                        &stream_health,
                                        &bar_continuity_key_overrides,
                                        &mut continuity,
                                        &mut attempt,
                                    );
                                    reconnect_attempt.store(attempt, Ordering::Relaxed);
                                }
                                if !subscription_ready {
                                    if is_usable_market_data_response(&response, &kind) {
                                        if pre_ack_messages.len() >= MAX_PRE_ACK_MESSAGES {
                                            let reason = format!(
                                                "pre-ack market data buffer reached {MAX_PRE_ACK_MESSAGES} messages"
                                            );
                                            tracing::warn!(
                                                task_key = task_key.as_str(),
                                                buffered = pre_ack_messages.len(),
                                                "T-Bank pre-ack market data buffer is full"
                                            );
                                            trace_market_data_stream_event_if_current(
                                                &stream_health,
                                                MarketDataStreamEventInput {
                                                    stage: "pre_ack_buffer_overflow",
                                                    task_key: &task_key,
                                                    stream_kind: kind.name(),
                                                    instrument_count,
                                                    status: None,
                                                    reason,
                                                    delay_ms: None,
                                                    attempt,
                                                },
                                            );
                                            break ReconnectTrigger::PreAckBufferOverflow;
                                        }
                                        if pre_ack_messages.is_empty() {
                                            trace_market_data_stream_event_if_current(
                                                &stream_health,
                                                MarketDataStreamEventInput {
                                                    stage: "message_buffered_before_subscription_ack",
                                                    task_key: &task_key,
                                                    stream_kind: kind.name(),
                                                    instrument_count,
                                                    status: None,
                                                    reason: "buffering market data until broker subscription acknowledgement"
                                                        .to_string(),
                                                    delay_ms: None,
                                                    attempt,
                                                },
                                            );
                                        }
                                        pre_ack_messages.push_back((
                                            response,
                                            received_at,
                                            message_sequence,
                                        ));
                                    }
                                    continue;
                                }
                                publish_ready_market_data_response(
                                    &sender,
                                    response,
                                    &kind,
                                    &instrument_metadata,
                                    &bar_watermarks,
                                    timestamp_mode,
                                    received_at,
                                    &task_key,
                                    &stream_health,
                                    &bar_continuity_key_overrides,
                                    &mut continuity,
                                    &mut attempt,
                                    message_sequence,
                                );
                                reconnect_attempt.store(attempt, Ordering::Relaxed);
                            }
                            StreamMessageOutcome::Closed => {
                                stream_health.mark_reconnecting(&task_key);
                                tracing::warn!(
                                    task_key = task_key.as_str(),
                                    "T-Bank market data stream closed by server"
                                );
                                trace_market_data_stream_event_if_current(
                                    &stream_health,
                                    MarketDataStreamEventInput {
                                        stage: "stream_closed_by_server",
                                        task_key: &task_key,
                                        stream_kind: kind.name(),
                                        instrument_count,
                                        status: None,
                                        reason: "server closed stream".to_string(),
                                        delay_ms: None,
                                        attempt,
                                    },
                                );
                                break ReconnectTrigger::StreamClosed;
                            }
                            StreamMessageOutcome::Error(error) => {
                                stream_health.mark_reconnecting(&task_key);
                                tracing::warn!(
                                    %error,
                                    task_key = task_key.as_str(),
                                    "T-Bank market data stream closed with error"
                                );
                                trace_market_data_stream_event_if_current(
                                    &stream_health,
                                    MarketDataStreamEventInput {
                                        stage: "stream_closed_error",
                                        task_key: &task_key,
                                        stream_kind: kind.name(),
                                        instrument_count,
                                        status: Some(format!("{:?}", error.code())),
                                        reason: error.to_string(),
                                        delay_ms: None,
                                        attempt,
                                    },
                                );
                                if let Some(exit) = permanent_stream_status(&error) {
                                    return Err(exit);
                                }
                                match reconnect_market_data_clients(
                                    &config,
                                    Arc::clone(&credentials),
                                    session.as_ref(),
                                )
                                .await
                                {
                                    Ok((next_stream, next_data)) => {
                                        market_data_stream = next_stream;
                                        market_data_client = next_data;
                                    }
                                    Err(reconnect_error) => tracing::warn!(
                                        %reconnect_error,
                                        task_key = task_key.as_str(),
                                        "failed to recreate T-Bank market data clients"
                                    ),
                                }
                                break ReconnectTrigger::StreamError;
                            }
                            StreamMessageOutcome::IdleTimeout => {
                                stream_health.mark_reconnecting(&task_key);
                                let reason = market_data_stream_idle_timeout_reason(
                                    config.market_data_stream_idle_timeout,
                                );
                                tracing::warn!(
                                    task_key = task_key.as_str(),
                                    timeout_ms = config.market_data_stream_idle_timeout.as_millis(),
                                    "T-Bank market data stream idle timeout"
                                );
                                trace_market_data_stream_event_if_current(
                                    &stream_health,
                                    MarketDataStreamEventInput {
                                        stage: "stream_idle_timeout",
                                        task_key: &task_key,
                                        stream_kind: kind.name(),
                                        instrument_count,
                                        status: None,
                                        reason: reason.clone(),
                                        delay_ms: None,
                                        attempt,
                                    },
                                );
                                let trigger = match reconnect_market_data_clients(
                                    &config,
                                    Arc::clone(&credentials),
                                    session.as_ref(),
                                )
                                .await
                                {
                                    Ok((next_stream, next_data)) => {
                                        market_data_stream = next_stream;
                                        market_data_client = next_data;
                                        ReconnectTrigger::IdleTimeout
                                    }
                                    Err(reconnect_error) => {
                                        tracing::warn!(
                                            %reconnect_error,
                                            task_key = task_key.as_str(),
                                            "failed to recreate T-Bank market data clients after idle timeout"
                                        );
                                        ReconnectTrigger::IdleTimeoutReconnectFailed
                                    }
                                };
                                break trigger;
                            }
                        }
                    }
                }
                Err(error) => {
                    stream_health.mark_reconnecting(&task_key);
                    tracing::warn!(
                        %error,
                        task_key = task_key.as_str(),
                        "failed to open T-Bank market data stream"
                    );
                    trace_market_data_stream_event_if_current(
                        &stream_health,
                        MarketDataStreamEventInput {
                            stage: "open_failed",
                            task_key: &task_key,
                            stream_kind: kind.name(),
                            instrument_count,
                            status: Some(format!("{:?}", error.code())),
                            reason: error.to_string(),
                            delay_ms: None,
                            attempt,
                        },
                    );
                    if let Some(exit) = permanent_stream_status(&error) {
                        return Err(exit);
                    }
                    match reconnect_market_data_clients(
                        &config,
                        Arc::clone(&credentials),
                        session.as_ref(),
                    )
                    .await
                    {
                        Ok((next_stream, next_data)) => {
                            market_data_stream = next_stream;
                            market_data_client = next_data;
                        }
                        Err(reconnect_error) => tracing::warn!(
                            %reconnect_error,
                            task_key = task_key.as_str(),
                            "failed to recreate T-Bank market data clients after open failure"
                        ),
                    }
                    ReconnectTrigger::OpenFailed
                }
            };
            // Every new broker acknowledgement must cross the continuity barrier. The previous
            // interval gate allowed a fast disconnect/reconnect to publish live bars without
            // checking the gap; the shared recovery coordinator already bounds duplicate work.
            stream_health.mark_reconnecting(&task_key);
            pending_recovery = Some(RecoveryCause::Reconnect);
            reconnect_attempt.store(attempt, Ordering::Relaxed);
            if !wait_for_market_data_reconnect(MarketDataReconnectContext {
                task_key: &task_key,
                kind: &kind,
                instrument_count,
                config: &config,
                attempt: &reconnect_attempt,
                stream_health: &stream_health,
                reason: "reopening T-Bank market data stream after disconnect",
                exhausted_stage: "stream_reconnect_exhausted",
            })
            .await
            {
                // Retryable instruments removed from `request` and `kind` are owned by the
                // isolated supervisors. Reconnect-budget exhaustion is recoverable for the
                // parent, so keep those supervisors alive while this owner re-arms its probe.
                // The owner cancellation scope keeps isolated retries alive until teardown.
                let catch_up = reconnect_catch_up_bars(
                    RecoveryCause::Reconnect,
                    &task_key,
                    &kind,
                    &mut market_data_client,
                    &bar_watermarks,
                    &bar_continuity_key_overrides,
                    timestamp_mode,
                    &sender,
                    &mut continuity,
                    instrument_count,
                    &config,
                    &historical_request_limiter,
                    &instrument_metadata,
                    &stream_health,
                    false,
                )
                .await;
                tracing::warn!(
                    task_key = task_key.as_str(),
                    checked = catch_up.checked,
                    backfilled = catch_up.backfilled,
                    failed = catch_up.failed,
                    "T-Bank reconnect budget exhausted; bounded historical recovery completed before probe"
                );
                tokio::time::sleep(crate::grpc::retry::backoff_duration(
                    &config.reconnect_policy,
                    config.max_market_data_reconnect_attempts,
                ))
                .await;
                if let Ok((next_stream, next_data)) = reconnect_market_data_clients(
                    &config,
                    Arc::clone(&credentials),
                    session.as_ref(),
                )
                .await
                {
                    market_data_stream = next_stream;
                    market_data_client = next_data;
                }
                reconnect_attempt.store(0, Ordering::Release);
                attempt = 0;
                pending_recovery = Some(RecoveryCause::Reconnect);
                continue;
            }
            attempt = reconnect_attempt.load(Ordering::Relaxed);
        }
    })
}

struct MarketDataReconnectContext<'a> {
    task_key: &'a str,
    kind: &'a TbankStreamKind,
    instrument_count: usize,
    config: &'a TbankDataClientConfig,
    attempt: &'a AtomicU32,
    stream_health: &'a MarketDataStreamHealth,
    reason: &'a str,
    exhausted_stage: &'a str,
}

async fn wait_for_market_data_reconnect(context: MarketDataReconnectContext<'_>) -> bool {
    let MarketDataReconnectContext {
        task_key,
        kind,
        instrument_count,
        config,
        attempt,
        stream_health,
        reason,
        exhausted_stage,
    } = context;
    let mut next_attempt = attempt.load(Ordering::Relaxed);
    let Some(schedule) = plan_next_market_data_reconnect(
        &config.reconnect_policy,
        config.max_market_data_reconnect_attempts,
        &mut next_attempt,
    ) else {
        attempt.store(next_attempt, Ordering::Relaxed);
        tracing::error!(
            task_key,
            attempt = next_attempt,
            "T-Bank market data reconnect retry budget exhausted"
        );
        trace_market_data_stream_event_if_current(
            stream_health,
            MarketDataStreamEventInput {
                stage: exhausted_stage,
                task_key,
                stream_kind: kind.name(),
                instrument_count,
                status: None,
                reason: "market data reconnect retry budget exhausted".to_string(),
                delay_ms: None,
                attempt: next_attempt,
            },
        );
        return false;
    };
    attempt.store(next_attempt, Ordering::Relaxed);
    trace_market_data_stream_event_if_current(
        stream_health,
        MarketDataStreamEventInput {
            stage: "reconnect_scheduled",
            task_key,
            stream_kind: kind.name(),
            instrument_count,
            status: None,
            reason: reason.to_string(),
            delay_ms: Some(schedule.delay.as_millis()),
            attempt: schedule.attempt,
        },
    );
    tracing::warn!(
        task_key,
        delay_ms = schedule.delay.as_millis(),
        attempt = schedule.attempt,
        %reason,
        "reopening T-Bank market data stream after disconnect"
    );
    tokio::time::sleep(schedule.delay).await;
    true
}

fn reset_reconnect_attempt_if_usable(usable: bool, attempt: &mut u32) -> bool {
    if !usable {
        return false;
    }
    *attempt = 0;
    true
}

fn is_usable_market_data_response(response: &MarketDataResponse, kind: &TbankStreamKind) -> bool {
    match (response.payload.as_ref(), kind) {
        (
            Some(market_data_response::Payload::Candle(candle)),
            TbankStreamKind::Bars { bar_types },
        ) => bar_types.contains_key(&candle.instrument_uid),
        (
            Some(market_data_response::Payload::Trade(trade)),
            TbankStreamKind::Trades { instrument_uid, .. },
        ) => trade.instrument_uid == *instrument_uid,
        (
            Some(market_data_response::Payload::Orderbook(orderbook)),
            TbankStreamKind::Quotes { instrument_ids },
        ) => instrument_ids.contains_key(&orderbook.instrument_uid),
        (
            Some(market_data_response::Payload::Orderbook(orderbook)),
            TbankStreamKind::CustomBooks { subscriptions },
        ) => subscriptions.iter().any(|(key, instrument_uid)| {
            orderbook.instrument_uid == *instrument_uid
                && orderbook.depth == key.depth
                && orderbook.order_book_type == key.source.broker_type()
        }),
        (
            Some(market_data_response::Payload::Orderbook(orderbook)),
            TbankStreamKind::BookDepth { instrument_uid, .. },
        ) => orderbook.instrument_uid == *instrument_uid,
        _ => false,
    }
}

fn is_market_data_subscription_ack(response: &MarketDataResponse, kind: &TbankStreamKind) -> bool {
    if let TbankStreamKind::CustomBooks { subscriptions } = kind {
        return matches!(response.payload.as_ref(), Some(market_data_response::Payload::SubscribeOrderBookResponse(ack))
            if ack.order_book_subscriptions.iter().any(|ack| subscriptions.iter().any(|(key, instrument_uid)| ack.instrument_uid == *instrument_uid && ack.depth == key.depth && ack.order_book_type == key.source.broker_type())));
    }
    matches!(
        (response.payload.as_ref(), kind),
        (
            Some(market_data_response::Payload::SubscribeCandlesResponse(_)),
            TbankStreamKind::Bars { .. }
        ) | (
            Some(market_data_response::Payload::SubscribeTradesResponse(_)),
            TbankStreamKind::Trades { .. }
        ) | (
            Some(market_data_response::Payload::SubscribeOrderBookResponse(_)),
            TbankStreamKind::Quotes { .. } | TbankStreamKind::BookDepth { .. }
        )
    )
}

#[allow(clippy::too_many_arguments)]
async fn recover_pending_bars_after_stream_ack(
    pending_recovery: &mut Option<RecoveryCause>,
    task_key: &str,
    kind: &TbankStreamKind,
    market_data_client: &mut MarketDataClient,
    bar_watermarks: &SharedBarWatermarks,
    bar_continuity_key_overrides: &HashMap<String, String>,
    timestamp_mode: crate::config::TbankCandleTimestampMode,
    sender: &EventSender<DataEvent>,
    continuity: &mut HashMap<String, BarContinuityTracker>,
    instrument_count: usize,
    config: &TbankDataClientConfig,
    historical_request_limiter: &HistoricalRequestLimiter,
    instrument_metadata: &SharedInstrumentMetadata,
    stream_health: &MarketDataStreamHealth,
    attempt: u32,
    publish_stream_ready: bool,
) -> bool {
    if !stream_health.is_current_task_key(task_key) {
        return true;
    }
    trace_market_data_stream_event_if_current(
        stream_health,
        MarketDataStreamEventInput {
            stage: "stream_subscription_acked",
            task_key,
            stream_kind: kind.name(),
            instrument_count,
            status: None,
            reason: "broker acknowledged the active market data subscription".to_string(),
            delay_ms: None,
            attempt,
        },
    );

    let Some(cause) = pending_recovery.take() else {
        if publish_stream_ready {
            trace_market_data_stream_event_if_current(
                stream_health,
                MarketDataStreamEventInput {
                    stage: "stream_ready",
                    task_key,
                    stream_kind: kind.name(),
                    instrument_count,
                    status: None,
                    reason: "broker acknowledgement did not require historical recovery"
                        .to_string(),
                    delay_ms: None,
                    attempt,
                },
            );
        }
        return true;
    };
    let catch_up = reconnect_catch_up_bars(
        cause,
        task_key,
        kind,
        market_data_client,
        bar_watermarks,
        bar_continuity_key_overrides,
        timestamp_mode,
        sender,
        continuity,
        instrument_count,
        config,
        historical_request_limiter,
        instrument_metadata,
        stream_health,
        true,
    )
    .await;
    if !stream_health.is_current_task_key(task_key) {
        return true;
    }
    if catch_up.backfilled > 0 {
        tracing::info!(
            task_key,
            recovery_cause = cause.as_str(),
            backfilled = catch_up.backfilled,
            "T-Bank GetCandles caught up bars after stream acknowledgement"
        );
    }
    if catch_up.failed > 0 {
        trace_market_data_stream_event_if_current(
            stream_health,
            MarketDataStreamEventInput {
                stage: "stream_recovery_failed",
                task_key,
                stream_kind: kind.name(),
                instrument_count,
                status: None,
                reason: format!("{} instruments failed historical recovery", catch_up.failed),
                delay_ms: None,
                attempt,
            },
        );
        tracing::warn!(
            task_key,
            recovery_cause = cause.as_str(),
            failed = catch_up.failed,
            "T-Bank stream remains active while incomplete candle recovery waits for a future reconnect"
        );
        return false;
    }
    if publish_stream_ready {
        trace_market_data_stream_event_if_current(
            stream_health,
            MarketDataStreamEventInput {
                stage: "stream_ready",
                task_key,
                stream_kind: kind.name(),
                instrument_count,
                status: None,
                reason: "subscription gap recovery completed after broker acknowledgement"
                    .to_string(),
                delay_ms: None,
                attempt,
            },
        );
    }
    true
}

fn bar_continuity_key(group: &str, instrument_uid: &str) -> String {
    format!("{group}:instrument:{instrument_uid}")
}

fn bar_continuity_key_with_overrides(
    group: &str,
    instrument_uid: &str,
    overrides: &HashMap<String, String>,
) -> String {
    overrides
        .get(instrument_uid)
        .cloned()
        .unwrap_or_else(|| bar_continuity_key(group, instrument_uid))
}

fn mark_permanent_bar_rejections(
    group: &str,
    kind: &TbankStreamKind,
    rejection: &SubscriptionAckRejection,
    bar_continuity_key_overrides: &HashMap<String, String>,
    stream_health: &MarketDataStreamHealth,
) -> bool {
    let TbankStreamKind::Bars { bar_types } = kind else {
        return false;
    };

    let mut found = false;
    for failure in rejection
        .failures
        .iter()
        .filter(|failure| !failure.retryable)
    {
        if !bar_types.contains_key(&failure.instrument_uid) {
            continue;
        }
        found = true;
        stream_health.mark_non_operational(group);
        let continuity_key = bar_continuity_key_with_overrides(
            group,
            &failure.instrument_uid,
            bar_continuity_key_overrides,
        );
        publish_candle_readiness_if_current(
            stream_health,
            TbankCandleReadinessState::Failed,
            &continuity_key,
            &failure.instrument_uid,
            None,
            format!(
                "T-Bank candle subscription permanently rejected: {}",
                failure.reason
            ),
        );
    }
    found
}

// Allow the broker to deliver completed live bars before checking sparse instruments.
// Recompute from UTC after each pass instead of accumulating timer drift.
fn next_candle_check() -> tokio::time::Instant {
    let now = Utc::now().timestamp_millis();
    let delay = 60_000 - (now - 5_000).rem_euclid(60_000);
    tokio::time::Instant::now() + Duration::from_millis(delay as u64)
}

fn latest_closed_minute_bar_ts_event(now: chrono::DateTime<Utc>) -> i128 {
    let nanos =
        i128::from(now.timestamp()) * 1_000_000_000 + i128::from(now.timestamp_subsec_nanos());
    nanos - nanos.rem_euclid(ONE_MINUTE_NANOS)
}

#[derive(Debug, Default, Clone, Copy)]
struct ReconnectCatchUpOutcome {
    checked: usize,
    backfilled: usize,
    failed: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconnectTrigger {
    OpenFailed,
    SubscriptionRejected,
    StreamClosed,
    StreamError,
    IdleTimeout,
    IdleTimeoutReconnectFailed,
    PreAckBufferOverflow,
    RecoveryFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReconnectSchedule {
    attempt: u32,
    delay: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SubscriptionAckRejection {
    reason: String,
    retryable: bool,
    acknowledged_count: usize,
    failures: Vec<SubscriptionFailure>,
}

impl SubscriptionAckRejection {
    fn is_partial(&self) -> bool {
        self.acknowledged_count > self.failures.len()
    }

    fn has_mixed_retryability(&self) -> bool {
        self.failures.iter().any(|failure| failure.retryable)
            && self.failures.iter().any(|failure| !failure.retryable)
    }
}

fn validate_market_data_subscription_ack(
    response: &MarketDataResponse,
    kind: &TbankStreamKind,
) -> std::result::Result<(), SubscriptionAckRejection> {
    let (failures, acknowledged_count) = match (response.payload.as_ref(), kind) {
        (
            Some(market_data_response::Payload::SubscribeCandlesResponse(response)),
            TbankStreamKind::Bars { bar_types },
        ) => (
            response
                .candles_subscriptions
                .iter()
                .filter(|subscription| bar_types.contains_key(&subscription.instrument_uid))
                .filter_map(|subscription| {
                    subscription_failure(
                        subscription.instrument_uid.as_str(),
                        subscription.subscription_status,
                    )
                })
                .collect::<Vec<_>>(),
            response
                .candles_subscriptions
                .iter()
                .filter(|subscription| bar_types.contains_key(&subscription.instrument_uid))
                .count(),
        ),
        (
            Some(market_data_response::Payload::SubscribeTradesResponse(response)),
            TbankStreamKind::Trades { instrument_uid, .. },
        ) => (
            response
                .trade_subscriptions
                .iter()
                .filter(|subscription| subscription.instrument_uid == *instrument_uid)
                .filter_map(|subscription| {
                    subscription_failure(
                        subscription.instrument_uid.as_str(),
                        subscription.subscription_status,
                    )
                })
                .collect::<Vec<_>>(),
            response
                .trade_subscriptions
                .iter()
                .filter(|subscription| subscription.instrument_uid == *instrument_uid)
                .count(),
        ),
        (
            Some(market_data_response::Payload::SubscribeOrderBookResponse(response)),
            TbankStreamKind::Quotes { instrument_ids },
        ) => (
            response
                .order_book_subscriptions
                .iter()
                .filter(|subscription| instrument_ids.contains_key(&subscription.instrument_uid))
                .filter_map(|subscription| {
                    subscription_failure(
                        subscription.instrument_uid.as_str(),
                        subscription.subscription_status,
                    )
                })
                .collect::<Vec<_>>(),
            response
                .order_book_subscriptions
                .iter()
                .filter(|subscription| instrument_ids.contains_key(&subscription.instrument_uid))
                .count(),
        ),
        (
            Some(market_data_response::Payload::SubscribeOrderBookResponse(response)),
            TbankStreamKind::CustomBooks { subscriptions },
        ) => {
            let mut failures = Vec::new();
            let mut acknowledged_count = 0;
            for (key, instrument_uid) in subscriptions {
                let matching = response
                    .order_book_subscriptions
                    .iter()
                    .find(|subscription| {
                        subscription.instrument_uid == *instrument_uid
                            && subscription.depth == key.depth
                            && subscription.order_book_type == key.source.broker_type()
                    });
                if let Some(subscription) = matching {
                    acknowledged_count += 1;
                    if let Some(mut failure) = subscription_failure(
                        &subscription.instrument_uid,
                        subscription.subscription_status,
                    ) {
                        failure.reason = format!(
                            "{} source={} depth={}",
                            failure.reason,
                            key.source.as_str(),
                            key.depth
                        );
                        failures.push(failure);
                    }
                } else {
                    failures.push(SubscriptionFailure {
                        instrument_uid: instrument_uid.clone(),
                        reason: format!(
                            "missing order-book subscription acknowledgement: instrument_uid={instrument_uid} source={} depth={}",
                            key.source.as_str(),
                            key.depth
                        ),
                        retryable: true,
                    });
                }
            }
            (failures, acknowledged_count)
        }
        (
            Some(market_data_response::Payload::SubscribeOrderBookResponse(response)),
            TbankStreamKind::BookDepth { instrument_uid, .. },
        ) => (
            response
                .order_book_subscriptions
                .iter()
                .filter(|subscription| subscription.instrument_uid == *instrument_uid)
                .filter_map(|subscription| {
                    subscription_failure(
                        subscription.instrument_uid.as_str(),
                        subscription.subscription_status,
                    )
                })
                .collect::<Vec<_>>(),
            response
                .order_book_subscriptions
                .iter()
                .filter(|subscription| subscription.instrument_uid == *instrument_uid)
                .count(),
        ),
        _ => return Ok(()),
    };

    if failures.is_empty() {
        Ok(())
    } else {
        Err(SubscriptionAckRejection {
            reason: failures
                .iter()
                .map(|failure| failure.reason.as_str())
                .collect::<Vec<_>>()
                .join(", "),
            retryable: failures.iter().all(|failure| failure.retryable),
            acknowledged_count,
            failures,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SubscriptionFailure {
    instrument_uid: String,
    reason: String,
    retryable: bool,
}

fn isolated_retryable_bar_stream(
    parent_task_key: &str,
    instrument_uid: &str,
    bar_type: nautilus_model::data::BarType,
) -> (
    String,
    MarketDataServerSideStreamRequest,
    TbankStreamKind,
    HashMap<String, String>,
) {
    let task_key = format!("{parent_task_key}:retry:{instrument_uid}");
    let request = MarketDataServerSideStreamRequest {
        subscribe_candles_request: Some(SubscribeCandlesRequest {
            subscription_action: SubscriptionAction::Subscribe as i32,
            instruments: vec![CandleInstrument {
                instrument_id: instrument_uid.to_string(),
                interval: SubscriptionInterval::OneMinute as i32,
                ..CandleInstrument::default()
            }],
            waiting_close: true,
            candle_source_type: Some(get_candles_request::CandleSource::Exchange as i32),
        }),
        ..MarketDataServerSideStreamRequest::default()
    };
    let kind = TbankStreamKind::Bars {
        bar_types: HashMap::from([(instrument_uid.to_string(), bar_type)]),
    };
    let continuity_keys = HashMap::from([(
        instrument_uid.to_string(),
        bar_continuity_key(parent_task_key, instrument_uid),
    )]);
    (task_key, request, kind, continuity_keys)
}

fn subscription_failure(instrument_uid: &str, status: i32) -> Option<SubscriptionFailure> {
    let status = SubscriptionStatus::try_from(status).ok();
    if status == Some(SubscriptionStatus::Success) {
        return None;
    }
    let retryable = matches!(
        status,
        None | Some(SubscriptionStatus::Unspecified)
            | Some(SubscriptionStatus::InternalError)
            | Some(SubscriptionStatus::LimitIsExceeded)
            | Some(SubscriptionStatus::TooManyRequests)
    );
    Some(SubscriptionFailure {
        instrument_uid: instrument_uid.to_string(),
        reason: format!(
            "instrument_uid={instrument_uid} status={}",
            status
                .map(|status| status.as_str_name())
                .unwrap_or("SUBSCRIPTION_STATUS_UNKNOWN")
        ),
        retryable,
    })
}

fn plan_next_market_data_reconnect(
    reconnect_policy: &crate::config::TbankReconnectPolicy,
    max_attempts: u32,
    attempt: &mut u32,
) -> Option<ReconnectSchedule> {
    let scheduled_attempt = *attempt;
    *attempt = attempt.saturating_add(1);
    if *attempt >= max_attempts {
        return None;
    }
    Some(ReconnectSchedule {
        attempt: scheduled_attempt,
        delay: crate::grpc::retry::backoff_duration(reconnect_policy, scheduled_attempt),
    })
}

#[allow(clippy::too_many_arguments)]
async fn reconnect_catch_up_bars(
    cause: RecoveryCause,
    group: &str,
    kind: &TbankStreamKind,
    market_data_client: &mut MarketDataClient,
    bar_watermarks: &SharedBarWatermarks,
    bar_continuity_key_overrides: &HashMap<String, String>,
    timestamp_mode: crate::config::TbankCandleTimestampMode,
    sender: &EventSender<DataEvent>,
    continuity: &mut HashMap<String, BarContinuityTracker>,
    instrument_count: usize,
    config: &TbankDataClientConfig,
    request_limiter: &HistoricalRequestLimiter,
    instrument_metadata: &SharedInstrumentMetadata,
    stream_health: &MarketDataStreamHealth,
    publish_ready: bool,
) -> ReconnectCatchUpOutcome {
    if !stream_health.is_current_task_key(group) {
        return ReconnectCatchUpOutcome::default();
    }

    let TbankStreamKind::Bars { bar_types } = kind else {
        return ReconnectCatchUpOutcome::default();
    };

    let now = match cause {
        RecoveryCause::Periodic(at) => at,
        _ => Utc::now(),
    };
    let close = latest_closed_minute_bar_ts_event(now);
    let to_ts_event = match timestamp_mode {
        crate::config::TbankCandleTimestampMode::StartAsBarEnd => close,
        crate::config::TbankCandleTimestampMode::StartAsBarStart => close - ONE_MINUTE_NANOS,
    };
    let mut already_current = Vec::new();
    let mut jobs = Vec::new();
    for (instrument_uid, bar_type) in bar_types {
        let from_ts_event = match continuity
            .get(instrument_uid)
            .and_then(BarContinuityTracker::latest_seen)
        {
            Some(latest) => latest.saturating_add(ONE_MINUTE_NANOS),
            None => {
                let from = bar_watermarks
                    .lock()
                    .expect("market-data watermark lock")
                    .get(bar_type)
                    .and_then(|state| state.checking_from)
                    .or_else(|| matches!(cause, RecoveryCause::Periodic(_)).then_some(to_ts_event));
                let Some(from) = from else { continue };
                from
            }
        };
        let continuity_key =
            bar_continuity_key_with_overrides(group, instrument_uid, bar_continuity_key_overrides);
        if from_ts_event <= to_ts_event {
            if !stream_health.with_current_task_key(group, || {
                bar_watermarks
                    .lock()
                    .expect("market-data watermark lock")
                    .entry(*bar_type)
                    .or_default()
                    .checking_from
                    .get_or_insert(from_ts_event);
            }) {
                return ReconnectCatchUpOutcome::default();
            }
            jobs.push((
                instrument_uid.clone(),
                continuity_key,
                *bar_type,
                from_ts_event,
                to_ts_event,
            ));
        } else {
            already_current.push((instrument_uid.clone(), continuity_key));
        }
    }
    jobs.sort_by(|left, right| left.3.cmp(&right.3).then_with(|| left.0.cmp(&right.0)));
    already_current.sort_by(|left, right| left.0.cmp(&right.0));
    if jobs.is_empty() && already_current.is_empty() {
        // A missing baseline means there is no bounded gap to recover. Keep the transport
        // lifecycle independent from the first observation; the initial live candle or the
        // periodic candle poll establishes the baseline for a later reconnect recovery.
        return ReconnectCatchUpOutcome::default();
    }

    trace_market_data_stream_event_if_current(
        stream_health,
        MarketDataStreamEventInput {
            stage: cause.started_stage(),
            task_key: group,
            stream_kind: kind.name(),
            instrument_count,
            status: None,
            reason: format!(
                "recovering {} instruments via GetCandles after {}",
                jobs.len(),
                cause.as_str()
            ),
            delay_ms: None,
            attempt: 0,
        },
    );

    let mut outcome = ReconnectCatchUpOutcome {
        ..ReconnectCatchUpOutcome::default()
    };
    for (instrument_uid, continuity_key) in already_current {
        outcome.checked += 1;
        if publish_ready {
            publish_candle_readiness_if_current(
                stream_health,
                TbankCandleReadinessState::Ready,
                &continuity_key,
                &instrument_uid,
                Some(to_ts_event),
                format!(
                    "{} candle continuity already covers the latest closed minute",
                    cause.as_str()
                ),
            );
        }
    }
    let mut backfill = BackfillCoordinator {
        market_data_client: market_data_client.clone(),
        timestamp_mode,
        request_timeout: config.historical_candle_request_timeout,
        max_retries: config.historical_candle_max_retries,
        retry_base_delay: config.historical_candle_retry_base_delay,
        require_complete_candles: true,
        instrument_metadata: instrument_metadata_snapshot(instrument_metadata),
        request_limiter: request_limiter.clone(),
    };

    for (instrument_uid, continuity_key, bar_type, from_ts_event, to_ts_event) in jobs {
        publish_candle_readiness_if_current(
            stream_health,
            TbankCandleReadinessState::Recovering,
            &continuity_key,
            &instrument_uid,
            None,
            format!("{} GetCandles recovery started", cause.as_str()),
        );
        let recovery = backfill
            .recover_range(
                &instrument_uid,
                bar_type,
                from_ts_event,
                to_ts_event,
                |bars| {
                    // Assign a common publication time after the last history page arrives.
                    let published_at = now_unix_nanos();
                    let mut ordered = bars.to_vec();
                    for bar in &mut ordered {
                        bar.ts_init = published_at;
                    }
                    publish_recovery_batch_if_current(
                        stream_health,
                        group,
                        sender,
                        &ordered,
                        |_| {
                            let tracker = continuity.entry(instrument_uid.clone()).or_default();
                            tracker.record_recovered_through(to_ts_event);
                            record_bar_watermark(bar_watermarks, bar_type, to_ts_event);
                        },
                    )
                },
            )
            .await;
        if !stream_health.is_current_task_key(group) {
            return outcome;
        }
        match recovery {
            Ok(RecoveryRangeResult::Published(backfilled_ts)) => {
                outcome.checked += 1;
                outcome.backfilled += backfilled_ts.len();
                if publish_ready {
                    publish_candle_readiness_if_current(
                        stream_health,
                        TbankCandleReadinessState::Ready,
                        &continuity_key,
                        &instrument_uid,
                        Some(to_ts_event),
                        format!(
                            "{} GetCandles recovery checked through the latest closed minute and published {} bars",
                            cause.as_str(),
                            backfilled_ts.len()
                        ),
                    );
                }
            }
            Ok(RecoveryRangeResult::Superseded) => return outcome,
            Err(error) => {
                outcome.failed += 1;
                publish_candle_readiness_if_current(
                    stream_health,
                    TbankCandleReadinessState::Failed,
                    &continuity_key,
                    &instrument_uid,
                    None,
                    format!("{} GetCandles recovery failed: {error}", cause.as_str()),
                );
                tracing::warn!(
                    %error,
                    group,
                    continuity_key,
                    instrument_uid,
                    recovery_cause = cause.as_str(),
                    "T-Bank lifecycle GetCandles recovery failed"
                );
            }
        }
    }
    *market_data_client = backfill.market_data_client;

    trace_market_data_stream_event_if_current(
        stream_health,
        MarketDataStreamEventInput {
            stage: cause.finished_stage(),
            task_key: group,
            stream_kind: kind.name(),
            instrument_count,
            status: None,
            reason: format!(
                "checked {} instruments and backfilled {} bars via GetCandles",
                outcome.checked, outcome.backfilled
            ),
            delay_ms: None,
            attempt: 0,
        },
    );

    outcome
}

#[derive(Debug, Clone, Copy)]
enum RecoveryCause {
    Periodic(chrono::DateTime<Utc>),
    Startup,
    Reconnect,
}

impl RecoveryCause {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Startup => "startup",
            Self::Periodic(_) => "periodic",
            Self::Reconnect => "reconnect",
        }
    }

    const fn started_stage(self) -> &'static str {
        match self {
            Self::Startup => "startup_recovery_started",
            Self::Periodic(_) => "periodic_recovery_started",
            Self::Reconnect => "reconnect_recovery_started",
        }
    }

    const fn finished_stage(self) -> &'static str {
        match self {
            Self::Startup => "startup_recovery_finished",
            Self::Periodic(_) => "periodic_recovery_finished",
            Self::Reconnect => "reconnect_recovery_finished",
        }
    }
}

struct MarketDataStreamEventInput<'a> {
    stage: &'a str,
    task_key: &'a str,
    stream_kind: &'a str,
    instrument_count: usize,
    status: Option<String>,
    reason: String,
    delay_ms: Option<u128>,
    attempt: u32,
}

fn trace_market_data_stream_event(
    stream_health: &MarketDataStreamHealth,
    input: MarketDataStreamEventInput<'_>,
    readiness_ids: Vec<String>,
) {
    tracing::info!(
        stage = input.stage,
        task_key = input.task_key,
        stream_kind = input.stream_kind,
        instrument_count = input.instrument_count,
        status = input.status.as_deref(),
        reason = input.reason,
        delay_ms = input.delay_ms,
        attempt = input.attempt,
        "T-Bank market data stream transition"
    );
    let stream_id = logical_stream_id(input.task_key);
    if input.stage == "stream_snapshot_replaced" {
        stream_health.publish_event(TbankMarketDataEvent::stream_retired(
            stream_id,
            readiness_ids,
            input.reason,
        ));
        return;
    }
    if let Some(state) = TbankMarketDataStreamState::from_stage(input.stage) {
        stream_health.publish_event(TbankMarketDataEvent::stream_state(
            stream_id,
            state,
            readiness_ids,
            input.reason,
        ));
    }
}

fn trace_market_data_stream_event_if_current(
    stream_health: &MarketDataStreamHealth,
    input: MarketDataStreamEventInput<'_>,
) {
    let task_key = input.task_key.to_string();
    stream_health.with_current_task_key_and_readiness(&task_key, |readiness_ids| {
        trace_market_data_stream_event(stream_health, input, readiness_ids);
    });
}

fn publish_candle_readiness(
    stream_health: &MarketDataStreamHealth,
    state: TbankCandleReadinessState,
    task_key: &str,
    instrument_uid: &str,
    ready_through: Option<i128>,
    reason: String,
) {
    stream_health.publish_event(TbankMarketDataEvent::candle_readiness(
        logical_readiness_id(task_key),
        instrument_uid.to_string(),
        state,
        ready_through
            .and_then(|value| u64::try_from(value).ok())
            .map(UnixNanos::from),
        reason,
    ));
}

fn publish_candle_readiness_if_current(
    stream_health: &MarketDataStreamHealth,
    state: TbankCandleReadinessState,
    task_key: &str,
    instrument_uid: &str,
    ready_through: Option<i128>,
    reason: String,
) {
    let task_key_copy = task_key.to_string();
    stream_health.with_current_task_key(&task_key_copy, || {
        publish_candle_readiness(
            stream_health,
            state,
            task_key,
            instrument_uid,
            ready_through,
            reason,
        );
    });
}

fn logical_readiness_id(task_key: &str) -> String {
    logical_stream_id(task_key)
}

fn logical_stream_id(task_key: &str) -> String {
    for prefix in ["bars:generation:", "quotes:generation:"] {
        if let Some(rest) = task_key.strip_prefix(prefix) {
            let Some((_, logical_suffix)) = rest.split_once(':') else {
                break;
            };
            let logical_prefix = prefix
                .strip_suffix("generation:")
                .expect("generation-qualified stream prefix");
            return format!("{logical_prefix}{logical_suffix}");
        }
    }
    if let Some((logical_key, generation)) = task_key.rsplit_once(":generation:")
        && !logical_key.is_empty()
        && !generation.is_empty()
        && generation
            .chars()
            .all(|character| character.is_ascii_digit())
    {
        return logical_key.to_string();
    }
    task_key.to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingLiveBar {
    instrument_uid: String,
    bar_type: BarType,
    ts_event: i128,
    establishes_initial_baseline: bool,
}

fn filter_market_data_response_for_continuity(
    response: MarketDataResponse,
    kind: &TbankStreamKind,
    group: &str,
    bar_continuity_key_overrides: &HashMap<String, String>,
    timestamp_mode: crate::config::TbankCandleTimestampMode,
    bar_watermarks: &SharedBarWatermarks,
    continuity: &HashMap<String, BarContinuityTracker>,
) -> Option<(MarketDataResponse, Option<PendingLiveBar>)> {
    let Some(market_data_response::Payload::Candle(candle)) = response.payload.as_ref() else {
        return Some((response, None));
    };
    let TbankStreamKind::Bars { bar_types } = kind else {
        return Some((response, None));
    };
    let instrument_uid = candle.instrument_uid.clone();
    let bar_type = bar_types.get(&instrument_uid).copied()?;
    let continuity_key =
        bar_continuity_key_with_overrides(group, &instrument_uid, bar_continuity_key_overrides);
    let bar = match candle_to_bar(
        candle,
        timestamp_mode,
        i128::from(now_unix_nanos().as_u64()),
    ) {
        Ok(bar) => bar,
        Err(error) => {
            tracing::warn!(%error, continuity_key, "discarding invalid T-Bank candle");
            return None;
        }
    };
    let decision = continuity
        .get(&instrument_uid)
        .map_or(BarContinuityDecision::Accepted, |tracker| {
            tracker.classify_live_bar(bar.ts_event)
        });
    if matches!(decision, BarContinuityDecision::Duplicate) {
        return None;
    }
    // GetCandles alone covers the unchecked interval. Publishing a later live bar
    // could cause Nautilus to reject older bars during recovery.
    let states = bar_watermarks.lock().expect("market-data watermark lock");
    let state = states.get(&bar_type);
    if state.is_some_and(|state| state.requires_recovery(bar.ts_event)) {
        return None;
    }
    Some((
        response,
        Some(PendingLiveBar {
            establishes_initial_baseline: state.is_none(),
            instrument_uid,
            bar_type,
            ts_event: bar.ts_event,
        }),
    ))
}

async fn reconnect_market_data_clients(
    config: &TbankDataClientConfig,
    credentials: Arc<SecretString>,
    session: Option<&crate::grpc::TbankSession>,
) -> Result<(MarketDataStreamClient, MarketDataClient)> {
    let endpoint = config.endpoint_uri()?;
    let channel = match session {
        Some(channel) => channel.channel(),
        None => connect_channel(&endpoint, config.request_timeout).await?,
    };
    let interceptor = TbankAuthInterceptor::new(credentials)?;
    let clients =
        TbankGrpcClients::new_with_quota_scope(channel, interceptor, config.quota_scope.clone());
    Ok((clients.market_data_stream, clients.market_data))
}

#[derive(Debug, Clone)]
enum TbankStreamKind {
    Bars {
        bar_types: HashMap<String, nautilus_model::data::BarType>,
    },
    Trades {
        instrument_id: InstrumentId,
        instrument_uid: String,
    },
    Quotes {
        instrument_ids: HashMap<String, InstrumentId>,
    },
    CustomBooks {
        subscriptions: Vec<(TbankBookSubscription, String)>,
    },
    BookDepth {
        instrument_id: InstrumentId,
        instrument_uid: String,
    },
}

impl TbankStreamKind {
    fn name(&self) -> &'static str {
        match self {
            Self::Bars { .. } => "bars",
            Self::Trades { .. } => "trades",
            Self::Quotes { .. } => "quotes",
            Self::CustomBooks { .. } => "custom_books",
            Self::BookDepth { .. } => "book_depth",
        }
    }

    fn instrument_count(&self) -> usize {
        match self {
            Self::Bars { bar_types } => bar_types.len(),
            Self::Quotes { instrument_ids } => instrument_ids.len(),
            Self::CustomBooks { subscriptions } => subscriptions.len(),
            Self::Trades { .. } | Self::BookDepth { .. } => 1,
        }
    }
}

fn continuity_from_bar_watermarks(
    kind: &TbankStreamKind,
    watermarks: &HashMap<BarType, i128>,
) -> HashMap<String, BarContinuityTracker> {
    let TbankStreamKind::Bars { bar_types } = kind else {
        return HashMap::new();
    };
    bar_types
        .iter()
        .filter_map(|(instrument_uid, bar_type)| {
            watermarks.get(bar_type).copied().map(|watermark| {
                (
                    instrument_uid.clone(),
                    BarContinuityTracker::from_seeded_bar(watermark),
                )
            })
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn drain_pre_ack_messages(
    messages: &mut VecDeque<(MarketDataResponse, UnixNanos, u64)>,
    sender: &EventSender<DataEvent>,
    kind: &TbankStreamKind,
    instrument_metadata: &SharedInstrumentMetadata,
    bar_watermarks: &SharedBarWatermarks,
    timestamp_mode: crate::config::TbankCandleTimestampMode,
    task_key: &str,
    stream_health: &MarketDataStreamHealth,
    bar_continuity_key_overrides: &HashMap<String, String>,
    continuity: &mut HashMap<String, BarContinuityTracker>,
    attempt: &mut u32,
) {
    if !stream_health.is_current_task_key(task_key) {
        messages.clear();
        return;
    }
    let buffered = messages.len();
    while let Some((response, received_at, message_sequence)) = messages.pop_front() {
        publish_ready_market_data_response(
            sender,
            response,
            kind,
            instrument_metadata,
            bar_watermarks,
            timestamp_mode,
            received_at,
            task_key,
            stream_health,
            bar_continuity_key_overrides,
            continuity,
            attempt,
            message_sequence,
        );
    }
    if buffered > 0 {
        trace_market_data_stream_event_if_current(
            stream_health,
            MarketDataStreamEventInput {
                stage: "pre_ack_buffer_drained",
                task_key,
                stream_kind: kind.name(),
                instrument_count: kind.instrument_count(),
                status: None,
                reason: format!(
                    "published {buffered} buffered market data messages after acknowledgement"
                ),
                delay_ms: None,
                attempt: *attempt,
            },
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn publish_ready_market_data_response(
    sender: &EventSender<DataEvent>,
    response: MarketDataResponse,
    kind: &TbankStreamKind,
    instrument_metadata: &SharedInstrumentMetadata,
    bar_watermarks: &SharedBarWatermarks,
    timestamp_mode: crate::config::TbankCandleTimestampMode,
    received_at: UnixNanos,
    task_key: &str,
    stream_health: &MarketDataStreamHealth,
    bar_continuity_key_overrides: &HashMap<String, String>,
    continuity: &mut HashMap<String, BarContinuityTracker>,
    attempt: &mut u32,
    message_sequence: u64,
) {
    if !stream_health.is_current_task_key(task_key) {
        return;
    }
    let Some((response, pending_live_bar)) = filter_market_data_response_for_continuity(
        response,
        kind,
        task_key,
        bar_continuity_key_overrides,
        timestamp_mode,
        bar_watermarks,
        continuity,
    ) else {
        return;
    };
    let usable_stream_message = is_usable_market_data_response(&response, kind);
    let published = stream_health.with_current_task_key_after_publish(
        task_key,
        || {
            publish_market_data_response(
                sender,
                response,
                kind,
                instrument_metadata,
                timestamp_mode,
                received_at,
                message_sequence,
            )
        },
        || {
            reset_reconnect_attempt_if_usable(usable_stream_message, attempt);
            if let Some(pending_live_bar) = pending_live_bar.as_ref() {
                commit_live_bar(
                    bar_watermarks,
                    continuity,
                    &pending_live_bar.instrument_uid,
                    pending_live_bar.bar_type,
                    pending_live_bar.ts_event,
                );
            }
        },
    );
    let published = match published {
        Ok(published) => published,
        Err(error) => {
            tracing::warn!(%error, task_key, "failed to publish T-Bank market data event");
            return;
        }
    };
    if !published {
        return;
    }
    let Some(pending_live_bar) = pending_live_bar else {
        return;
    };
    if !pending_live_bar.establishes_initial_baseline {
        return;
    }
    let continuity_key = bar_continuity_key_with_overrides(
        task_key,
        &pending_live_bar.instrument_uid,
        bar_continuity_key_overrides,
    );
    publish_candle_readiness_if_current(
        stream_health,
        TbankCandleReadinessState::Ready,
        &continuity_key,
        &pending_live_bar.instrument_uid,
        Some(pending_live_bar.ts_event),
        "first acknowledged live candle established the initial continuity baseline".to_string(),
    );
}

fn publish_market_data_response(
    sender: &EventSender<DataEvent>,
    response: MarketDataResponse,
    kind: &TbankStreamKind,
    instrument_metadata: &SharedInstrumentMetadata,
    timestamp_mode: crate::config::TbankCandleTimestampMode,
    received_at: UnixNanos,
    message_sequence: u64,
) -> anyhow::Result<()> {
    let Some(payload) = response.payload else {
        return Ok(());
    };
    let data = match (payload, kind) {
        (market_data_response::Payload::Candle(candle), TbankStreamKind::Bars { bar_types }) => {
            let bar_type = bar_types
                .get(&candle.instrument_uid)
                .copied()
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "received candle for unregistered T-Bank stream instrument {}",
                        candle.instrument_uid
                    )
                })?;
            let metadata = market_data_metadata_for(
                instrument_metadata,
                &candle.instrument_uid,
                Some(bar_type.instrument_id()),
            )?;
            Some(Data::from(nautilus_bar_from_candle(
                &candle,
                bar_type,
                metadata,
                timestamp_mode,
                received_at,
            )?))
        }
        (
            market_data_response::Payload::Trade(trade),
            TbankStreamKind::Trades {
                instrument_id,
                instrument_uid,
            },
        ) => {
            if trade.instrument_uid != *instrument_uid {
                anyhow::bail!(
                    "received trade for unexpected T-Bank stream instrument {}; expected {}",
                    trade.instrument_uid,
                    instrument_uid
                );
            }
            let metadata = market_data_metadata_for(
                instrument_metadata,
                &trade.instrument_uid,
                Some(*instrument_id),
            )?;
            Some(Data::from(nautilus_trade_from_tbank(
                &trade,
                *instrument_id,
                metadata,
                received_at,
                message_sequence,
            )?))
        }
        (
            market_data_response::Payload::Orderbook(orderbook),
            TbankStreamKind::Quotes { instrument_ids },
        ) => {
            let instrument_id = instrument_ids
                .get(&orderbook.instrument_uid)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "received quote for unregistered T-Bank stream instrument {}",
                        orderbook.instrument_uid
                    )
                })?;
            let metadata = market_data_metadata_for(
                instrument_metadata,
                &orderbook.instrument_uid,
                Some(*instrument_id),
            )?;
            nautilus_quote_from_orderbook(&orderbook, *instrument_id, metadata, received_at)?
                .map(Data::from)
        }
        (
            market_data_response::Payload::Orderbook(orderbook),
            TbankStreamKind::CustomBooks { subscriptions },
        ) => {
            let (key, _) = subscriptions
                .iter()
                .find(|(key, instrument_uid)| {
                    orderbook.instrument_uid == *instrument_uid
                        && orderbook.depth == key.depth
                        && orderbook.order_book_type == key.source.broker_type()
                })
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "received order book outside the custom subscription group: uid={} depth={} source={}",
                        orderbook.instrument_uid,
                        orderbook.depth,
                        orderbook.order_book_type
                    )
                })?;
            let snapshot = TbankOrderBookSnapshot::from_broker(&orderbook, *key, received_at)?;
            sender
                .send(DataEvent::Data(Data::Custom(snapshot.into_custom_data())))
                .map_err(|e| anyhow::anyhow!("book receiver dropped: {e}"))?;
            return Ok(());
        }
        (
            market_data_response::Payload::Orderbook(orderbook),
            TbankStreamKind::BookDepth {
                instrument_id,
                instrument_uid,
            },
        ) => {
            if orderbook.instrument_uid != *instrument_uid {
                anyhow::bail!(
                    "received order book for unexpected T-Bank stream instrument {}; expected {}",
                    orderbook.instrument_uid,
                    instrument_uid
                );
            }
            anyhow::ensure!(
                orderbook.order_book_type != OrderBookType::OrderbookTypeDealer as i32,
                "dealer event cannot update standard exchange book"
            );
            let metadata = market_data_metadata_for(
                instrument_metadata,
                &orderbook.instrument_uid,
                Some(*instrument_id),
            )?;
            Some(Data::from(nautilus_order_book_depth_from_orderbook(
                &orderbook,
                *instrument_id,
                metadata,
                received_at,
            )?))
        }
        _ => None,
    };

    if let Some(data) = data {
        sender
            .send(DataEvent::Data(data))
            .map_err(|error| anyhow::anyhow!("data event receiver dropped: {error}"))?;
    }
    Ok(())
}

fn market_data_metadata_for(
    metadata: &SharedInstrumentMetadata,
    instrument_uid: &str,
    instrument_id: Option<InstrumentId>,
) -> anyhow::Result<MarketDataInstrumentMetadata> {
    let metadata = metadata.read().expect("market-data metadata lock");
    metadata
        .get(instrument_uid)
        .or_else(|| instrument_id.and_then(|id| metadata.get(&id.to_string())))
        .copied()
        .ok_or_else(|| {
            anyhow::anyhow!("missing market-data metadata for T-Bank instrument {instrument_uid}")
        })
}

fn instrument_stream_id(instrument_id: InstrumentId) -> String {
    let instrument_id_string = instrument_id.to_string();
    TbankInstrumentIdParts::from_str(&instrument_id_string)
        .map(|parts| parts.ticker_class_code())
        .unwrap_or_else(|_| instrument_id.symbol.as_str().to_string())
}

fn stream_task_key(kind: &str, stream_id: &str, detail: impl std::fmt::Display) -> String {
    format!("{kind}:{stream_id}:{detail}")
}

fn stream_kind_from_task_key(task_key: &str) -> &'static str {
    if task_key.starts_with("bars:") {
        "bars"
    } else if task_key.starts_with("quotes:") {
        "quotes"
    } else if task_key.starts_with("trades:") {
        "trades"
    } else if task_key.starts_with("custom_book:") {
        "custom_books"
    } else if task_key.starts_with("book_depth:") {
        "book_depth"
    } else {
        "unknown"
    }
}

fn instrument_id_from_stream_parts(
    ticker: &str,
    class_code: &str,
    fallback: InstrumentId,
    preserve_fallback: bool,
) -> anyhow::Result<InstrumentId> {
    if preserve_fallback || ticker.is_empty() || class_code.is_empty() {
        return Ok(fallback);
    }
    instrument_id_from_ticker_class_for_venue(ticker, class_code, fallback.venue.as_str())
        .parse()
        .map_err(|error| anyhow::anyhow!("invalid stream instrument id: {error}"))
}

fn decimal_price(value: Decimal, precision: u8) -> anyhow::Result<Price> {
    Price::from_decimal_dp(value, precision)
        .map_err(|error| anyhow::anyhow!("invalid price {value} at precision {precision}: {error}"))
}

fn lot_quantity(value_lots: i64, lot_size: u32) -> anyhow::Result<Quantity> {
    let value_shares = Decimal::from(value_lots) * Decimal::from(lot_size);
    Quantity::from_decimal(value_shares)
        .map_err(|error| anyhow::anyhow!("invalid quantity {value_shares}: {error}"))
}

fn unix_nanos(value: i128) -> anyhow::Result<UnixNanos> {
    let value = u64::try_from(value).map_err(|_| anyhow::anyhow!("negative timestamp {value}"))?;
    Ok(UnixNanos::from(value))
}

pub(crate) fn now_unix_nanos() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

pub(crate) fn nautilus_bar_from_candle(
    candle: &Candle,
    bar_type: nautilus_model::data::BarType,
    metadata: MarketDataInstrumentMetadata,
    timestamp_mode: crate::config::TbankCandleTimestampMode,
    received_at: UnixNanos,
) -> anyhow::Result<Bar> {
    let bar = candle_to_bar(candle, timestamp_mode, i128::from(received_at.as_u64()))?;
    Bar::new_checked(
        bar_type,
        decimal_price(bar.open, metadata.price_precision)?,
        decimal_price(bar.high, metadata.price_precision)?,
        decimal_price(bar.low, metadata.price_precision)?,
        decimal_price(bar.close, metadata.price_precision)?,
        lot_quantity(bar.volume_lots, metadata.lot_size)?,
        unix_nanos(bar.ts_event)?,
        received_at,
    )
}

fn nautilus_trade_from_tbank(
    trade: &Trade,
    fallback_instrument_id: InstrumentId,
    metadata: MarketDataInstrumentMetadata,
    received_at: UnixNanos,
    message_sequence: u64,
) -> anyhow::Result<TradeTick> {
    let tick = trade_to_tick(trade, i128::from(received_at.as_u64()))?;
    let instrument_id = instrument_id_from_stream_parts(
        &trade.ticker,
        &trade.class_code,
        fallback_instrument_id,
        metadata.preserve_instrument_id,
    )?;
    let aggressor_side = match tick.side {
        crate::market_data::trades::TbankTradeSide::Buy => AggressorSide::Buy,
        crate::market_data::trades::TbankTradeSide::Sell => AggressorSide::Sell,
        crate::market_data::trades::TbankTradeSide::Unknown => AggressorSide::NoAggressor,
    };
    let trade_id = tbank_trade_id(trade, instrument_id, message_sequence);
    TradeTick::new_checked(
        instrument_id,
        decimal_price(tick.price, metadata.price_precision)?,
        lot_quantity(tick.quantity_lots, metadata.lot_size)?,
        aggressor_side,
        trade_id,
        unix_nanos(tick.ts_event)?,
        unix_nanos(tick.ts_init)?,
    )
    .map_err(|error| anyhow::anyhow!("invalid T-Bank trade tick: {error}"))
}

/// Builds a bounded synthetic trade ID because T-Bank's public `Trade` message has no
/// venue-provided match identifier. The message sequence is the collision-free part within
/// this client instance; the fingerprint keeps the ID tied to the immutable source fields and
/// makes it deterministic for a given source message and sequence.
fn tbank_trade_id(trade: &Trade, instrument_id: InstrumentId, message_sequence: u64) -> TradeId {
    const FNV_OFFSET: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;

    let mut fingerprint = FNV_OFFSET;
    let mut update = |bytes: &[u8]| {
        for byte in bytes {
            fingerprint ^= u64::from(*byte);
            fingerprint = fingerprint.wrapping_mul(FNV_PRIME);
        }
        fingerprint ^= 0xff;
        fingerprint = fingerprint.wrapping_mul(FNV_PRIME);
    };

    update(instrument_id.to_string().as_bytes());
    update(trade.figi.as_bytes());
    update(trade.instrument_uid.as_bytes());
    update(trade.ticker.as_bytes());
    update(trade.class_code.as_bytes());
    update(&trade.direction.to_le_bytes());
    update(&trade.trade_source.to_le_bytes());
    update(&trade.quantity.to_le_bytes());
    match trade.price.as_ref() {
        Some(price) => {
            update(&price.units.to_le_bytes());
            update(&price.nano.to_le_bytes());
        }
        None => update(&[]),
    }
    match trade.time.as_ref() {
        Some(time) => {
            update(&time.seconds.to_le_bytes());
            update(&time.nanos.to_le_bytes());
        }
        None => update(&[]),
    }

    // `TradeId` is capped at 36 ASCII characters: "tb-" + 16 hex chars + "-" + 16 hex chars.
    TradeId::new(format!("tb-{fingerprint:016x}-{message_sequence:016x}"))
}

fn nautilus_quote_from_orderbook(
    orderbook: &OrderBook,
    fallback_instrument_id: InstrumentId,
    metadata: MarketDataInstrumentMetadata,
    received_at: UnixNanos,
) -> anyhow::Result<Option<QuoteTick>> {
    anyhow::ensure!(
        orderbook.order_book_type != OrderBookType::OrderbookTypeDealer as i32,
        "dealer event cannot update standard exchange data"
    );
    let snapshot = orderbook_to_snapshot(orderbook, i128::from(received_at.as_u64()))?;
    let (Some(bid), Some(ask)) = (snapshot.bids.first(), snapshot.asks.first()) else {
        return Ok(None);
    };
    let instrument_id = instrument_id_from_stream_parts(
        &orderbook.ticker,
        &orderbook.class_code,
        fallback_instrument_id,
        metadata.preserve_instrument_id,
    )?;
    QuoteTick::new_checked(
        instrument_id,
        decimal_price(bid.price, metadata.price_precision)?,
        decimal_price(ask.price, metadata.price_precision)?,
        lot_quantity(bid.quantity_lots, metadata.lot_size)?,
        lot_quantity(ask.quantity_lots, metadata.lot_size)?,
        unix_nanos(snapshot.ts_event)?,
        unix_nanos(snapshot.ts_init)?,
    )
    .map(Some)
    .map_err(|error| anyhow::anyhow!("invalid T-Bank quote tick: {error}"))
}

fn nautilus_order_book_depth_from_orderbook(
    orderbook: &OrderBook,
    fallback_instrument_id: InstrumentId,
    metadata: MarketDataInstrumentMetadata,
    received_at: UnixNanos,
) -> anyhow::Result<OrderBookDepth> {
    anyhow::ensure!(
        orderbook.order_book_type != OrderBookType::OrderbookTypeDealer as i32,
        "dealer event cannot update standard exchange data"
    );
    let snapshot = orderbook_to_snapshot(orderbook, i128::from(received_at.as_u64()))?;
    let instrument_id = instrument_id_from_stream_parts(
        &orderbook.ticker,
        &orderbook.class_code,
        fallback_instrument_id,
        metadata.preserve_instrument_id,
    )?;
    anyhow::ensure!(
        snapshot.is_consistent,
        "T-Bank returned an inconsistent order-book snapshot"
    );
    let mut bids = Vec::with_capacity(snapshot.bids.len());
    let mut asks = Vec::with_capacity(snapshot.asks.len());
    let mut bid_counts = Vec::with_capacity(snapshot.bids.len());
    let mut ask_counts = Vec::with_capacity(snapshot.asks.len());

    for (idx, level) in snapshot.bids.iter().enumerate() {
        bids.push(BookOrder::new(
            OrderSide::Buy,
            decimal_price(level.price, metadata.price_precision)?,
            lot_quantity(level.quantity_lots, metadata.lot_size)?,
            idx as u64 + 1,
        ));
        bid_counts.push(1);
    }
    for (idx, level) in snapshot.asks.iter().enumerate() {
        asks.push(BookOrder::new(
            OrderSide::Sell,
            decimal_price(level.price, metadata.price_precision)?,
            lot_quantity(level.quantity_lots, metadata.lot_size)?,
            idx as u64 + 1,
        ));
        ask_counts.push(1);
    }

    OrderBookDepth::new_checked(
        instrument_id,
        bids,
        asks,
        bid_counts,
        ask_counts,
        0,
        snapshot.ts_event as u64,
        unix_nanos(snapshot.ts_event)?,
        unix_nanos(snapshot.ts_init)?,
    )
}

#[cfg(test)]
mod history_tests;
mod nautilus;

#[cfg(test)]
mod tests {
    // Protobuf responses use struct update syntax so tests remain source-compatible
    // when upstream adds response fields.
    #![allow(clippy::needless_update)]

    use chrono::TimeZone;
    use nautilus_model::{
        data::{BarSpecification, BarType},
        enums::{AggregationSource, BarAggregation, PriceType},
    };

    use crate::{
        config::TbankCandleTimestampMode,
        grpc::generated::{
            Candle, CandleSubscription, MarketDataResponse, Order, OrderBook, Quotation,
            SubscribeCandlesResponse, SubscribeTradesResponse, SubscriptionInterval, Trade,
            TradeDirection, TradeSubscription, market_data_response,
        },
    };

    use super::*;

    #[tokio::test]
    async fn preloaded_definitions_do_not_query_instrument_catalogue() {
        let metadata = crate::instruments::TbankInstrumentMetadata::from_share(
            &crate::grpc::generated::Share {
                ticker: "SBER".into(),
                class_code: "TQBR".into(),
                uid: "sber-uid".into(),
                lot: 10,
                currency: "rub".into(),
                real_exchange: crate::grpc::generated::RealExchange::Moex as i32,
                min_price_increment: Some(Quotation {
                    units: 0,
                    nano: 10_000_000,
                }),
                ..Default::default()
            },
        )
        .unwrap();
        let config = TbankDataClientConfig {
            endpoint: Some("http://127.0.0.1:1".into()),
            ..Default::default()
        };
        let mut client = TbankDataClient::new(config);
        let instrument = crate::instruments::build_equity_instrument(&metadata).unwrap();
        client.initialize_instruments(vec![instrument]).unwrap();
        let catalogue = catalogue_from_instruments(
            client.initialized_instruments.as_ref().unwrap(),
            &HashMap::new(),
        )
        .unwrap();
        assert_eq!(catalogue.definitions.len(), 1);
        assert_eq!(catalogue.stream_ids[&metadata.instrument_id], "sber-uid");
        assert_eq!(catalogue.metadata["sber-uid"].lot_size, 10);
    }

    #[test]
    fn initialized_catalogue_includes_configured_cets_provider_metadata() {
        let configured = HashMap::from([(
            "CNYRUB_TOM_CETS.MOEX".to_string(),
            "cets-pair-uid".to_string(),
        )]);
        let cets = crate::instruments::TbankMarketDataInstrumentMetadata {
            instrument_id: "CNYRUB_TOM_CETS.MOEX".to_string(),
            instrument_uid: "cets-pair-uid".to_string(),
            lot_size: 1000,
            price_precision: 4,
        };
        let mut catalogue = catalogue_from_instruments(&[], &configured).unwrap();

        extend_catalogue_with_provider_metadata(
            &mut catalogue,
            &configured,
            &HashMap::new(),
            [&cets],
        )
        .unwrap();

        assert_eq!(catalogue.definitions.len(), 0);
        assert_eq!(
            catalogue.stream_ids["CNYRUB_TOM_CETS.MOEX"],
            "cets-pair-uid"
        );
        assert_eq!(catalogue.metadata["CNYRUB_TOM_CETS.MOEX"].lot_size, 1000);
        assert_eq!(catalogue.metadata["cets-pair-uid"].price_precision, 4);
    }

    include!("client/tests/dual_books.rs");

    fn lifecycle_event_receiver(
        health: &MarketDataStreamHealth,
    ) -> tokio::sync::mpsc::UnboundedReceiver<DataEvent> {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        health.bind_event_sender(sender.into());
        receiver
    }

    fn try_recv_lifecycle_event(
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
    ) -> std::result::Result<TbankMarketDataEvent, tokio::sync::mpsc::error::TryRecvError> {
        let event = receiver.try_recv()?;
        let DataEvent::Data(Data::Custom(custom)) = event else {
            panic!("expected T-Bank lifecycle custom data, got {event:?}");
        };
        custom
            .data
            .as_any()
            .downcast_ref::<TbankMarketDataEvent>()
            .cloned()
            .ok_or(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    }

    fn q(units: i64, nano: i32) -> Option<Quotation> {
        Some(Quotation { units, nano })
    }

    fn ts(seconds: i64) -> prost_types::Timestamp {
        prost_types::Timestamp { seconds, nanos: 0 }
    }

    fn sber_id() -> InstrumentId {
        "SBER_TQBR.MOEX".parse().unwrap()
    }

    fn sber_market_data_metadata() -> MarketDataInstrumentMetadata {
        MarketDataInstrumentMetadata {
            lot_size: 10,
            price_precision: 2,
            preserve_instrument_id: false,
        }
    }

    fn test_resolved_catalogue(
        stream_ids: HashMap<String, String>,
        metadata: HashMap<String, MarketDataInstrumentMetadata>,
    ) -> ResolvedInstrumentCatalogue {
        ResolvedInstrumentCatalogue {
            definitions: vec![InstrumentAny::CurrencyPair(
                nautilus_model::instruments::stubs::audusd_sim(),
            )],
            stream_ids,
            metadata,
        }
    }

    fn sber_bar_type() -> BarType {
        BarType::new(
            sber_id(),
            BarSpecification::new(1, BarAggregation::Minute, PriceType::Last),
            AggregationSource::External,
        )
    }

    fn sber_hour_bar_type() -> BarType {
        BarType::new(
            sber_id(),
            BarSpecification::new(1, BarAggregation::Hour, PriceType::Last),
            AggregationSource::External,
        )
    }

    #[tokio::test]
    async fn reset_disconnects_client_and_clears_subscription_state() {
        use nautilus_common::clients::DataClient;

        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let interceptor =
            TbankAuthInterceptor::new(Arc::new(SecretString::from("test-token"))).unwrap();
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        client.connection = Some(TbankDataConnection::Live(TbankGrpcClients::new(
            channel,
            interceptor,
        )));
        client.bar_subscriptions.insert(sber_id(), sber_bar_type());
        client.quote_subscriptions.insert(sber_id());
        client.trade_subscriptions.insert(sber_id());
        client.order_book_depth_subscriptions.insert(sber_id(), 10);

        DataClient::reset(&mut client).unwrap();

        assert!(DataClient::is_disconnected(&client));
        assert!(client.bar_subscriptions.is_empty());
        assert!(client.quote_subscriptions.is_empty());
        assert!(client.trade_subscriptions.is_empty());
        assert!(client.order_book_depth_subscriptions.is_empty());
    }

    #[test]
    fn disconnect_resets_routes_but_keeps_stable_subscription_state() {
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        client
            .resolved_instrument_stream_ids
            .write()
            .unwrap()
            .insert(
                "SBER_TQBR.MOEX".to_string(),
                "sber-canonical-uid".to_string(),
            );
        client.bar_subscriptions.insert(sber_id(), sber_bar_type());
        client.quote_subscriptions.insert(sber_id());

        client.disconnect();

        assert_eq!(client.stream_id(sber_id()), "SBER_TQBR");
        assert!(client.bar_subscriptions.contains_key(&sber_id()));
        assert!(client.quote_subscriptions.contains(&sber_id()));
    }

    #[tokio::test]
    async fn terminal_stream_health_is_not_reported_as_connected() {
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let interceptor =
            TbankAuthInterceptor::new(Arc::new(SecretString::from("test-token"))).unwrap();
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        client.connection = Some(TbankDataConnection::Live(TbankGrpcClients::new(
            channel,
            interceptor,
        )));

        assert!(client.is_connected());
        client.stream_health.register("bars:group:0:1m");
        assert!(!client.is_connected());
        client.stream_health.mark_operational("bars:group:0:1m");
        assert!(client.is_connected());
        client.stream_health.register("test:terminal");
        client.stream_health.mark_terminal("test:terminal");
        assert!(!client.is_connected());
    }

    #[test]
    fn reconnecting_stream_health_is_visible_before_retry_budget_exhaustion() {
        let health = MarketDataStreamHealth::default();
        let task_key = "bars:generation:1:group:0:1m";

        health.register(task_key);
        health.mark_operational(task_key);
        assert!(health.is_operational());

        health.mark_reconnecting(task_key);

        assert!(!health.is_operational());
    }

    #[test]
    fn stale_bar_generation_cannot_restore_current_stream_health() {
        let health = MarketDataStreamHealth::default();
        let old_key = "bars:generation:1:group:0:1m";
        let current_key = "bars:generation:2:group:0:1m";

        health.advance_bar_generation(1);
        health.register(old_key);
        health.mark_operational(old_key);
        assert!(health.is_operational());

        health.advance_bar_generation(2);
        health.register(current_key);
        health.mark_operational(old_key);

        assert!(!health.is_operational());
    }

    #[tokio::test]
    async fn setup_guard_closes_admission_and_old_spawner_stays_closed_after_reopen() {
        let tasks = TaskGroup::new();
        let old_spawner = tasks.spawner().unwrap();
        let rolled_back = Arc::new(std::sync::atomic::AtomicBool::new(false));
        {
            let rollback_state = Arc::clone(&rolled_back);
            let _guard = TaskGroupGuard::new(&[&tasks], move || {
                rollback_state.store(true, Ordering::Release);
            });
            spawn_task_in_generation(
                &old_spawner,
                "test-setup-task",
                TaskCancellation::new(),
                std::future::pending(),
            )
            .unwrap();
        }

        assert!(rolled_back.load(Ordering::Acquire));
        assert!(old_spawner.spawn(async {}).is_err());
        tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(1))
            .await
            .unwrap();
        tasks.start_generation().unwrap();
        assert!(old_spawner.spawn(async {}).is_err());
        tasks.spawner().unwrap().spawn(async {}).unwrap();
        tasks.begin_shutdown();
        tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn snapshot_group_observes_graceful_replacement_and_drains_children() {
        struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);

        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    let _ = sender.send(());
                }
            }
        }

        let session_cancellation = TaskCancellation::new();
        let mut snapshot_tasks = TaskGroup::new();
        let failures = Arc::new(Mutex::new(Vec::new()));
        let mut reaper = SnapshotTaskReaper::new(Arc::clone(&failures)).unwrap();
        let snapshot_spawner = snapshot_tasks.spawner().unwrap();
        let (started_sender, started_receiver) = tokio::sync::oneshot::channel();
        let (dropped_sender, dropped_receiver) = tokio::sync::oneshot::channel();
        spawn_snapshot_task(
            &snapshot_spawner,
            session_cancellation,
            "test-bar-snapshot-worker",
            async move {
                let _notify = NotifyOnDrop(Some(dropped_sender));
                let _ = started_sender.send(());
                std::future::pending::<()>().await;
            },
        )
        .unwrap();
        started_receiver.await.unwrap();

        let mut active = true;
        let mut fallback = Vec::new();
        retire_snapshot_group_to_reaper(
            &mut snapshot_tasks,
            &mut active,
            "bar",
            Some(&mut reaper),
            &mut fallback,
            &failures,
        )
        .unwrap();
        assert!(!active);
        assert!(fallback.is_empty());
        tokio::time::timeout(Duration::from_millis(500), dropped_receiver)
            .await
            .expect("snapshot worker ignored graceful TaskGroup cancellation")
            .expect("snapshot worker drop notification was lost");

        assert!(matches!(
            reaper.finish().await,
            Some(TaskJoinOutcome::Completed(()))
        ));
        snapshot_tasks.begin_shutdown();
        snapshot_tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn retired_snapshot_drain_reports_task_failure() {
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        let failures = Arc::clone(&client.stream_task_failures);
        client.snapshot_task_reaper = Some(SnapshotTaskReaper::new(failures).unwrap());
        let spawner = client.bar_snapshot_tasks.spawner().unwrap();
        spawner
            .spawn_named("test-retired-snapshot-failure", async {
                panic!("snapshot worker failed");
            })
            .unwrap();
        client.bar_snapshot_active = true;
        retire_snapshot_group_to_reaper(
            &mut client.bar_snapshot_tasks,
            &mut client.bar_snapshot_active,
            "bar",
            client.snapshot_task_reaper.as_mut(),
            &mut client.retired_snapshot_tasks,
            &client.stream_task_failures,
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if client
                    .stream_task_failures
                    .lock()
                    .expect("market-data task failures lock")
                    .iter()
                    .any(|failure| failure.contains("retired T-Bank bar snapshot"))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("reaper did not report the replaced group failure during the session");
        assert!(client.retired_snapshot_tasks.is_empty());
        client.begin_background_shutdown("test snapshot failure", false);

        let error = client
            .finish_session_tasks()
            .await
            .expect_err("retired snapshot task failure must be observed");

        assert!(error.to_string().contains("retired T-Bank bar snapshot"));
        assert!(client.retired_snapshot_tasks.is_empty());
    }

    #[tokio::test]
    async fn singular_stream_taskslot_observes_session_cancel_and_is_joined() {
        struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);

        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    let _ = sender.send(());
                }
            }
        }

        let session_tasks = TaskGroup::new();
        let spawner = session_tasks.spawner().unwrap();
        let cancellation = TaskCancellation::new();
        let (started_sender, started_receiver) = tokio::sync::oneshot::channel();
        let (dropped_sender, dropped_receiver) = tokio::sync::oneshot::channel();
        let task = spawn_singular_task(
            &spawner,
            "test-singular-stream",
            cancellation.clone(),
            async move {
                let _notify = NotifyOnDrop(Some(dropped_sender));
                let _ = started_sender.send(());
                std::future::pending::<()>().await;
            },
        )
        .unwrap();
        started_receiver.await.unwrap();

        drain_singular_task(
            &spawner,
            task,
            "test-singular-stream-drain",
            Arc::new(tokio::sync::Mutex::new(Vec::new())),
            Arc::new(Mutex::new(Vec::new())),
        )
        .unwrap();
        session_tasks.begin_shutdown();
        tokio::time::timeout(Duration::from_millis(500), dropped_receiver)
            .await
            .expect("TaskSlot worker ignored its generation-bound graceful token")
            .expect("TaskSlot worker drop notification was lost");

        session_tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[test]
    fn delayed_catalogue_refresh_cannot_publish_across_reconnect() {
        let lifecycle = SessionPublicationFence::default();
        let old_generation = lifecycle.advance();
        let (old_sender, old_receiver) = tokio::sync::mpsc::unbounded_channel();
        drop(old_receiver);
        let old_sender: DataEventSender = old_sender.into();
        let current_generation = lifecycle.advance();
        let (current_sender, mut current_receiver) = tokio::sync::mpsc::unbounded_channel();
        let current_sender: DataEventSender = current_sender.into();
        let resolved_stream_ids = Arc::new(RwLock::new(HashMap::from([(
            "SBER_TQBR.MOEX".to_string(),
            "old-uid".to_string(),
        )])));
        let instrument_metadata = Arc::new(RwLock::new(HashMap::from([(
            "SBER_TQBR.MOEX".to_string(),
            MarketDataInstrumentMetadata {
                lot_size: 1,
                price_precision: 1,
                preserve_instrument_id: false,
            },
        )])));

        assert!(
            !commit_refreshed_instrument_catalogue(
                &lifecycle,
                old_generation,
                &old_sender,
                test_resolved_catalogue(
                    HashMap::from([("SBER_TQBR.MOEX".to_string(), "stale-uid".to_string())]),
                    HashMap::from([(
                        "stale-uid".to_string(),
                        MarketDataInstrumentMetadata {
                            lot_size: 5,
                            price_precision: 3,
                            preserve_instrument_id: true,
                        },
                    )]),
                ),
                &resolved_stream_ids,
                &instrument_metadata,
            )
            .unwrap()
        );
        assert_eq!(
            resolved_stream_ids.read().unwrap()["SBER_TQBR.MOEX"],
            "old-uid"
        );
        assert_eq!(
            instrument_metadata.read().unwrap()["SBER_TQBR.MOEX"],
            MarketDataInstrumentMetadata {
                lot_size: 1,
                price_precision: 1,
                preserve_instrument_id: false,
            }
        );

        assert!(
            commit_refreshed_instrument_catalogue(
                &lifecycle,
                current_generation,
                &current_sender,
                test_resolved_catalogue(
                    HashMap::from([("SBER_TQBR.MOEX".to_string(), "new-uid".to_string())]),
                    HashMap::from([(
                        "new-uid".to_string(),
                        MarketDataInstrumentMetadata {
                            lot_size: 10,
                            price_precision: 2,
                            preserve_instrument_id: true,
                        },
                    )]),
                ),
                &resolved_stream_ids,
                &instrument_metadata,
            )
            .unwrap()
        );
        assert_eq!(
            resolved_stream_ids.read().unwrap()["SBER_TQBR.MOEX"],
            "new-uid"
        );
        assert!(instrument_metadata.read().unwrap()["new-uid"].preserve_instrument_id);
        assert!(matches!(
            current_receiver.try_recv(),
            Ok(DataEvent::Data(Data::Instrument(_)))
        ));
    }

    #[test]
    fn closed_catalogue_receiver_fails_without_committing_routes_or_metadata() {
        let lifecycle = SessionPublicationFence::default();
        let generation = lifecycle.advance();
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        drop(receiver);
        let sender: DataEventSender = sender.into();
        let resolved_stream_ids = Arc::new(RwLock::new(HashMap::from([(
            "SBER_TQBR.MOEX".to_string(),
            "old-uid".to_string(),
        )])));
        let initial_metadata = MarketDataInstrumentMetadata {
            lot_size: 1,
            price_precision: 1,
            preserve_instrument_id: false,
        };
        let instrument_metadata = Arc::new(RwLock::new(HashMap::from([(
            "SBER_TQBR.MOEX".to_string(),
            initial_metadata,
        )])));

        let result = commit_refreshed_instrument_catalogue(
            &lifecycle,
            generation,
            &sender,
            test_resolved_catalogue(
                HashMap::from([("SBER_TQBR.MOEX".to_string(), "new-uid".to_string())]),
                HashMap::from([(
                    "SBER_TQBR.MOEX".to_string(),
                    MarketDataInstrumentMetadata {
                        lot_size: 10,
                        price_precision: 2,
                        preserve_instrument_id: true,
                    },
                )]),
            ),
            &resolved_stream_ids,
            &instrument_metadata,
        );

        assert!(matches!(
            result,
            Err(TbankAdapterError::DataEventPublicationFailed(_))
        ));
        assert_eq!(
            resolved_stream_ids.read().unwrap()["SBER_TQBR.MOEX"],
            "old-uid"
        );
        assert_eq!(
            instrument_metadata.read().unwrap()["SBER_TQBR.MOEX"],
            initial_metadata
        );
    }

    #[tokio::test]
    async fn retry_child_registration_and_spawn_share_parent_lifecycle_lock() {
        let health = Arc::new(MarketDataStreamHealth::default());
        let parent_key = "bars:generation:1:group:0:1m";
        let child_key = "bars:generation:1:group:0:1m:retry:uid";
        let tasks = TaskGroup::new();
        let spawner = tasks.spawner().unwrap();
        health.register(parent_key);

        let (spawn_started_tx, spawn_started_rx) = std::sync::mpsc::sync_channel(0);
        let (spawn_release_tx, spawn_release_rx) = std::sync::mpsc::sync_channel(0);
        let spawning_health = health.clone();
        let spawn_thread = std::thread::spawn(move || {
            spawning_health.spawn_child_if_current(parent_key, child_key, &spawner, |spawner| {
                spawn_started_tx.send(()).unwrap();
                spawn_release_rx.recv().unwrap();
                spawner.spawn(async {}).map_err(anyhow::Error::from)
            })
        });
        spawn_started_rx.recv().unwrap();

        let (replacement_started_tx, replacement_started_rx) = std::sync::mpsc::sync_channel(0);
        let (replacement_finished_tx, replacement_finished_rx) = std::sync::mpsc::channel();
        let replacement_health = health.clone();
        let replacement_thread = std::thread::spawn(move || {
            replacement_started_tx.send(()).unwrap();
            replacement_health.advance_bar_generation(2);
            replacement_finished_tx.send(()).unwrap();
        });
        replacement_started_rx.recv().unwrap();
        assert!(
            replacement_finished_rx
                .recv_timeout(Duration::from_millis(50))
                .is_err()
        );

        spawn_release_tx.send(()).unwrap();
        assert!(spawn_thread.join().unwrap().unwrap());
        replacement_thread.join().unwrap();
        tasks.begin_shutdown();
        tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(1))
            .await
            .unwrap();

        assert!(!health.is_current_task_key(parent_key));
        assert!(!health.is_current_task_key(child_key));
    }

    #[test]
    fn stale_non_bar_generation_cannot_change_current_stream_health() {
        let health = MarketDataStreamHealth::default();
        let logical_key = "trades:SBER_TQBR.MOEX:all";
        let old_key = TbankDataClient::generation_task_key(logical_key, 1);
        let current_key = TbankDataClient::generation_task_key(logical_key, 2);

        health.register(&old_key);
        health.mark_operational(&old_key);
        health.retire_task_key(&old_key, "test generation replacement");
        health.register(&current_key);

        health.mark_operational(&old_key);
        health.mark_non_operational(&old_key);
        assert!(!health.is_operational());

        health.mark_operational(&current_key);
        assert!(health.is_operational());
    }

    #[test]
    fn lifecycle_replacement_cannot_split_publication_and_cursor_commit() {
        let task_key = "bars:generation:1:group:0:1m";
        let health = Arc::new(MarketDataStreamHealth::default());
        health.register(task_key);
        let (replacement_started_tx, replacement_started_rx) = std::sync::mpsc::sync_channel(0);
        let (replacement_finished_tx, replacement_finished_rx) = std::sync::mpsc::channel();
        let replacement_health = health.clone();
        let replacement = std::thread::spawn(move || {
            replacement_started_tx.send(()).unwrap();
            replacement_health.replace_expected("bars:", std::iter::empty::<&str>());
            replacement_finished_tx.send(()).unwrap();
        });
        let mut committed = false;

        let published = health
            .with_current_task_key_after_publish(
                task_key,
                || {
                    replacement_started_rx
                        .recv_timeout(Duration::from_secs(1))
                        .unwrap();
                    Ok(())
                },
                || {
                    assert!(
                        replacement_finished_rx
                            .recv_timeout(Duration::from_millis(50))
                            .is_err()
                    );
                    committed = true;
                },
            )
            .unwrap();

        replacement.join().unwrap();
        assert!(published);
        assert!(committed);
        assert!(!health.is_current_task_key(task_key));
    }

    #[tokio::test]
    async fn non_bar_snapshots_register_expected_groups_before_spawn() {
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::replace_data_event_sender(sender);
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let interceptor =
            TbankAuthInterceptor::new(Arc::new(SecretString::from("test-token"))).unwrap();
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        client.connection = Some(TbankDataConnection::Live(TbankGrpcClients::new(
            channel,
            interceptor,
        )));
        client.active_credentials = Some(Arc::new(SecretString::from("test-token")));
        client.start_snapshot_task_reaper().unwrap();

        client.quote_subscriptions.insert(sber_id());
        client.schedule_quote_stream().unwrap();
        client.schedule_trade_stream(sber_id()).unwrap();
        client
            .schedule_order_book_depth_stream(sber_id(), 10)
            .unwrap();

        let expected = client.stream_health.expected_task_keys();
        assert_eq!(expected.len(), 3);
        assert!(
            expected
                .iter()
                .any(|key| key.starts_with("quotes:generation:"))
        );
        assert!(
            expected
                .iter()
                .any(|key| key.starts_with("trades:SBER_TQBR.MOEX:all:generation:"))
        );
        assert!(
            expected
                .iter()
                .any(|key| key.starts_with("book_depth:SBER_TQBR.MOEX:book:generation:"))
        );
        assert!(!client.is_connected());

        client.begin_background_shutdown("test cleanup", false);
        client.finish_session_tasks().await.unwrap();
    }

    #[test]
    fn bar_watermark_survives_broker_route_change_without_cache() {
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        client.bar_subscriptions.insert(sber_id(), sber_bar_type());
        client
            .resolved_instrument_stream_ids
            .write()
            .unwrap()
            .insert("SBER_TQBR.MOEX".to_string(), "old-route".to_string());
        record_bar_watermark(
            &client.bar_watermarks,
            sber_bar_type(),
            1_700_000_000_000_000_000,
        );

        assert_eq!(client.stream_id(sber_id()), "old-route");
        client
            .resolved_instrument_stream_ids
            .write()
            .unwrap()
            .insert("SBER_TQBR.MOEX".to_string(), "new-route".to_string());
        assert_eq!(client.stream_id(sber_id()), "new-route");

        let watermarks = snapshot_bar_watermarks(&client.bar_watermarks);
        assert_eq!(watermarks[&sber_bar_type()], 1_700_000_000_000_000_000);
        let new_route_kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("new-route".to_string(), sber_bar_type())]),
        };
        assert_eq!(
            continuity_from_bar_watermarks(&new_route_kind, &watermarks)
                .get("new-route")
                .and_then(BarContinuityTracker::latest_seen),
            Some(1_700_000_000_000_000_000)
        );
    }

    #[tokio::test]
    async fn disabling_reconnect_invalidates_readiness_and_publishes_terminal_group_state() {
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        let group_key = "bars:generation:0:group:opt_out:1m";
        let readiness_key = format!("{group_key}:instrument:SBER_TQBR");
        client.stream_health.register(group_key);
        client.stream_health.register_current(&readiness_key);
        let mut events = lifecycle_event_receiver(&client.stream_health);

        client.stop_market_data_streams("subscriptions disabled for reconnect", true);

        let stream = loop {
            match try_recv_lifecycle_event(&mut events) {
                Ok(TbankMarketDataEvent::StreamState {
                    stream_id, state, ..
                }) if stream_id == "bars:group:opt_out:1m" => break state,
                Ok(_) => continue,
                Err(error) => panic!("terminal reconnect stream event missing: {error:?}"),
            }
        };
        assert_eq!(stream, TbankMarketDataStreamState::Dead);

        let retirement = loop {
            match try_recv_lifecycle_event(&mut events) {
                Ok(TbankMarketDataEvent::StreamRetired {
                    stream_id,
                    readiness_ids,
                    ..
                }) if stream_id == "bars:group:opt_out:1m" => {
                    break readiness_ids;
                }
                Ok(_) => continue,
                Err(error) => panic!("stream retirement event missing: {error:?}"),
            }
        };
        assert_eq!(
            retirement,
            vec!["bars:group:opt_out:1m:instrument:SBER_TQBR".to_string()]
        );
    }

    #[tokio::test]
    async fn rebuilding_bar_snapshot_invalidates_readiness_and_registers_expected_groups() {
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::replace_data_event_sender(sender);
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let interceptor =
            TbankAuthInterceptor::new(Arc::new(SecretString::from("test-token"))).unwrap();
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        client.connection = Some(TbankDataConnection::Live(TbankGrpcClients::new(
            channel,
            interceptor,
        )));
        client.active_credentials = Some(Arc::new(SecretString::from("test-token")));
        client.start_snapshot_task_reaper().unwrap();
        client.bar_subscriptions.insert(sber_id(), sber_bar_type());

        client.schedule_bar_streams().unwrap();

        assert!(!client.is_connected());
        assert_eq!(
            client.scheduled_bar_continuity_keys.get("SBER_TQBR"),
            Some(&"bars:generation:1:group:0:1m:instrument:SBER_TQBR".to_string())
        );

        client
            .stream_health
            .mark_operational("bars:generation:1:group:0:1m");
        assert!(client.is_connected());
        let mut events = lifecycle_event_receiver(&client.stream_health);

        client.bar_subscriptions.clear();
        client.schedule_bar_streams().unwrap();

        assert!(client.is_connected());
        let (stream_id, readiness_ids) = loop {
            match try_recv_lifecycle_event(&mut events) {
                Ok(TbankMarketDataEvent::StreamRetired {
                    stream_id,
                    readiness_ids,
                    ..
                }) => break (stream_id, readiness_ids),
                Ok(_) => continue,
                Err(error) => panic!("stream retirement event missing: {error:?}"),
            }
        };
        assert_eq!(stream_id, "bars:group:0:1m");
        assert_eq!(
            readiness_ids,
            vec!["bars:group:0:1m:instrument:SBER_TQBR".to_string()]
        );
        assert!(client.scheduled_bar_continuity_keys.is_empty());

        client.begin_background_shutdown("test cleanup", false);
        client.finish_session_tasks().await.unwrap();
    }

    #[test]
    fn recoverable_stream_failures_are_typed_reconnect_states() {
        assert_eq!(
            TbankMarketDataStreamState::from_stage("stream_worker_normal_exit"),
            Some(TbankMarketDataStreamState::Reconnecting)
        );
        assert_eq!(
            TbankMarketDataStreamState::from_stage("stream_recovery_failed"),
            Some(TbankMarketDataStreamState::Reconnecting)
        );
        assert_eq!(
            TbankMarketDataStreamState::from_stage("stream_subscription_acked"),
            Some(TbankMarketDataStreamState::Reconnecting)
        );
        assert_eq!(
            TbankMarketDataStreamState::from_stage("stream_reconnect_exhausted"),
            Some(TbankMarketDataStreamState::Reconnecting)
        );
        assert_eq!(
            TbankMarketDataStreamState::from_stage("stream_supervisor_reconnect_exhausted"),
            Some(TbankMarketDataStreamState::Reconnecting)
        );
        assert_eq!(
            TbankMarketDataStreamState::from_stage("stream_supervisor_exhausted"),
            Some(TbankMarketDataStreamState::Dead)
        );
        assert_eq!(
            TbankMarketDataStreamState::from_stage("subscription_permanently_rejected"),
            Some(TbankMarketDataStreamState::Dead)
        );
        assert_eq!(
            TbankMarketDataStreamState::from_stage("stream_subscriptions_stopped"),
            Some(TbankMarketDataStreamState::Reconnecting)
        );
        assert_eq!(
            TbankMarketDataStreamState::from_stage("stream_snapshot_replaced"),
            None
        );
        assert_eq!(
            TbankMarketDataStreamState::from_stage("stream_subscriptions_disabled"),
            Some(TbankMarketDataStreamState::Dead)
        );
    }

    #[test]
    fn public_market_data_ids_hide_stream_generations() {
        for generation in [1, 2, 100] {
            let task_key = TbankDataClient::generation_task_key(
                &TbankDataClient::custom_book_task_key(),
                generation,
            );
            assert_eq!(
                logical_stream_id(&task_key),
                TbankBookSubscription::STREAM_ID
            );
        }
        assert_eq!(
            logical_stream_id("bars:generation:3:group:0:1m"),
            "bars:group:0:1m"
        );
        assert_eq!(
            logical_readiness_id("bars:generation:3:group:0:1m:instrument:uid"),
            "bars:group:0:1m:instrument:uid"
        );
        assert_eq!(
            logical_stream_id("bars:generation:3:poll:indicative:1m:instrument:uid"),
            "bars:poll:indicative:1m:instrument:uid"
        );
        assert_eq!(
            logical_stream_id("quotes:generation:2:group:0:depth1"),
            "quotes:group:0:depth1"
        );
        assert_eq!(
            logical_stream_id("trades:SBER_TQBR.MOEX:all:generation:4"),
            "trades:SBER_TQBR.MOEX:all"
        );
    }

    #[test]
    fn non_retryable_stream_status_terminates_the_worker() {
        let exit = permanent_stream_status(&tonic::Status::unauthenticated("expired token"));

        assert!(matches!(
            exit,
            Some(StreamWorkerExit::Permanent(reason))
                if reason.contains("non-retryable stream status")
        ));
        assert!(permanent_stream_status(&tonic::Status::unavailable("temporary outage")).is_none());
    }

    #[test]
    fn stream_restart_reuses_the_latest_shared_bar_watermark() {
        let bar_type = sber_bar_type();
        let watermarks = SharedBarWatermarks::default();
        record_bar_watermark(&watermarks, bar_type, 100);

        record_bar_watermark(&watermarks, bar_type, 90);
        record_bar_watermark(&watermarks, bar_type, 120);

        assert_eq!(snapshot_bar_watermarks(&watermarks)[&bar_type], 120);
    }

    #[test]
    fn warmup_seeds_only_subscribed_bars_from_newest_cache_entry() {
        let minute = sber_bar_type();
        let hour = sber_hour_bar_type();
        let mut cache = nautilus_common::cache::Cache::default();
        let price = Price::from("251.00");
        for (kind, seconds) in [(minute, 60_u64), (minute, 180), (minute, 120), (hour, 3600)] {
            let ts = UnixNanos::from(seconds * 1_000_000_000);
            cache
                .add_bar_historical(
                    Bar::new_checked(kind, price, price, price, price, Quantity::from(1), ts, ts)
                        .unwrap(),
                )
                .unwrap();
        }
        let client = TbankDataClient::new(TbankDataClientConfig::default()).with_cache(
            CacheView::new(std::rc::Rc::new(std::cell::RefCell::new(cache))),
        );
        let subscription = ("sber-uid".to_string(), minute);
        client.seed_bar_watermarks_from_cache(std::slice::from_ref(&subscription));
        let seeded = snapshot_bar_watermarks(&client.bar_watermarks);
        assert_eq!(seeded, HashMap::from([(minute, 180_000_000_000)]));
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([subscription.clone()]),
        };
        let trackers = continuity_from_bar_watermarks(&kind, &seeded);
        assert_eq!(
            trackers["sber-uid"].classify_live_bar(180_000_000_000),
            BarContinuityDecision::Duplicate
        );
        assert_eq!(
            trackers["sber-uid"].classify_live_bar(240_000_000_000),
            BarContinuityDecision::Accepted
        );
        record_bar_watermark(&client.bar_watermarks, minute, 240_000_000_000);
        client.seed_bar_watermarks_from_cache(&[subscription, ("sber-uid".into(), hour)]);
        assert_eq!(
            snapshot_bar_watermarks(&client.bar_watermarks),
            HashMap::from([(minute, 240_000_000_000), (hour, 3_600_000_000_000)])
        );
    }

    #[test]
    fn periodic_poll_partition_matches_materialized_broker_stream_id() {
        let client = TbankDataClient::new(TbankDataClientConfig {
            instrument_stream_ids: HashMap::from([(
                "SBER_TQBR.MOEX".to_string(),
                "index-uid".to_string(),
            )]),
            periodic_candle_poll_instrument_ids: HashSet::from(["index-uid".to_string()]),
            ..TbankDataClientConfig::default()
        });
        let subscriptions = vec![(client.stream_id(sber_id()), sber_bar_type())];

        let (poll, live) = partition_bar_stream_subscriptions(
            subscriptions,
            &client.config.periodic_candle_poll_instrument_ids,
        );

        assert_eq!(poll.len(), 1);
        assert!(live.is_empty());
        assert_eq!(poll[0].0, "index-uid");
    }

    #[test]
    fn reconnect_subscription_restore_honors_opt_out() {
        assert!(should_restore_market_data_streams(false, false));
        assert!(should_restore_market_data_streams(false, true));
        assert!(!should_restore_market_data_streams(true, false));
        assert!(should_restore_market_data_streams(true, true));
    }

    #[test]
    fn reconnect_opt_out_clears_desired_and_legacy_subscription_state() {
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        client.bar_subscriptions.insert(sber_id(), sber_bar_type());
        client.quote_subscriptions.insert(sber_id());
        client.trade_subscriptions.insert(sber_id());
        client.order_book_depth_subscriptions.insert(sber_id(), 10);
        client.subscriptions.subscribe_trades("sber-uid");

        client.clear_market_data_subscription_state();

        assert!(client.bar_subscriptions.is_empty());
        assert!(client.quote_subscriptions.is_empty());
        assert!(client.trade_subscriptions.is_empty());
        assert!(client.order_book_depth_subscriptions.is_empty());
        assert!(client.restore_subscription_requests().is_empty());
    }

    #[test]
    fn failed_nautilus_trade_subscription_does_not_enter_restore_registry() {
        use nautilus_common::{clients::DataClient, messages::data::SubscribeTrades};
        use nautilus_core::{UUID4, UnixNanos};

        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        let command = SubscribeTrades::new(
            sber_id(),
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        assert!(DataClient::subscribe_trades(&mut client, command).is_err());
        assert!(client.restore_subscription_requests().is_empty());
    }

    fn subscription_test_client() -> (
        TbankDataClient,
        tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
    ) {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::replace_data_event_sender(sender);
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let credentials = Arc::new(SecretString::from("test-token"));
        let interceptor = TbankAuthInterceptor::new(credentials.clone()).unwrap();
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        client.connection = Some(TbankDataConnection::Live(TbankGrpcClients::new(
            channel,
            interceptor,
        )));
        client.active_credentials = Some(credentials);
        client.start_snapshot_task_reaper().unwrap();
        (client, receiver)
    }

    #[tokio::test]
    async fn nautilus_bar_batch_reports_accepted_members_and_unsubscribes_by_full_type() {
        use nautilus_common::messages::data::SubscriptionError;
        use nautilus_core::UUID4;

        let (mut client, _events) = subscription_test_client();
        let other = BarType::new(
            InstrumentId::from("GAZP_TQBR.MOEX"),
            sber_bar_type().spec(),
            AggregationSource::External,
        );
        let command = SubscribeBars::new(
            [sber_bar_type(), sber_hour_bar_type(), other].as_slice(),
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );
        let error = DataClient::subscribe_bars(&mut client, command)
            .unwrap_err()
            .downcast::<SubscriptionError>()
            .unwrap();
        assert_eq!(error.bar_types_accepted, [sber_bar_type(), other]);
        let unsubscribe = UnsubscribeBars::new(
            [sber_hour_bar_type(), other].as_slice(),
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );
        DataClient::unsubscribe_bars(&mut client, &unsubscribe).unwrap();
        assert_eq!(
            client.bar_subscriptions,
            HashMap::from([(sber_id(), sber_bar_type())])
        );
        assert_eq!(client.restore_subscription_requests().len(), 1);
    }

    #[tokio::test]
    async fn nautilus_restore_and_unsubscribe_use_the_current_route_for_stable_identity() {
        use nautilus_common::{clients::DataClient, messages::data::UnsubscribeTrades};
        use nautilus_core::{UUID4, UnixNanos};

        let (mut client, _events) = subscription_test_client();
        let subscribe = SubscribeTrades::new(
            sber_id(),
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        DataClient::subscribe_trades(&mut client, subscribe).unwrap();
        let fallback_requests = client.restore_subscription_requests();
        let Some(market_data_request::Payload::SubscribeTradesRequest(request)) =
            &fallback_requests[0].payload
        else {
            panic!("expected trade restore request");
        };
        assert_eq!(request.instruments[0].instrument_id, "SBER_TQBR");

        merge_resolved_instrument_stream_ids(
            &client.resolved_instrument_stream_ids,
            HashMap::from([(
                "SBER_TQBR.MOEX".to_string(),
                "sber-canonical-uid".to_string(),
            )]),
        );
        let canonical_requests = client.restore_subscription_requests();
        let Some(market_data_request::Payload::SubscribeTradesRequest(request)) =
            &canonical_requests[0].payload
        else {
            panic!("expected trade restore request");
        };
        assert_eq!(request.instruments[0].instrument_id, "sber-canonical-uid");

        let unsubscribe = UnsubscribeTrades::new(
            sber_id(),
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );
        DataClient::unsubscribe_trades(&mut client, &unsubscribe).unwrap();
        assert!(client.restore_subscription_requests().is_empty());
    }

    #[tokio::test]
    async fn nautilus_quote_restore_uses_the_depth_one_order_book_stream() {
        use nautilus_core::UUID4;

        let (mut client, _events) = subscription_test_client();
        let command = SubscribeQuotes::new(
            sber_id(),
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        DataClient::subscribe_quotes(&mut client, command).unwrap();
        let requests = client.restore_subscription_requests();
        let Some(market_data_request::Payload::SubscribeOrderBookRequest(request)) =
            &requests[0].payload
        else {
            panic!("expected order-book restore request");
        };
        assert_eq!(request.instruments[0].depth, 1);
    }

    #[tokio::test]
    async fn nautilus_depth_restore_replaces_and_removes_all_previous_depths() {
        use std::num::NonZeroUsize;

        use nautilus_core::UUID4;

        let (mut client, _events) = subscription_test_client();
        for depth in [20, 10] {
            let command = SubscribeBookDepth::new(
                sber_id(),
                BookType::L2_MBP,
                Some(*TBANK_CLIENT_ID),
                None,
                UUID4::new(),
                UnixNanos::default(),
                NonZeroUsize::new(depth),
                false,
                None,
                None,
            );
            DataClient::subscribe_book_depth(&mut client, command).unwrap();
        }

        let requests = client.restore_subscription_requests();
        assert_eq!(requests.len(), 1);
        let Some(market_data_request::Payload::SubscribeOrderBookRequest(request)) =
            &requests[0].payload
        else {
            panic!("expected order-book restore request");
        };
        assert_eq!(request.instruments[0].depth, 10);

        let command = UnsubscribeBookDepth::new(
            sber_id(),
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );
        DataClient::unsubscribe_book_depth(&mut client, &command).unwrap();

        assert!(client.restore_subscription_requests().is_empty());
    }

    #[tokio::test]
    async fn nautilus_depth_accepts_only_tbank_supported_depths() {
        use std::num::NonZeroUsize;

        use nautilus_core::UUID4;

        for requested_depth in [1, 10, 20, 30, 40, 50] {
            let (mut client, _events) = subscription_test_client();
            let command = SubscribeBookDepth::new(
                sber_id(),
                BookType::L2_MBP,
                Some(*TBANK_CLIENT_ID),
                None,
                UUID4::new(),
                UnixNanos::default(),
                NonZeroUsize::new(requested_depth),
                false,
                None,
                None,
            );
            DataClient::subscribe_book_depth(&mut client, command).unwrap();
            let requests = client.restore_subscription_requests();
            assert_eq!(requests.len(), 1, "depth {requested_depth}");
            let Some(market_data_request::Payload::SubscribeOrderBookRequest(request)) =
                &requests[0].payload
            else {
                panic!("expected order-book restore request");
            };
            assert_eq!(
                request.instruments[0].depth, requested_depth as i32,
                "depth {requested_depth}"
            );
        }

        for requested_depth in [2, 5, 9, 11, 49] {
            let mut client = TbankDataClient::new(TbankDataClientConfig::default());
            let command = SubscribeBookDepth::new(
                sber_id(),
                BookType::L2_MBP,
                Some(*TBANK_CLIENT_ID),
                None,
                UUID4::new(),
                UnixNanos::default(),
                NonZeroUsize::new(requested_depth),
                false,
                None,
                None,
            );
            let error = DataClient::subscribe_book_depth(&mut client, command)
                .expect_err("broker-invalid depths must be rejected");
            assert!(error.to_string().contains("supports order book depths"));
            assert!(client.restore_subscription_requests().is_empty());
        }
    }

    #[tokio::test]
    async fn nautilus_quote_and_depth_one_share_restore_stream_until_both_unsubscribe() {
        use std::num::NonZeroUsize;

        use nautilus_core::UUID4;

        let (mut client, _events) = subscription_test_client();
        let quote = SubscribeQuotes::new(
            sber_id(),
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );
        DataClient::subscribe_quotes(&mut client, quote).unwrap();
        let depth = SubscribeBookDepth::new(
            sber_id(),
            BookType::L2_MBP,
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            NonZeroUsize::new(1),
            false,
            None,
            None,
        );
        DataClient::subscribe_book_depth(&mut client, depth).unwrap();
        assert_eq!(client.restore_subscription_requests().len(), 1);

        let quote = UnsubscribeQuotes::new(
            sber_id(),
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );
        DataClient::unsubscribe_quotes(&mut client, &quote).unwrap();
        assert_eq!(client.restore_subscription_requests().len(), 1);

        let depth = UnsubscribeBookDepth::new(
            sber_id(),
            Some(*TBANK_CLIENT_ID),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );
        DataClient::unsubscribe_book_depth(&mut client, &depth).unwrap();
        assert!(client.restore_subscription_requests().is_empty());
    }

    #[tokio::test]
    async fn reconnect_without_bar_watermark_does_not_fail_recovery() {
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let interceptor =
            TbankAuthInterceptor::new(Arc::new(SecretString::from("test-token"))).unwrap();
        let mut market_data_client = TbankGrpcClients::new(channel, interceptor).market_data;
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("sber-uid".to_string(), sber_bar_type())]),
        };
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        let sender = sender.into();
        let stream_health = MarketDataStreamHealth::default();
        let outcome = reconnect_catch_up_bars(
            RecoveryCause::Reconnect,
            "bars:group:0:1m",
            &kind,
            &mut market_data_client,
            &Arc::new(std::sync::Mutex::new(HashMap::new())),
            &HashMap::new(),
            TbankCandleTimestampMode::StartAsBarEnd,
            &sender,
            &mut HashMap::new(),
            1,
            &TbankDataClientConfig::default(),
            &HistoricalRequestLimiter::new(Duration::ZERO),
            &Arc::new(RwLock::new(HashMap::new())),
            &stream_health,
            true,
        )
        .await;

        assert_eq!(outcome.checked, 0);
        assert_eq!(outcome.backfilled, 0);
        assert_eq!(outcome.failed, 0);
    }

    #[test]
    fn superseded_recovery_does_not_publish_prepared_bars() {
        let bar = nautilus_bar_from_candle(
            &Candle {
                interval: SubscriptionInterval::OneMinute as i32,
                open: q(250, 0),
                high: q(252, 0),
                low: q(249, 0),
                close: q(251, 0),
                volume: 42,
                time: Some(ts(1_000)),
                instrument_uid: "sber-uid".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                ..Candle::default()
            },
            sber_bar_type(),
            sber_market_data_metadata(),
            TbankCandleTimestampMode::StartAsBarEnd,
            UnixNanos::from(1_070_000_000_000_u64),
        )
        .unwrap();
        let stream_health = MarketDataStreamHealth::default();
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let sender = sender.into();

        assert_eq!(
            publish_recovery_batch_if_current(
                &stream_health,
                "bars:generation:old:group:0",
                &sender,
                &[bar],
                |_| {},
            )
            .unwrap(),
            RecoveryPublication::Superseded
        );
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn quote_subscriptions_are_chunked_at_broker_stream_limit() {
        let subscriptions = (0..301)
            .map(|index| {
                (
                    format!("uid-{index:03}"),
                    InstrumentId::from(format!("S{index:03}.MOEX")),
                )
            })
            .collect::<Vec<_>>();

        let groups = quote_subscription_groups(&subscriptions);

        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].0.len(), MAX_SUBSCRIPTIONS_PER_STREAM);
        assert_eq!(groups[0].1.len(), MAX_SUBSCRIPTIONS_PER_STREAM);
        assert_eq!(groups[1].0.len(), 1);
        assert_eq!(groups[1].1.len(), 1);
    }

    #[tokio::test]
    async fn managed_stream_task_reports_panic_to_supervisor() {
        let result = std::panic::AssertUnwindSafe(async {
            panic!("synthetic stream panic");
        })
        .catch_unwind()
        .await;

        let payload = result.unwrap_err();
        assert_eq!(
            panic_payload_message(payload.as_ref()),
            "synthetic stream panic"
        );
    }

    #[test]
    fn pre_ack_quote_after_reconnect_uses_refreshed_precision() {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let sender = sender.into();
        let kind = TbankStreamKind::Quotes {
            instrument_ids: HashMap::from([("sber-uid".to_string(), sber_id())]),
        };
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::Orderbook(OrderBook {
                bids: vec![Order {
                    price: q(250, 0),
                    quantity: 2,
                }],
                asks: vec![Order {
                    price: q(251, 10_000_000),
                    quantity: 3,
                }],
                time: Some(ts(1_000)),
                instrument_uid: "sber-uid".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                ..OrderBook::default()
            })),
            ..MarketDataResponse::default()
        };
        let mut buffered = VecDeque::from([(response, UnixNanos::from(1_000_000_000_000_u64), 0)]);
        let metadata = Arc::new(RwLock::new(HashMap::from([(
            "sber-uid".to_string(),
            MarketDataInstrumentMetadata {
                price_precision: 0,
                ..sber_market_data_metadata()
            },
        )])));
        let watermarks = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let stream_health = MarketDataStreamHealth::default();
        stream_health.register("quotes:group:0:depth1");
        let mut attempt = 2;

        let lifecycle = SessionPublicationFence::default();
        assert!(
            commit_refreshed_instrument_catalogue(
                &lifecycle,
                lifecycle.advance(),
                &sender,
                test_resolved_catalogue(
                    HashMap::new(),
                    HashMap::from([("sber-uid".into(), sber_market_data_metadata())])
                ),
                &SharedInstrumentStreamIds::default(),
                &metadata,
            )
            .unwrap()
        );
        assert!(matches!(
            receiver.try_recv(),
            Ok(DataEvent::Data(Data::Instrument(_)))
        ));
        drain_pre_ack_messages(
            &mut buffered,
            &sender,
            &kind,
            &metadata,
            &watermarks,
            TbankCandleTimestampMode::StartAsBarEnd,
            "quotes:group:0:depth1",
            &stream_health,
            &HashMap::new(),
            &mut HashMap::new(),
            &mut attempt,
        );

        assert!(buffered.is_empty());
        assert_eq!(attempt, 0);
        let DataEvent::Data(Data::Quote(quote)) = receiver.try_recv().unwrap() else {
            panic!("expected buffered quote");
        };
        assert_eq!(quote.bid_price.precision, 2);
        assert_eq!(quote.ask_price.precision, 2);
        assert_eq!(quote.ask_price, Price::from("251.01"));
    }

    #[test]
    fn stream_id_uses_ticker_class_fallback_for_moex_instrument_ids() {
        assert_eq!(instrument_stream_id(sber_id()), "SBER_TQBR");
    }

    #[test]
    fn configured_stream_id_uses_tbank_uid_for_nautilus_instrument() {
        let client = TbankDataClient::new(TbankDataClientConfig {
            instrument_stream_ids: HashMap::from([(
                "SBER_TQBR.MOEX".to_string(),
                "sber-real-uid".to_string(),
            )]),
            ..TbankDataClientConfig::default()
        });

        assert_eq!(client.stream_id(sber_id()), "sber-real-uid");
    }

    #[test]
    fn instrument_refresh_replaces_changed_and_adds_stream_routes() {
        let client = TbankDataClient::new(TbankDataClientConfig::default());
        client
            .resolved_instrument_stream_ids
            .write()
            .unwrap()
            .insert(
                "SBER_TQBR.MOEX".to_string(),
                "sber-existing-uid".to_string(),
            );

        merge_resolved_instrument_stream_ids(
            &client.resolved_instrument_stream_ids,
            HashMap::from([
                (
                    "SBER_TQBR.MOEX".to_string(),
                    "sber-refreshed-uid".to_string(),
                ),
                ("GAZP_TQBR.MOEX".to_string(), "gazp-new-uid".to_string()),
            ]),
        );

        assert_eq!(client.stream_id(sber_id()), "sber-refreshed-uid");
        assert_eq!(
            client.stream_id("GAZP_TQBR.MOEX".parse().unwrap()),
            "gazp-new-uid"
        );
    }

    #[tokio::test]
    async fn instrument_refresh_task_follows_client_lifecycle() {
        let mut disabled = TbankDataClient::new(TbankDataClientConfig {
            instrument_refresh_interval: Duration::ZERO,
            ..TbankDataClientConfig::default()
        });
        let spawner = disabled.session_tasks.spawner().unwrap();
        let (disabled_sender, _disabled_receiver) = tokio::sync::mpsc::unbounded_channel();
        disabled
            .schedule_instrument_refresh(&spawner, 1, disabled_sender.into())
            .unwrap();
        assert!(disabled.instrument_refresh_task.is_none());

        let mut enabled = TbankDataClient::new(TbankDataClientConfig {
            instrument_refresh_interval: Duration::from_secs(60 * 60),
            ..TbankDataClientConfig::default()
        });
        enabled.active_credentials = Some(Arc::new(SecretString::from("test-token")));
        let spawner = enabled.session_tasks.spawner().unwrap();
        let (enabled_sender, _enabled_receiver) = tokio::sync::mpsc::unbounded_channel();
        enabled
            .schedule_instrument_refresh(&spawner, 1, enabled_sender.into())
            .unwrap();
        let cancellation = enabled.instrument_refresh_task.clone().unwrap();
        enabled.disconnect();
        assert!(cancellation.is_cancelled());
        assert!(enabled.instrument_refresh_task.is_none());
        enabled.disconnect_async().await.unwrap();
    }

    #[tokio::test]
    async fn async_disconnect_drains_session_tasks_and_old_spawners_cannot_cross_generations() {
        struct DropGuard(Arc<std::sync::atomic::AtomicBool>);

        impl Drop for DropGuard {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let task_dropped = Arc::clone(&dropped);
        let started = Arc::new(tokio::sync::Notify::new());
        let task_started = Arc::clone(&started);
        let started_notification = started.notified();
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        let old_spawner = client.session_tasks.spawner().unwrap();
        let old_cancellation = client.session_cancellation.clone();
        client
            .spawn_session_task(
                &old_spawner,
                "test-historical-request",
                TaskCancellation::new(),
                async move {
                    let _guard = DropGuard(task_dropped);
                    task_started.notify_one();
                    std::future::pending::<()>().await;
                },
            )
            .unwrap();
        started_notification.await;

        client.disconnect_async().await.unwrap();

        assert!(dropped.load(Ordering::Acquire));
        assert!(old_cancellation.is_cancelled());
        assert!(client.is_disconnected());

        client.prepare_session_generation().await.unwrap();
        assert!(old_spawner.spawn(async {}).is_err());
        assert!(!client.session_cancellation.is_cancelled());
        let new_spawner = client.session_tasks.spawner().unwrap();
        new_spawner.spawn(async {}).unwrap();
        client.disconnect_async().await.unwrap();
    }

    #[test]
    fn reconnect_resolution_rebuilds_runtime_streams_from_explicit_config() {
        let client = TbankDataClient::new(TbankDataClientConfig {
            instrument_stream_ids: HashMap::from([(
                "SBER_TQBR.MOEX".to_string(),
                "sber-current-uid".to_string(),
            )]),
            ..TbankDataClientConfig::default()
        });
        let future = crate::instruments::TbankMarketDataInstrumentMetadata {
            instrument_id: "Si-9.26_SPBFUT.MOEX".to_string(),
            instrument_uid: "si-current-uid".to_string(),
            lot_size: 1,
            price_precision: 0,
        };
        let share = crate::instruments::TbankMarketDataInstrumentMetadata {
            instrument_id: "SBER_TQBR.MOEX".to_string(),
            instrument_uid: "sber-current-uid".to_string(),
            lot_size: 10,
            price_precision: 2,
        };

        let (first_streams, _) = resolve_instrument_metadata(
            &client.config.instrument_stream_ids,
            &HashMap::new(),
            [&share, &future],
        )
        .unwrap();
        assert!(first_streams.contains_key("Si-9.26_SPBFUT.MOEX"));

        let (reconnected_streams, _) = resolve_instrument_metadata(
            &client.config.instrument_stream_ids,
            &HashMap::new(),
            [&share],
        )
        .unwrap();
        assert!(!reconnected_streams.contains_key("Si-9.26_SPBFUT.MOEX"));
        assert_eq!(
            reconnected_streams.get("SBER_TQBR.MOEX"),
            Some(&"sber-current-uid".to_string())
        );
    }

    #[test]
    fn instrument_metadata_resolution_is_atomic_on_configured_uid_mismatch() {
        let configured = HashMap::from([
            (
                "GAZP_TQBR.MOEX".to_string(),
                "gazp-configured-uid".to_string(),
            ),
            ("SBER_TQBR.MOEX".to_string(), "stale-sber-uid".to_string()),
        ]);
        let provider_metadata = [
            crate::instruments::TbankMarketDataInstrumentMetadata {
                instrument_id: "GAZP_TQBR.MOEX".to_string(),
                instrument_uid: "gazp-configured-uid".to_string(),
                lot_size: 10,
                price_precision: 2,
            },
            crate::instruments::TbankMarketDataInstrumentMetadata {
                instrument_id: "SBER_TQBR.MOEX".to_string(),
                instrument_uid: "sber-provider-uid".to_string(),
                lot_size: 10,
                price_precision: 2,
            },
        ];

        let error = resolve_instrument_metadata(&configured, &HashMap::new(), &provider_metadata)
            .unwrap_err();

        assert!(error.to_string().contains("stale-sber-uid"));
        assert_eq!(configured["SBER_TQBR.MOEX"], "stale-sber-uid");
    }

    #[test]
    fn configured_indicative_metadata_marks_registered_id_as_canonical() {
        let indicative_instruments = HashMap::from([(
            "IMOEX2.MOEX".to_string(),
            TbankIndicativeInstrumentConfig {
                currency: "RUB".to_string(),
                price_increment: Decimal::ONE,
            },
        )]);
        let provider_metadata = [crate::instruments::TbankMarketDataInstrumentMetadata {
            instrument_id: "IMOEX2.MOEX".to_string(),
            instrument_uid: "imoex2-uid".to_string(),
            lot_size: 1,
            price_precision: 0,
        }];

        let (_, metadata) = resolve_instrument_metadata(
            &HashMap::new(),
            &indicative_instruments,
            &provider_metadata,
        )
        .unwrap();

        assert!(metadata["IMOEX2.MOEX"].preserve_instrument_id);
        assert!(metadata["imoex2-uid"].preserve_instrument_id);
    }

    #[test]
    fn instrument_publication_requires_a_live_runner_sender() {
        assert!(try_get_data_event_sender().is_none());
        assert!(matches!(
            required_data_event_sender(None),
            Err(TbankAdapterError::DataEventPublicationFailed(_))
        ));
    }

    #[tokio::test]
    async fn connect_requires_a_live_runner_sender_before_any_network_use() {
        assert!(try_get_data_event_sender().is_none());
        let mut client = TbankDataClient::new(TbankDataClientConfig {
            token: Some(SecretString::from("test-token")),
            endpoint: Some("http://127.0.0.1:1".to_string()),
            ..TbankDataClientConfig::default()
        });

        let error = client.connect().await.unwrap_err();

        assert!(matches!(
            error,
            TbankAdapterError::DataEventPublicationFailed(_)
        ));
        assert!(client.connection.is_none());
    }

    #[tokio::test]
    async fn historical_download_connects_without_a_live_runner_sender() {
        assert!(try_get_data_event_sender().is_none());
        let mut client = TbankDataClient::new(TbankDataClientConfig {
            token: Some(SecretString::from("test-token")),
            endpoint: Some("http://127.0.0.1:1".to_string()),
            ..TbankDataClientConfig::default()
        });

        let error = client.connect_historical_download().await.unwrap_err();

        // The historical path fails on transport, never on data-event publication: it
        // runs before a LiveNode binds its thread-local sender.
        assert!(!matches!(
            error,
            TbankAdapterError::DataEventPublicationFailed(_)
        ));
        assert!(client.connection.is_none());
        assert!(client.data_event_sender.is_none());
    }

    #[tokio::test]
    async fn historical_download_is_noop_when_channel_is_already_open() {
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let interceptor =
            TbankAuthInterceptor::new(Arc::new(SecretString::from("test-token"))).unwrap();
        let mut client = TbankDataClient::new(TbankDataClientConfig::default());
        client.connection = Some(TbankDataConnection::HistoricalDownload(
            TbankGrpcClients::new(channel, interceptor),
        ));
        client.active_credentials = Some(Arc::new(SecretString::from("test-token")));

        client.connect_historical_download().await.unwrap();

        assert!(!client.is_connected());
        client.begin_background_shutdown("test cleanup", false);
        client.finish_session_tasks().await.unwrap();
    }

    #[tokio::test]
    async fn live_connect_does_not_treat_historical_channel_as_live_connection() {
        assert!(try_get_data_event_sender().is_none());
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let interceptor =
            TbankAuthInterceptor::new(Arc::new(SecretString::from("test-token"))).unwrap();
        let mut client = TbankDataClient::new(TbankDataClientConfig {
            token: Some(SecretString::from("test-token")),
            endpoint: Some("http://127.0.0.1:1".to_string()),
            ..TbankDataClientConfig::default()
        });
        client.connection = Some(TbankDataConnection::HistoricalDownload(
            TbankGrpcClients::new(channel, interceptor),
        ));
        client.active_credentials = Some(Arc::new(SecretString::from("test-token")));

        let error = client.connect().await.unwrap_err();

        assert!(matches!(
            error,
            TbankAdapterError::DataEventPublicationFailed(_)
        ));
        assert!(!client.is_connected());
        assert!(matches!(
            client.connection,
            Some(TbankDataConnection::HistoricalDownload(_))
        ));
    }

    #[tokio::test]
    async fn stream_message_idle_timeout_returns_timeout_outcome() {
        let result = next_stream_message_with_idle_timeout::<MarketDataResponse, _>(
            std::future::pending(),
            Duration::from_millis(1),
        )
        .await;

        assert!(matches!(result, StreamMessageOutcome::IdleTimeout));
    }

    #[tokio::test]
    async fn stream_message_success_beats_idle_timeout() {
        let response = MarketDataResponse::default();
        let result = next_stream_message_with_idle_timeout(
            async { Ok::<_, tonic::Status>(Some(response)) },
            Duration::from_secs(60),
        )
        .await;

        assert!(matches!(result, StreamMessageOutcome::Message(_)));
    }

    #[test]
    fn one_minute_history_requests_are_chunked_without_aggregate_limit() {
        let one_day = crate::market_data::candles::ONE_DAY_NANOS;
        let requests = TbankDataClient::build_1m_candle_requests(
            "sber-real-uid",
            0,
            one_day * 2 + ONE_MINUTE_NANOS,
        )
        .unwrap();

        assert_eq!(requests.len(), 3);
        assert!(requests.iter().all(|request| request.limit.is_none()));
        assert!(requests.iter().all(|request| {
            request.interval == CandleInterval::CandleInterval1Min as i32
                && request.instrument_id.as_deref() == Some("sber-real-uid")
        }));
        assert_eq!(request_from_nanos(&requests[0]), 0);
        assert_eq!(request_to_nanos(&requests[0]), one_day);
        assert_eq!(request_from_nanos(&requests[1]), one_day);
        assert_eq!(request_to_nanos(&requests[1]), one_day * 2);
        assert_eq!(request_from_nanos(&requests[2]), one_day * 2);
        assert_eq!(
            request_to_nanos(&requests[2]),
            one_day * 2 + ONE_MINUTE_NANOS
        );
    }

    fn request_from_nanos(request: &GetCandlesRequest) -> i128 {
        crate::common::time::timestamp_to_unix_nanos(request.from.as_ref().unwrap()).unwrap()
    }

    fn request_to_nanos(request: &GetCandlesRequest) -> i128 {
        crate::common::time::timestamp_to_unix_nanos(request.to.as_ref().unwrap()).unwrap()
    }

    #[test]
    fn reconnect_schedule_advances_until_usable_stream_data_resets_attempt() {
        let reconnect_policy = crate::config::TbankReconnectPolicy {
            jitter: false,
            ..crate::config::TbankReconnectPolicy::default()
        };
        let mut attempt = 12;
        let schedule = plan_next_market_data_reconnect(&reconnect_policy, 100, &mut attempt)
            .expect("reconnect should be scheduled");

        assert_eq!(attempt, 13);
        assert_eq!(schedule.attempt, 12);
        assert_eq!(schedule.delay, Duration::from_millis(30_000));
    }

    #[test]
    fn exhausted_reconnect_budget_does_not_schedule_sleep() {
        let mut attempt = 2;

        let schedule = plan_next_market_data_reconnect(
            &crate::config::TbankReconnectPolicy::default(),
            3,
            &mut attempt,
        );

        assert!(schedule.is_none());
        assert_eq!(attempt, 3);
    }

    #[test]
    fn candle_stream_message_resets_reconnect_attempt() {
        let mut attempt = 12;
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("uid0".to_string(), sber_bar_type())]),
        };
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::Candle(Candle {
                instrument_uid: "uid0".to_string(),
                time: Some(ts(1_700_000_000)),
                ..Default::default()
            })),
            ..MarketDataResponse::default()
        };

        let reset = reset_reconnect_attempt_if_usable(
            is_usable_market_data_response(&response, &kind),
            &mut attempt,
        );

        assert!(reset);
        assert_eq!(attempt, 0);
    }

    #[test]
    fn subscription_ack_does_not_reset_reconnect_attempt() {
        let mut attempt = 12;
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("uid0".to_string(), sber_bar_type())]),
        };
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::SubscribeCandlesResponse(
                SubscribeCandlesResponse::default(),
            )),
            ..MarketDataResponse::default()
        };

        let reset = reset_reconnect_attempt_if_usable(
            is_usable_market_data_response(&response, &kind),
            &mut attempt,
        );

        assert!(is_market_data_subscription_ack(&response, &kind));
        assert!(!reset);
        assert_eq!(attempt, 12);
    }

    #[test]
    fn rejected_subscription_ack_keeps_status_without_tracking_id() {
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("uid0".to_string(), sber_bar_type())]),
        };
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::SubscribeCandlesResponse(
                SubscribeCandlesResponse {
                    tracking_id: "tracking-123".to_string(),
                    candles_subscriptions: vec![CandleSubscription {
                        instrument_uid: "uid0".to_string(),
                        subscription_status: SubscriptionStatus::SourceIsInvalid as i32,
                        ..CandleSubscription::default()
                    }],
                },
            )),
            ..MarketDataResponse::default()
        };

        let error = validate_market_data_subscription_ack(&response, &kind).unwrap_err();

        assert!(!error.reason.contains("tracking-123"));
        assert!(error.reason.contains("instrument_uid=uid0"));
        assert!(
            error
                .reason
                .contains("SUBSCRIPTION_STATUS_SOURCE_IS_INVALID")
        );
        assert!(!error.retryable);
    }

    #[test]
    fn partial_subscription_ack_is_scoped_to_rejected_instruments() {
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([
                ("uid-ok".to_string(), sber_bar_type()),
                ("uid-retry".to_string(), sber_bar_type()),
                ("uid-dead".to_string(), sber_bar_type()),
            ]),
        };
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::SubscribeCandlesResponse(
                SubscribeCandlesResponse {
                    tracking_id: "tracking-partial".to_string(),
                    candles_subscriptions: vec![
                        CandleSubscription {
                            instrument_uid: "uid-ok".to_string(),
                            subscription_status: SubscriptionStatus::Success as i32,
                            ..CandleSubscription::default()
                        },
                        CandleSubscription {
                            instrument_uid: "uid-retry".to_string(),
                            subscription_status: SubscriptionStatus::LimitIsExceeded as i32,
                            ..CandleSubscription::default()
                        },
                        CandleSubscription {
                            instrument_uid: "uid-dead".to_string(),
                            subscription_status: SubscriptionStatus::SourceIsInvalid as i32,
                            ..CandleSubscription::default()
                        },
                    ],
                },
            )),
            ..MarketDataResponse::default()
        };

        let rejection = validate_market_data_subscription_ack(&response, &kind).unwrap_err();

        assert!(rejection.is_partial());
        assert_eq!(rejection.acknowledged_count, 3);
        assert_eq!(rejection.failures.len(), 2);
        assert_eq!(rejection.failures[0].instrument_uid, "uid-retry");
        assert!(rejection.failures[0].retryable);
        assert_eq!(rejection.failures[1].instrument_uid, "uid-dead");
        assert!(!rejection.failures[1].retryable);
        assert!(!rejection.retryable);
    }

    #[test]
    fn permanent_partial_bar_rejection_keeps_group_degraded_and_fails_readiness() {
        let task_key = "bars:generation:1:group:0:1m";
        let readiness_key = format!("{task_key}:instrument:uid-dead");
        let health = MarketDataStreamHealth::default();
        health.register(task_key);
        health.register_current(&readiness_key);
        health.mark_operational(task_key);
        let mut events = lifecycle_event_receiver(&health);
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("uid-dead".to_string(), sber_bar_type())]),
        };
        let rejection = SubscriptionAckRejection {
            reason: "permanent rejection".to_string(),
            retryable: false,
            acknowledged_count: 2,
            failures: vec![SubscriptionFailure {
                instrument_uid: "uid-dead".to_string(),
                reason: "source is invalid".to_string(),
                retryable: false,
            }],
        };

        assert!(mark_permanent_bar_rejections(
            task_key,
            &kind,
            &rejection,
            &HashMap::new(),
            &health,
        ));
        assert!(!health.is_operational());

        let event = loop {
            match try_recv_lifecycle_event(&mut events) {
                Ok(TbankMarketDataEvent::CandleReadiness {
                    readiness_id,
                    state,
                    instrument_uid,
                    ..
                }) if readiness_id == "bars:group:0:1m:instrument:uid-dead" => {
                    break (state, instrument_uid);
                }
                Ok(_) => continue,
                Err(error) => panic!("permanent rejection readiness event missing: {error:?}"),
            }
        };
        assert_eq!(event.0, TbankCandleReadinessState::Failed);
        assert_eq!(event.1, "uid-dead");
    }

    #[test]
    fn retryable_partial_candle_failure_gets_an_isolated_stream_subscription() {
        let bar_type = sber_bar_type();

        let (task_key, request, kind, continuity_keys) =
            isolated_retryable_bar_stream("bars:group:0:1m", "uid-retry", bar_type);

        assert_eq!(task_key, "bars:group:0:1m:retry:uid-retry");
        let candles = request.subscribe_candles_request.unwrap();
        assert_eq!(candles.instruments.len(), 1);
        assert_eq!(candles.instruments[0].instrument_id, "uid-retry");
        assert_eq!(
            candles.candle_source_type,
            Some(get_candles_request::CandleSource::Exchange as i32)
        );
        let TbankStreamKind::Bars { bar_types } = kind else {
            panic!("expected isolated bars stream");
        };
        assert_eq!(bar_types.get("uid-retry"), Some(&bar_type));
        assert_eq!(
            continuity_keys.get("uid-retry").map(String::as_str),
            Some("bars:group:0:1m:instrument:uid-retry")
        );
    }

    #[tokio::test]
    async fn task_group_drains_isolated_child_after_parent_retry_budget_exhaustion() {
        let health = Arc::new(MarketDataStreamHealth::default());
        let parent_key = "bars:group:0:1m";
        let child_key = "bars:group:0:1m:retry:uid-retry";
        health.register(parent_key);
        health.register(child_key);

        let tasks = TaskGroup::new();
        let spawner = tasks.spawner().unwrap();
        let child_reconnected = Arc::new(tokio::sync::Notify::new());
        let child_reconnected_task = child_reconnected.clone();
        let child_health = health.clone();
        let (child_completed_sender, child_completed_receiver) = tokio::sync::oneshot::channel();
        spawner
            .spawn(async move {
                child_reconnected_task.notified().await;
                child_health.mark_operational(child_key);
                let _ = child_completed_sender.send(());
            })
            .unwrap();

        health.mark_reconnecting(parent_key);
        child_reconnected.notify_one();
        health.mark_operational(parent_key);
        child_completed_receiver.await.unwrap();
        assert!(health.is_operational());

        tasks.begin_shutdown();
        tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn subscription_scope_cancels_child_while_task_group_retains_join_ownership() {
        struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);

        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    let _ = sender.send(());
                }
            }
        }

        let health = Arc::new(MarketDataStreamHealth::default());
        let task_key = "bars:generation:1:retry:uid".to_string();
        health.register(&task_key);
        let tasks = TaskGroup::new();
        let spawner = tasks.spawner().unwrap();
        let cancellation = TaskCancellation::new();
        let task_cancellation = cancellation.clone();
        let (started_sender, started_receiver) = tokio::sync::oneshot::channel();
        let (dropped_sender, dropped_receiver) = tokio::sync::oneshot::channel();
        spawn_task_in_generation(
            &spawner,
            "market-data-isolated-bar-retry",
            task_cancellation,
            async move {
                let _notify = NotifyOnDrop(Some(dropped_sender));
                let _ = started_sender.send(());
                std::future::pending::<()>().await;
            },
        )
        .unwrap();
        let mut owner = CancelTasksOnDrop::default();
        owner.push_with_health_cleanup(cancellation, health.clone(), task_key.clone());
        started_receiver.await.unwrap();

        drop(owner);
        tokio::time::timeout(Duration::from_secs(1), dropped_receiver)
            .await
            .expect("subscription cancellation did not stop its child")
            .expect("child drop notification was lost");
        assert!(!health.is_current_task_key(&task_key));

        tasks.begin_shutdown();
        tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[test]
    fn trade_subscription_ack_ignores_other_instruments_failures() {
        let kind = TbankStreamKind::Trades {
            instrument_id: "SBER_TQBR.MOEX".parse().unwrap(),
            instrument_uid: "uid-ok".to_string(),
        };
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::SubscribeTradesResponse(
                SubscribeTradesResponse {
                    tracking_id: "tracking-trades".to_string(),
                    trade_subscriptions: vec![
                        TradeSubscription {
                            instrument_uid: "uid-ok".to_string(),
                            subscription_status: SubscriptionStatus::Success as i32,
                            ..TradeSubscription::default()
                        },
                        TradeSubscription {
                            instrument_uid: "uid-dead".to_string(),
                            subscription_status: SubscriptionStatus::SourceIsInvalid as i32,
                            ..TradeSubscription::default()
                        },
                    ],
                    ..SubscribeTradesResponse::default()
                },
            )),
            ..MarketDataResponse::default()
        };

        assert!(validate_market_data_subscription_ack(&response, &kind).is_ok());
    }

    #[test]
    fn all_failed_mixed_ack_requires_retryability_partition() {
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([
                ("uid-retry".to_string(), sber_bar_type()),
                ("uid-dead".to_string(), sber_bar_type()),
            ]),
        };
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::SubscribeCandlesResponse(
                SubscribeCandlesResponse {
                    tracking_id: "tracking-mixed".to_string(),
                    candles_subscriptions: vec![
                        CandleSubscription {
                            instrument_uid: "uid-retry".to_string(),
                            subscription_status: SubscriptionStatus::TooManyRequests as i32,
                            ..CandleSubscription::default()
                        },
                        CandleSubscription {
                            instrument_uid: "uid-dead".to_string(),
                            subscription_status: SubscriptionStatus::SourceIsInvalid as i32,
                            ..CandleSubscription::default()
                        },
                    ],
                },
            )),
            ..MarketDataResponse::default()
        };

        let rejection = validate_market_data_subscription_ack(&response, &kind).unwrap_err();

        assert!(!rejection.is_partial());
        assert!(rejection.has_mixed_retryability());
    }

    #[test]
    fn transient_subscription_ack_remains_retryable() {
        let failure =
            subscription_failure("uid0", SubscriptionStatus::TooManyRequests as i32).unwrap();

        assert!(failure.retryable);
        assert!(
            failure
                .reason
                .contains("SUBSCRIPTION_STATUS_TOO_MANY_REQUESTS")
        );
    }

    #[test]
    fn latest_closed_minute_bar_ts_event_rounds_down_to_minute() {
        let now = Utc
            .with_ymd_and_hms(2026, 5, 21, 14, 48, 37)
            .single()
            .unwrap()
            + chrono::Duration::milliseconds(123);

        assert_eq!(
            latest_closed_minute_bar_ts_event(now),
            1_779_374_880_000_000_000
        );
    }

    #[test]
    fn indicative_poll_continuity_key_is_instrument_scoped() {
        assert_eq!(
            periodic_candle_stream_key(7, "imoex2-uid"),
            "bars:generation:7:poll:indicative:1m:instrument:imoex2-uid"
        );
    }

    #[test]
    fn indicative_poll_initializes_cursor_once() {
        let mut next_from = HashMap::new();
        let bar_type = sber_bar_type();

        assert_eq!(periodic_candle_poll_from(&mut next_from, bar_type, 60), 60);
        assert_eq!(periodic_candle_poll_from(&mut next_from, bar_type, 120), 60);
    }

    #[test]
    fn stream_task_key_includes_stream_id_and_stream_shape() {
        assert_eq!(
            stream_task_key("bars", "SBER_TQBR", "1m"),
            "bars:SBER_TQBR:1m"
        );
        assert_eq!(
            stream_task_key("book_depth", "SBER_TQBR", "book"),
            "book_depth:SBER_TQBR:book"
        );
    }

    #[test]
    fn stream_candle_maps_to_nautilus_bar() {
        let candle = Candle {
            interval: SubscriptionInterval::OneMinute as i32,
            open: q(250, 0),
            high: q(252, 0),
            low: q(249, 0),
            close: q(251, 0),
            volume: 42,
            time: Some(ts(1_000)),
            instrument_uid: "uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            ..Candle::default()
        };

        let bar = nautilus_bar_from_candle(
            &candle,
            sber_bar_type(),
            sber_market_data_metadata(),
            TbankCandleTimestampMode::StartAsBarEnd,
            UnixNanos::from(1_070_000_000_000_u64),
        )
        .unwrap();

        assert_eq!(bar.bar_type.instrument_id(), sber_id());
        assert_eq!(bar.close.as_f64(), 251.0);
        assert_eq!(bar.volume.as_f64(), 420.0);
        assert_eq!(bar.ts_event.as_u64(), 1_060_000_000_000);
        assert_eq!(bar.ts_init.as_u64(), 1_070_000_000_000);
    }

    #[test]
    fn batched_stream_candle_routes_by_instrument_uid() {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let sender = sender.into();
        let candle = Candle {
            interval: SubscriptionInterval::OneMinute as i32,
            open: q(250, 0),
            high: q(252, 0),
            low: q(249, 0),
            close: q(251, 0),
            volume: 42,
            time: Some(ts(1_000)),
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            ..Candle::default()
        };
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("sber-uid".to_string(), sber_bar_type())]),
        };

        publish_market_data_response(
            &sender,
            MarketDataResponse {
                payload: Some(market_data_response::Payload::Candle(candle)),
                ..MarketDataResponse::default()
            },
            &kind,
            &Arc::new(RwLock::new(HashMap::from([(
                "sber-uid".to_string(),
                sber_market_data_metadata(),
            )]))),
            TbankCandleTimestampMode::StartAsBarEnd,
            UnixNanos::from(1_070_000_000_000_u64),
            0,
        )
        .unwrap();

        assert!(matches!(
            receiver.try_recv().unwrap(),
            DataEvent::Data(Data::Bar(_))
        ));
    }

    #[test]
    fn batched_stream_rejects_unknown_candle_uid() {
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        let sender = sender.into();
        let candle = Candle {
            interval: SubscriptionInterval::OneMinute as i32,
            close: q(251, 0),
            volume: 42,
            time: Some(ts(1_000)),
            instrument_uid: "unknown-uid".to_string(),
            ..Candle::default()
        };
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("sber-uid".to_string(), sber_bar_type())]),
        };

        let error = publish_market_data_response(
            &sender,
            MarketDataResponse {
                payload: Some(market_data_response::Payload::Candle(candle)),
                ..MarketDataResponse::default()
            },
            &kind,
            &Arc::new(RwLock::new(HashMap::new())),
            TbankCandleTimestampMode::StartAsBarEnd,
            UnixNanos::from(1_070_000_000_000_u64),
            0,
        )
        .unwrap_err();

        assert!(error.to_string().contains("unknown-uid"));
    }

    #[test]
    fn sparse_live_bar_needs_recovery_before_commit() {
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("sber-uid".to_string(), sber_bar_type())]),
        };
        let mut continuity = HashMap::new();
        let watermarks = Arc::new(std::sync::Mutex::new(HashMap::new()));

        let first = MarketDataResponse {
            payload: Some(market_data_response::Payload::Candle(Candle {
                interval: SubscriptionInterval::OneMinute as i32,
                open: q(250, 0),
                high: q(252, 0),
                low: q(249, 0),
                close: q(251, 0),
                volume: 42,
                time: Some(ts(1_000)),
                instrument_uid: "sber-uid".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                ..Candle::default()
            })),
            ..MarketDataResponse::default()
        };
        let after_gap = MarketDataResponse {
            payload: Some(market_data_response::Payload::Candle(Candle {
                interval: SubscriptionInterval::OneMinute as i32,
                open: q(253, 0),
                high: q(255, 0),
                low: q(252, 0),
                close: q(254, 0),
                volume: 43,
                time: Some(ts(1_120)),
                instrument_uid: "sber-uid".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                ..Candle::default()
            })),
            ..MarketDataResponse::default()
        };

        let (_, first_pending) = filter_market_data_response_for_continuity(
            first,
            &kind,
            "bars:group:0:1m",
            &HashMap::new(),
            TbankCandleTimestampMode::StartAsBarEnd,
            &watermarks,
            &continuity,
        )
        .expect("first live candle should be accepted");
        let first_pending = first_pending.expect("first live candle should have a commit");
        assert!(first_pending.establishes_initial_baseline);
        commit_live_bar(
            &watermarks,
            &mut continuity,
            &first_pending.instrument_uid,
            first_pending.bar_type,
            first_pending.ts_event,
        );

        let after_gap = filter_market_data_response_for_continuity(
            after_gap,
            &kind,
            "bars:group:0:1m",
            &HashMap::new(),
            TbankCandleTimestampMode::StartAsBarEnd,
            &watermarks,
            &continuity,
        );
        assert!(after_gap.is_none());
        assert_eq!(
            continuity["sber-uid"].latest_seen(),
            Some(first_pending.ts_event)
        );
    }

    #[test]
    fn failed_live_bar_publication_does_not_advance_cursors() {
        let task_key = "bars:test:failed-live:1m";
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("sber-uid".to_string(), sber_bar_type())]),
        };
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        drop(receiver);
        let sender = sender.into();
        let metadata = Arc::new(RwLock::new(HashMap::from([(
            "sber-uid".to_string(),
            sber_market_data_metadata(),
        )])));
        let stream_health = MarketDataStreamHealth::default();
        stream_health.register(task_key);
        let watermarks = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let mut continuity = HashMap::new();
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::Candle(Candle {
                interval: SubscriptionInterval::OneMinute as i32,
                open: q(250, 0),
                high: q(252, 0),
                low: q(249, 0),
                close: q(251, 0),
                volume: 42,
                time: Some(ts(1_000)),
                instrument_uid: "sber-uid".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                ..Candle::default()
            })),
            ..MarketDataResponse::default()
        };

        publish_ready_market_data_response(
            &sender,
            response,
            &kind,
            &metadata,
            &watermarks,
            TbankCandleTimestampMode::StartAsBarEnd,
            UnixNanos::from(1_070_000_000_000_u64),
            task_key,
            &stream_health,
            &HashMap::new(),
            &mut continuity,
            &mut 0,
            0,
        );

        assert!(continuity.is_empty());
        assert!(snapshot_bar_watermarks(&watermarks).is_empty());
    }

    #[test]
    fn first_acknowledged_live_candle_establishes_readiness_without_watermark() {
        let task_key = "bars:test:first-live:1m";
        let readiness_key = format!("{task_key}:instrument:sber-uid");
        let kind = TbankStreamKind::Bars {
            bar_types: HashMap::from([("sber-uid".to_string(), sber_bar_type())]),
        };
        let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<DataEvent> = sender.into();
        let metadata = Arc::new(RwLock::new(HashMap::from([(
            "sber-uid".to_string(),
            sber_market_data_metadata(),
        )])));
        let stream_health = MarketDataStreamHealth::default();
        stream_health.register(task_key);
        stream_health.mark_operational(task_key);
        stream_health.register_current(&readiness_key);
        stream_health.bind_event_sender(sender.clone());
        let mut continuity = HashMap::new();
        let watermarks = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::Candle(Candle {
                interval: SubscriptionInterval::OneMinute as i32,
                open: q(250, 0),
                high: q(252, 0),
                low: q(249, 0),
                close: q(251, 0),
                volume: 42,
                time: Some(ts(1_000)),
                instrument_uid: "sber-uid".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                ..Candle::default()
            })),
            ..MarketDataResponse::default()
        };
        publish_ready_market_data_response(
            &sender,
            response,
            &kind,
            &metadata,
            &watermarks,
            TbankCandleTimestampMode::StartAsBarEnd,
            UnixNanos::from(1_070_000_000_000_u64),
            task_key,
            &stream_health,
            &HashMap::new(),
            &mut continuity,
            &mut 0,
            0,
        );

        assert_eq!(
            snapshot_bar_watermarks(&watermarks)[&sber_bar_type()],
            1_060_000_000_000
        );

        assert!(matches!(
            events.try_recv(),
            Ok(DataEvent::Data(Data::Bar(_)))
        ));
        let event = loop {
            match try_recv_lifecycle_event(&mut events) {
                Ok(TbankMarketDataEvent::CandleReadiness {
                    readiness_id,
                    state,
                    ready_through,
                    ..
                }) if readiness_id == "bars:test:first-live:1m:instrument:sber-uid" => {
                    break (state, ready_through);
                }
                Ok(_) => continue,
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                    panic!("initial live candle readiness event missing")
                }
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                    panic!("candle readiness event channel closed")
                }
            }
        };

        assert_eq!(event.0, TbankCandleReadinessState::Ready);
        assert!(event.1.is_some());
        assert_eq!(
            snapshot_bar_watermarks(&watermarks)[&sber_bar_type()],
            1_060_000_000_000
        );
    }

    #[test]
    fn stream_trade_maps_side_and_instrument() {
        let trade = Trade {
            direction: TradeDirection::Sell as i32,
            price: q(251, 0),
            quantity: 3,
            time: Some(ts(1_000)),
            instrument_uid: "uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            ..Trade::default()
        };

        let received_at = UnixNanos::from(2_000_000_000_u64);
        let tick = nautilus_trade_from_tbank(
            &trade,
            sber_id(),
            sber_market_data_metadata(),
            received_at,
            0,
        )
        .unwrap();

        assert_eq!(tick.instrument_id, sber_id());
        assert_eq!(tick.aggressor_side, AggressorSide::Sell);
        assert_eq!(tick.price.as_f64(), 251.0);
        assert_eq!(tick.size.as_f64(), 30.0);
        assert_eq!(tick.ts_init, received_at);

        let replay = nautilus_trade_from_tbank(
            &trade,
            sber_id(),
            sber_market_data_metadata(),
            received_at,
            0,
        )
        .unwrap();
        let same_timestamp = nautilus_trade_from_tbank(
            &trade,
            sber_id(),
            sber_market_data_metadata(),
            received_at,
            1,
        )
        .unwrap();
        assert_eq!(tick.trade_id, replay.trade_id);
        assert_ne!(tick.trade_id, same_timestamp.trade_id);
        assert_eq!(tick.trade_id.as_str().len(), 36);
    }

    #[test]
    fn single_instrument_trade_stream_rejects_mismatched_uid() {
        let kind = TbankStreamKind::Trades {
            instrument_id: sber_id(),
            instrument_uid: "expected-uid".to_string(),
        };
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::Trade(Trade {
                instrument_uid: "other-uid".to_string(),
                ..Trade::default()
            })),
            ..MarketDataResponse::default()
        };
        assert!(!is_usable_market_data_response(&response, &kind));

        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        let sender = sender.into();
        let error = publish_market_data_response(
            &sender,
            response,
            &kind,
            &Arc::new(RwLock::new(HashMap::new())),
            TbankCandleTimestampMode::StartAsBarEnd,
            UnixNanos::from(2_000_000_000_u64),
            0,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unexpected T-Bank stream instrument")
        );
    }

    #[test]
    fn stream_orderbook_maps_quote_and_book_depth() {
        let orderbook = OrderBook {
            depth: 2,
            is_consistent: true,
            bids: vec![
                Order {
                    price: q(250, 0),
                    quantity: 10,
                },
                Order {
                    price: q(249, 0),
                    quantity: 8,
                },
            ],
            asks: vec![
                Order {
                    price: q(251, 10_000_000),
                    quantity: 7,
                },
                Order {
                    price: q(252, 0),
                    quantity: 9,
                },
            ],
            time: Some(ts(1_000)),
            instrument_uid: "uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            ..OrderBook::default()
        };

        let received_at = UnixNanos::from(2_000_000_000_u64);
        let quote = nautilus_quote_from_orderbook(
            &orderbook,
            sber_id(),
            sber_market_data_metadata(),
            received_at,
        )
        .unwrap()
        .unwrap();
        assert_eq!(quote.bid_price.as_f64(), 250.0);
        assert_eq!(quote.ask_price.as_f64(), 251.01);
        assert_eq!(quote.bid_price.precision, 2);
        assert_eq!(quote.ask_price.precision, 2);
        assert_eq!(quote.ts_init, received_at);

        let depth = nautilus_order_book_depth_from_orderbook(
            &orderbook,
            sber_id(),
            sber_market_data_metadata(),
            received_at,
        )
        .unwrap();
        assert_eq!(depth.instrument_id, sber_id());
        assert_eq!(depth.bids[0].price.as_f64(), 250.0);
        assert_eq!(depth.asks[1].size.as_f64(), 90.0);
        assert_eq!(depth.bid_counts[0], 1);
        assert_eq!(depth.ts_init, received_at);
        assert_eq!(depth.ask_counts[1], 1);
    }

    #[test]
    fn stream_orderbook_preserves_supported_depths_without_padding() {
        let received_at = UnixNanos::from(2_000_000_000_u64);
        for depth in [1, 10, 20, 30, 40, 50] {
            let orderbook = OrderBook {
                depth,
                is_consistent: true,
                bids: (0..depth)
                    .map(|level| Order {
                        price: q(250 - i64::from(level), 0),
                        quantity: 1,
                    })
                    .collect(),
                asks: (0..depth)
                    .map(|level| Order {
                        price: q(251 + i64::from(level), 0),
                        quantity: 1,
                    })
                    .collect(),
                time: Some(ts(1_000)),
                instrument_uid: "uid".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                ..OrderBook::default()
            };
            let mapped = nautilus_order_book_depth_from_orderbook(
                &orderbook,
                sber_id(),
                sber_market_data_metadata(),
                received_at,
            )
            .unwrap();

            assert_eq!(mapped.bids.len(), depth as usize, "bid depth {depth}");
            assert_eq!(mapped.asks.len(), depth as usize, "ask depth {depth}");
            assert_eq!(
                mapped.bid_counts.len(),
                depth as usize,
                "bid counts {depth}"
            );
            assert_eq!(
                mapped.ask_counts.len(),
                depth as usize,
                "ask counts {depth}"
            );
            assert_eq!(
                mapped.bids.last().unwrap().price.as_f64(),
                (251 - depth) as f64
            );
            assert_eq!(
                mapped.asks.last().unwrap().price.as_f64(),
                (250 + depth) as f64
            );
        }
    }

    #[test]
    fn stream_orderbook_depth_preserves_empty_sides_and_rejects_inconsistent_snapshots() {
        let mut orderbook = OrderBook {
            depth: 50,
            is_consistent: true,
            time: Some(ts(1_000)),
            instrument_uid: "uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            ..OrderBook::default()
        };
        let received_at = UnixNanos::from(2_000_000_000_u64);
        let empty = nautilus_order_book_depth_from_orderbook(
            &orderbook,
            sber_id(),
            sber_market_data_metadata(),
            received_at,
        )
        .unwrap();
        assert!(empty.bids.is_empty());
        assert!(empty.asks.is_empty());
        assert!(empty.bid_counts.is_empty());
        assert!(empty.ask_counts.is_empty());

        orderbook.asks.push(Order {
            price: q(251, 0),
            quantity: 1,
        });
        let one_sided = nautilus_order_book_depth_from_orderbook(
            &orderbook,
            sber_id(),
            sber_market_data_metadata(),
            received_at,
        )
        .unwrap();
        assert!(one_sided.bids.is_empty());
        assert!(one_sided.bid_counts.is_empty());
        assert_eq!(one_sided.asks.len(), 1);
        assert_eq!(one_sided.ask_counts.len(), 1);

        orderbook.is_consistent = false;
        assert!(
            nautilus_order_book_depth_from_orderbook(
                &orderbook,
                sber_id(),
                sber_market_data_metadata(),
                received_at,
            )
            .is_err()
        );
    }

    #[test]
    fn custom_books_keep_source_depth_and_real_instrument_identity() {
        use crate::market_data::TbankBookSource;
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let sender = sender.into();
        let subscriptions = [TbankBookSource::Exchange, TbankBookSource::Dealer]
            .map(|source| {
                (
                    TbankBookSubscription::new(sber_id(), source, 10).unwrap(),
                    "uid".to_string(),
                )
            })
            .to_vec();
        let kind = TbankStreamKind::CustomBooks {
            subscriptions: subscriptions.clone(),
        };
        for (key, _) in subscriptions {
            let source = key.source;
            let book = OrderBook {
                instrument_uid: "uid".into(),
                depth: 10,
                order_book_type: source.broker_type(),
                is_consistent: false,
                time: Some(ts(100)),
                bids: vec![crate::grpc::generated::Order {
                    price: q(123, 456789123),
                    quantity: 7,
                }],
                ..Default::default()
            };
            let response = MarketDataResponse {
                payload: Some(market_data_response::Payload::Orderbook(book)),
                ..Default::default()
            };
            assert!(is_usable_market_data_response(&response, &kind));
            publish_market_data_response(
                &sender,
                response,
                &kind,
                &Arc::new(RwLock::new(HashMap::new())),
                TbankCandleTimestampMode::StartAsBarEnd,
                UnixNanos::from(101_u64),
                0,
            )
            .unwrap();
            let DataEvent::Data(Data::Custom(custom)) = receiver.try_recv().unwrap() else {
                panic!("custom stream polluted standard book")
            };
            assert_eq!(custom.data_type, key.data_type());
            let payload = custom
                .data
                .as_any()
                .downcast_ref::<TbankOrderBookSnapshot>()
                .unwrap();
            assert_eq!(payload.instrument_id, sber_id());
            assert_eq!(payload.source, source);
            assert!(!payload.is_consistent);
            assert_eq!(payload.bids[0].price.to_string(), "123.456789123");
            assert_eq!(payload.bids[0].quantity_lots, 7);
        }
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn custom_book_ack_and_data_require_the_complete_subscription_key() {
        use crate::{
            grpc::generated::{OrderBookSubscription, SubscribeOrderBookResponse},
            market_data::TbankBookSource,
        };
        let exchange =
            TbankBookSubscription::new(sber_id(), TbankBookSource::Exchange, 10).unwrap();
        let dealer = TbankBookSubscription::new(sber_id(), TbankBookSource::Dealer, 10).unwrap();
        let kind = TbankStreamKind::CustomBooks {
            subscriptions: vec![(exchange, "uid".into()), (dealer, "uid".into())],
        };
        for (source, depth, expected_book) in [
            (TbankBookSource::Exchange, 10, true),
            (TbankBookSource::Dealer, 20, false),
            (TbankBookSource::Dealer, 10, true),
        ] {
            let response = MarketDataResponse {
                payload: Some(market_data_response::Payload::SubscribeOrderBookResponse(
                    SubscribeOrderBookResponse {
                        order_book_subscriptions: vec![OrderBookSubscription {
                            instrument_uid: "uid".into(),
                            depth,
                            order_book_type: source.broker_type(),
                            subscription_status: SubscriptionStatus::Success as i32,
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                )),
                ..Default::default()
            };
            assert_eq!(
                is_market_data_subscription_ack(&response, &kind),
                expected_book
            );
            let ack_result = validate_market_data_subscription_ack(&response, &kind);
            if source == TbankBookSource::Dealer && depth == 20 {
                let rejection = ack_result.unwrap_err();
                assert_eq!(rejection.acknowledged_count, 0);
                assert_eq!(rejection.failures.len(), 2);
                assert!(rejection.retryable);
            } else {
                let rejection = ack_result.unwrap_err();
                assert_eq!(rejection.acknowledged_count, 1);
                assert_eq!(rejection.failures.len(), 1);
                assert!(rejection.retryable);
                assert!(
                    rejection
                        .reason
                        .contains("missing order-book subscription acknowledgement")
                );
            }
            let response = MarketDataResponse {
                payload: Some(market_data_response::Payload::Orderbook(OrderBook {
                    instrument_uid: "uid".into(),
                    depth,
                    order_book_type: source.broker_type(),
                    ..Default::default()
                })),
                ..Default::default()
            };
            assert_eq!(
                is_usable_market_data_response(&response, &kind),
                expected_book
            );
        }
        let complete_ack = MarketDataResponse {
            payload: Some(market_data_response::Payload::SubscribeOrderBookResponse(
                SubscribeOrderBookResponse {
                    order_book_subscriptions: [exchange, dealer]
                        .map(|key| OrderBookSubscription {
                            instrument_uid: "uid".into(),
                            depth: key.depth,
                            order_book_type: key.source.broker_type(),
                            subscription_status: SubscriptionStatus::Success as i32,
                            ..Default::default()
                        })
                        .to_vec(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        assert!(is_market_data_subscription_ack(&complete_ack, &kind));
        assert!(validate_market_data_subscription_ack(&complete_ack, &kind).is_ok());
        assert_eq!(
            TbankDataClient::custom_book_task_key(),
            "custom_book:all:group"
        );
        assert_eq!(
            stream_kind_from_task_key(&TbankDataClient::custom_book_task_key()),
            "custom_books"
        );
    }

    #[test]
    fn single_instrument_book_depth_stream_rejects_mismatched_uid() {
        let kind = TbankStreamKind::BookDepth {
            instrument_id: sber_id(),
            instrument_uid: "expected-uid".to_string(),
        };
        let response = MarketDataResponse {
            payload: Some(market_data_response::Payload::Orderbook(OrderBook {
                instrument_uid: "other-uid".to_string(),
                ..OrderBook::default()
            })),
            ..MarketDataResponse::default()
        };
        assert!(!is_usable_market_data_response(&response, &kind));

        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        let sender = sender.into();
        let error = publish_market_data_response(
            &sender,
            response,
            &kind,
            &Arc::new(RwLock::new(HashMap::new())),
            TbankCandleTimestampMode::StartAsBarEnd,
            UnixNanos::from(2_000_000_000_u64),
            0,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unexpected T-Bank stream instrument")
        );
    }

    #[test]
    fn configured_indicative_events_keep_registered_id() {
        let instrument_id: InstrumentId = "IMOEX2.MOEX".parse().unwrap();
        let metadata = MarketDataInstrumentMetadata {
            lot_size: 1,
            price_precision: 0,
            preserve_instrument_id: true,
        };
        let trade = Trade {
            direction: TradeDirection::Buy as i32,
            price: q(3_000, 0),
            quantity: 1,
            time: Some(ts(1_000)),
            instrument_uid: "imoex2-uid".to_string(),
            ticker: "IMOEX2".to_string(),
            class_code: "INDEX".to_string(),
            ..Trade::default()
        };
        let orderbook = OrderBook {
            is_consistent: true,
            bids: vec![Order {
                price: q(2_999, 0),
                quantity: 1,
            }],
            asks: vec![Order {
                price: q(3_001, 0),
                quantity: 1,
            }],
            time: Some(ts(1_000)),
            instrument_uid: "imoex2-uid".to_string(),
            ticker: "IMOEX2".to_string(),
            class_code: "INDEX".to_string(),
            ..OrderBook::default()
        };
        let received_at = UnixNanos::from(2_000_000_000_u64);

        let tick =
            nautilus_trade_from_tbank(&trade, instrument_id, metadata, received_at, 0).unwrap();
        let quote = nautilus_quote_from_orderbook(&orderbook, instrument_id, metadata, received_at)
            .unwrap()
            .unwrap();
        let depth = nautilus_order_book_depth_from_orderbook(
            &orderbook,
            instrument_id,
            metadata,
            received_at,
        )
        .unwrap();

        assert_eq!(tick.instrument_id, instrument_id);
        assert_eq!(quote.instrument_id, instrument_id);
        assert_eq!(depth.instrument_id, instrument_id);
    }

    #[test]
    fn one_sided_orderbook_is_skipped_without_error() {
        let mut orderbook = OrderBook {
            depth: 1,
            is_consistent: true,
            bids: vec![Order {
                price: q(250, 0),
                quantity: 10,
            }],
            asks: Vec::new(),
            time: Some(ts(1_000)),
            instrument_uid: "uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            ..OrderBook::default()
        };

        assert!(
            nautilus_quote_from_orderbook(
                &orderbook,
                sber_id(),
                sber_market_data_metadata(),
                UnixNanos::from(2_000_000_000_u64),
            )
            .unwrap()
            .is_none()
        );

        orderbook.asks = orderbook.bids.clone();
        orderbook.bids.clear();
        assert!(
            nautilus_quote_from_orderbook(
                &orderbook,
                sber_id(),
                sber_market_data_metadata(),
                UnixNanos::from(2_000_000_000_u64),
            )
            .unwrap()
            .is_none()
        );
    }
}
