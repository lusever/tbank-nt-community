//! Core T-Bank execution client state, transport access, and lifecycle management.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use crate::{
    common::{
        Result, TbankAdapterError,
        error::REDACTED_BROKER_IDENTITY,
        time::unix_nanos_to_timestamp,
        venue::{TbankInstrumentType, TbankVenue},
    },
    config::{TbankCredentialSource, TbankExecutionClientConfig},
    execution::{
        TbankExecutionService, TbankSubmitOrder, build_post_order_request,
        build_post_stop_order_request,
    },
    grpc::{
        TbankAuthInterceptor, TbankGrpcClients, connect_channel,
        generated::{
            CancelOrderRequest, CancelOrderResponse, CancelStopOrderRequest,
            CancelStopOrderResponse, GetFuturesMarginRequest, GetOperationsByCursorRequest,
            GetOperationsByCursorResponse, GetOrderStateRequest, GetOrdersRequest,
            GetOrdersResponse, GetStopOrdersRequest, GetStopOrdersResponse, InstrumentIdType,
            InstrumentRequest, InstrumentType, MoneyValue, OperationItem, OperationState,
            OperationType as TbankOperationType, OrderDirection,
            OrderExecutionReportStatus as TbankOrderExecutionReportStatus, OrderIdType, OrderState,
            OrderStateStreamRequest, OrderStateStreamResponse, PortfolioPosition, PortfolioRequest,
            PortfolioResponse, PortfolioStreamRequest, PortfolioStreamResponse, PositionsFutures,
            PositionsRequest, PositionsResponse, PositionsSecurities, PositionsStreamRequest,
            PositionsStreamResponse, PostOrderResponse, PostStopOrderResponse, PriceType,
            Quotation, StopOrder, StopOrderStatusOption, TimeInForceType as TbankTimeInForceType,
            TradesStreamRequest, TradesStreamResponse, get_orders_request,
            order_state_stream_response, portfolio_stream_response, positions_stream_response,
            trades_stream_response,
        },
        with_timeout,
    },
    instruments::TbankInstrumentMetadata,
};

use crate::execution::events::{
    TbankDataEventSender, TbankFillCommission, TbankFillCommissionSource, TbankFillReport,
    fill_report_commission,
};

use crate::common::ids::supports_execution;
use async_trait::async_trait;
use chrono::Utc;
use futures_util::FutureExt;
use nautilus_common::{
    clients::ExecutionClient,
    live::runner::{get_exec_event_sender, try_get_data_event_sender},
    messages::{DataEvent, execution::ExecutionReport},
    msgbus::{self, TypedHandler, switchboard},
};
use nautilus_core::{
    Params, UUID4, UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime,
};
use nautilus_execution::client::core::ExecutionClientCore;
use nautilus_live::{
    ExecutionEventEmitter,
    execution::failure::CommandFailure,
    task::{TaskGroup, TaskGroupGuard, TaskRef, TaskShutdownError, TaskSpawnError, TaskSpawner},
};
use nautilus_model::{
    accounts::AccountAny,
    enums::{
        AccountType, LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType, PositionSide,
        TimeInForce, TriggerType,
    },
    events::{OrderCanceled, OrderEventAny},
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, Venue, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::sync::watch;

mod nautilus;
mod reconciliation;
mod streams;
mod submit;
mod translation;

use reconciliation::*;
use streams::*;
use submit::*;
use translation::*;

/// Nautilus execution parameter controlling T-Bank margin-trade confirmation.
pub const TBANK_CONFIRM_MARGIN_TRADE_PARAM: &str = "tbank_confirm_margin_trade";
/// Account-state info key containing the portfolio's current variation margin as a decimal string.
pub const TBANK_TOTAL_VAR_MARGIN_INFO_KEY: &str = "tbank_total_var_margin";
/// Account-state info key containing the settled variation margin as a decimal string.
pub const TBANK_TOTAL_VAR_MARGIN_SETTLED_INFO_KEY: &str = "tbank_total_var_margin_settled";

fn log_tbank_rpc_failure(rpc: &'static str, error: &TbankAdapterError) {
    match error {
        TbankAdapterError::GrpcStatus { code, message } => {
            let broker_code = message.trim();
            let broker_code = if !broker_code.is_empty()
                && broker_code.len() <= 16
                && broker_code.bytes().all(|byte| byte.is_ascii_digit())
            {
                broker_code
            } else {
                "<redacted>"
            };
            if error.is_order_absent() {
                tracing::event!(
                    target: "tbank.rpc",
                    tracing::Level::DEBUG,
                    rpc,
                    grpc_code = ?code,
                    broker_code,
                    "T-Bank reported that the order is absent"
                );
            } else {
                tracing::event!(
                    target: "tbank.rpc",
                    tracing::Level::WARN,
                    rpc,
                    grpc_code = ?code,
                    broker_code,
                    "T-Bank RPC failed"
                );
            }
        }
        TbankAdapterError::PermissionDenied(_) => {
            tracing::event!(
                target: "tbank.rpc",
                tracing::Level::WARN,
                rpc,
                error_kind = "permission_denied",
                "T-Bank RPC failed"
            );
        }
        TbankAdapterError::RateLimited(_) => {
            tracing::event!(
                target: "tbank.rpc",
                tracing::Level::WARN,
                rpc,
                error_kind = "rate_limited",
                "T-Bank RPC failed"
            );
        }
        TbankAdapterError::StopOrderLimitReached(_) => {
            tracing::event!(
                target: "tbank.rpc",
                tracing::Level::WARN,
                rpc,
                error_kind = "stop_order_limit_reached",
                "T-Bank RPC failed"
            );
        }
        TbankAdapterError::StopOrdersResponseLimitExceeded(_) => {
            tracing::event!(
                target: "tbank.rpc",
                tracing::Level::WARN,
                rpc,
                error_kind = "stop_orders_response_limit_exceeded",
                "T-Bank RPC failed"
            );
        }
        _ => {
            tracing::event!(
                target: "tbank.rpc",
                tracing::Level::WARN,
                rpc,
                error_kind = "adapter_error",
                "T-Bank RPC failed"
            );
        }
    }
}

type TbankPendingCancelWaiter =
    tokio::sync::oneshot::Sender<std::result::Result<TbankBrokerOrderIdentity, String>>;
type TbankPendingCancelWaiters = Arc<Mutex<HashMap<String, Vec<TbankPendingCancelWaiter>>>>;

#[derive(Clone)]
struct TbankExecutionRuntime {
    session: Option<crate::grpc::TbankSession>,
    client_id: ClientId,
    account_id: AccountId,
    pub config: TbankExecutionClientConfig,
    credential_source: TbankCredentialSource,
    active_credentials: Option<Arc<SecretString>>,
    clients: Option<TbankGrpcClients<TbankAuthInterceptor>>,
    connected: Arc<AtomicBool>,
    data_event_sender: Arc<Mutex<Option<TbankDataEventSender>>>,
    instruments: Arc<Mutex<HashMap<String, TbankInstrumentMetadata>>>,
    futures_margin_refreshed_at: Arc<Mutex<HashMap<String, Instant>>>,
    futures_margin_inflight: TbankFuturesMarginFlights,
    futures_margin_generation: Arc<Mutex<u64>>,
    futures_margin_generation_id: u64,
    broker_order_index: Arc<Mutex<TbankBrokerOrderIndex>>,
    fill_projection: Arc<Mutex<TbankFillProjection>>,
    order_status_projection: Arc<Mutex<HashMap<String, TbankProjectedOrderStatus>>>,
    position_projection: Arc<Mutex<HashMap<String, TbankProjectedPosition>>>,
    pending_submits: Arc<Mutex<HashMap<String, TbankPendingSubmit>>>,
    recovery_rpc_deadline: Option<tokio::time::Instant>,
    unresolved_trade_fills: Arc<Mutex<HashMap<String, Vec<TbankFillReport>>>>,
    unresolved_cancellations: Arc<Mutex<HashSet<TbankBrokerOrderIdentity>>>,
    pending_cancel_waiters: TbankPendingCancelWaiters,
    report_requests: Arc<TbankReportRequestGate>,
    lifecycle_active: Arc<TbankLifecycleToken>,
    emitter: ExecutionEventEmitter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TbankInstrumentMetadataResolution {
    Enabled,
    OutOfScope,
    Rejected,
}

fn instrument_metadata_identity(
    instrument_uid: &str,
    figi: &str,
    ticker: &str,
    class_code: &str,
) -> String {
    if !ticker.is_empty() && !class_code.is_empty() {
        format!("ticker:{ticker}:{class_code}")
    } else if !ticker.is_empty() {
        format!("ticker:{ticker}")
    } else if !class_code.is_empty() {
        format!("class_code:{class_code}")
    } else if !instrument_uid.is_empty() {
        format!("instrument_uid:{instrument_uid}")
    } else if !figi.is_empty() {
        format!("figi:{figi}")
    } else {
        REDACTED_BROKER_IDENTITY.to_string()
    }
}

#[cfg(test)]
fn unresolved_instrument_metadata_error(ticker: &str, class_code: &str) -> TbankAdapterError {
    TbankAdapterError::InstrumentMetadataUnresolved(instrument_metadata_identity(
        "", "", ticker, class_code,
    ))
}

fn invalid_instrument_identity_error(
    instrument_uid: &str,
    figi: &str,
    ticker: &str,
    class_code: &str,
    reason: &str,
) -> TbankAdapterError {
    TbankAdapterError::InvalidInstrumentIdentity(format!(
        "{}: {reason}",
        instrument_metadata_identity(instrument_uid, figi, ticker, class_code)
    ))
}

fn metadata_matches_event_identity(
    metadata: &TbankInstrumentMetadata,
    instrument_uid: &str,
    figi: &str,
    ticker: &str,
    class_code: &str,
) -> bool {
    let uid_matches = instrument_uid.is_empty() || metadata.instrument_uid == instrument_uid;
    let figi_matches = figi.is_empty() || metadata.figi == figi;
    let ticker_matches = ticker.is_empty() || metadata.ticker.eq_ignore_ascii_case(ticker);
    let class_code_matches =
        class_code.is_empty() || metadata.class_code.eq_ignore_ascii_case(class_code);
    uid_matches && figi_matches && ticker_matches && class_code_matches
}

struct TbankExecutionTaskOwner {
    session_tasks: TaskGroup,
    operation_tasks: Arc<TaskGroup>,
    operation_admission: Mutex<()>,
    external_admission_open: AtomicBool,
    mutation_admission_open: AtomicBool,
    session_generation: u64,
    // Keeps sync teardown from skipping failure observation after a command task has exited.
    session_task_admitted: AtomicBool,
    session_drain_completed: bool,
    connected_generation: bool,
    reset_pending: bool,
}

impl TbankExecutionTaskOwner {
    fn new() -> Self {
        Self {
            session_tasks: TaskGroup::new(),
            operation_tasks: Arc::new(TaskGroup::new()),
            operation_admission: Mutex::new(()),
            external_admission_open: AtomicBool::new(false),
            mutation_admission_open: AtomicBool::new(false),
            session_generation: 0,
            session_task_admitted: AtomicBool::new(false),
            session_drain_completed: true,
            connected_generation: false,
            reset_pending: false,
        }
    }

    fn spawn_read_only_command_task<F>(
        &self,
        runtime: &TbankExecutionRuntime,
        name: &'static str,
        future: F,
    ) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let _admission = self
            .operation_admission
            .lock()
            .expect("operation_admission lock");
        if !self.external_admission_open.load(Ordering::Acquire) {
            return Err(TbankAdapterError::ConfigError(
                "T-Bank execution client is not ready for commands".to_string(),
            ));
        }
        runtime.ensure_lifecycle_active()?;
        spawn_session_task(
            &self.session_tasks.spawner().map_err(task_spawn_error)?,
            self.session_generation,
            name,
            true,
            future,
        )
        .map_err(task_spawn_error)?;
        self.session_task_admitted.store(true, Ordering::Release);
        Ok(())
    }

    fn spawn_mutating_command_task<F>(
        &self,
        runtime: &TbankExecutionRuntime,
        name: &'static str,
        future: F,
    ) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawn_mutating_command_task_with(runtime, name, future, || {}, || {})
    }

    fn spawn_mutating_command_task_with<F, C, P>(
        &self,
        runtime: &TbankExecutionRuntime,
        name: &'static str,
        future: F,
        on_registered: C,
        on_panic: P,
    ) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
        C: FnOnce(),
        P: FnOnce() + Send + 'static,
    {
        let _admission = self
            .operation_admission
            .lock()
            .expect("operation_admission lock");
        if !self.external_admission_open.load(Ordering::Acquire) {
            return Err(TbankAdapterError::ConfigError(
                "T-Bank execution client is not ready for commands".to_string(),
            ));
        }
        if !self.mutation_admission_open.load(Ordering::Acquire) {
            return Err(TbankAdapterError::ConfigError(
                "T-Bank execution client is connected for queries only; new execution commands are disabled".to_string(),
            ));
        }
        runtime.ensure_lifecycle_active()?;
        let spawner = self.operation_tasks.spawner().map_err(task_spawn_error)?;
        let operation_tasks = Arc::clone(&self.operation_tasks);
        let (start_tx, start_rx) = tokio::sync::oneshot::channel();
        spawn_operation_task(
            &spawner,
            name,
            async move {
                if start_rx.await.is_ok() {
                    future.await;
                }
                // Keep the owner alive until this admitted mutation has reached its own
                // authoritative or explicitly unresolved outcome. TaskGroup::drop aborts.
                drop(operation_tasks);
            },
            on_panic,
        )
        .map_err(task_spawn_error)?;

        on_registered();
        start_tx.send(()).map_err(|()| {
            TbankAdapterError::ConfigError(format!(
                "T-Bank execution task {name} stopped before admission completed"
            ))
        })?;
        Ok(())
    }

    async fn prepare_session_generation(
        &mut self,
        runtime: &mut TbankExecutionRuntime,
    ) -> Result<u64> {
        if !self.session_tasks.is_open() || !self.session_tasks.is_empty() {
            if self.session_tasks.is_open() {
                self.session_tasks.begin_shutdown();
            }
            self.session_tasks
                .finish_shutdown(TASK_SHUTDOWN_GRACE, TASK_SHUTDOWN_ABORT)
                .await
                .map_err(task_shutdown_error)?;
            self.session_tasks
                .start_generation()
                .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?;
            self.session_task_admitted.store(false, Ordering::Release);
            self.session_drain_completed = true;
        }
        self.apply_pending_reset(runtime);
        self.session_generation = self.session_generation.saturating_add(1);
        Ok(self.session_generation)
    }

    async fn prepare_operation_generation(&self, runtime: &TbankExecutionRuntime) -> Result<()> {
        runtime.ensure_previous_generation_quiescent()?;
        if !self.operation_tasks.is_open() {
            if !self.operation_tasks.is_empty() {
                return Err(TbankAdapterError::ConfigError(
                    "cannot connect T-Bank execution client while execution work from the previous generation remains active".to_string(),
                ));
            }
            self.operation_tasks
                .finish_shutdown(Duration::ZERO, Duration::ZERO)
                .await
                .map_err(task_shutdown_error)?;
            self.operation_tasks
                .start_generation()
                .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?;
        }
        Ok(())
    }

    fn mark_ready(&mut self, runtime: &mut TbankExecutionRuntime) {
        let _admission = self
            .operation_admission
            .lock()
            .expect("operation_admission lock");
        self.external_admission_open.store(true, Ordering::Release);
        self.mutation_admission_open.store(true, Ordering::Release);
        runtime.connected.store(true, Ordering::Release);
    }

    fn begin_disconnect(&mut self, runtime: &mut TbankExecutionRuntime) -> bool {
        let _admission = self
            .operation_admission
            .lock()
            .expect("operation_admission lock");
        let should_drain = self.connected_generation
            || !self.session_tasks.is_open()
            || !self.session_tasks.is_empty();
        runtime.report_requests.close();
        runtime.lifecycle_active.store(false, Ordering::Release);
        runtime.connected.store(false, Ordering::Release);
        self.external_admission_open.store(false, Ordering::Release);
        self.mutation_admission_open.store(false, Ordering::Release);
        if self.operation_tasks.is_open() {
            self.operation_tasks.begin_shutdown();
        }
        if should_drain && (self.session_tasks.is_open() || !self.session_drain_completed) {
            self.session_tasks.begin_shutdown();
            // An empty, never-used generation has nothing to join or report. Preserve an
            // incomplete state for generations that admitted tasks, even if they have already
            // exited, so async shutdown can still observe any task failure.
            if !self.session_tasks.is_empty() || self.session_task_admitted.load(Ordering::Acquire)
            {
                self.session_drain_completed = false;
            }
        }
        self.connected_generation = false;
        runtime.clients = None;
        should_drain
    }

    fn can_reset(&self, runtime: &TbankExecutionRuntime) -> bool {
        self.session_drain_completed
            && self.operation_tasks.is_empty()
            && self.session_tasks.is_empty()
            && runtime.report_requests.in_flight() == 0
    }

    fn apply_pending_reset(&mut self, runtime: &mut TbankExecutionRuntime) -> bool {
        if !self.reset_pending
            || !self.can_reset(runtime)
            || runtime.has_unresolved_mutation_outcomes()
        {
            return false;
        }

        runtime.reset_state();
        self.reset_pending = false;
        true
    }
}

impl Drop for TbankExecutionTaskOwner {
    fn drop(&mut self) {
        let session_tasks = self.session_tasks.len();
        let operation_tasks = self.operation_tasks.len();
        if session_tasks > 0 {
            tracing::warn!(
                session_tasks,
                "dropping T-Bank execution owner with session tasks still active; cancellation is best effort"
            );
        }
        if operation_tasks > 0 {
            tracing::warn!(
                operation_tasks,
                "admitted T-Bank execution operations remain owned until their outcomes are resolved"
            );
        }
    }
}

const TASK_SHUTDOWN_GRACE: Duration = Duration::from_secs(1);
const TASK_SHUTDOWN_ABORT: Duration = Duration::from_secs(2);

fn task_spawn_error(error: TaskSpawnError) -> TbankAdapterError {
    TbankAdapterError::ConfigError(format!("T-Bank execution task admission failed: {error}"))
}

fn task_shutdown_error(error: TaskShutdownError) -> TbankAdapterError {
    let summary = match error {
        TaskShutdownError::StillOpen => "admission remained open".to_string(),
        TaskShutdownError::Join(failures) => {
            format!("all tasks drained with {} task failure(s)", failures.len())
        }
        TaskShutdownError::Timeout {
            failures,
            incomplete,
        } => format!(
            "timed out with {incomplete} task(s) still owned and {} task failure(s)",
            failures.len()
        ),
    };
    TbankAdapterError::ConfigError(format!("T-Bank execution task shutdown {summary}"))
}

pub(super) fn spawn_session_task<F>(
    spawner: &TaskSpawner,
    generation: u64,
    name: &'static str,
    normal_exit_expected: bool,
    future: F,
) -> std::result::Result<TaskRef, TaskSpawnError>
where
    F: Future<Output = ()> + Send + 'static,
{
    let cancellation = spawner.cancellation_token();
    let future = Box::pin(future);
    let task = spawner.spawn_named(name, async move {
        let outcome = std::panic::AssertUnwindSafe(async move {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => false,
                () = future => true,
            }
        })
        .catch_unwind()
        .await;
        match outcome {
            Ok(true) if !normal_exit_expected => tracing::warn!(
                task = name,
                generation,
                "T-Bank execution session worker exited unexpectedly"
            ),
            Ok(_) => {}
            Err(_) => {
                tracing::error!(
                    task = name,
                    generation,
                    "T-Bank execution session worker panicked"
                );
                std::panic::resume_unwind(Box::new("T-Bank execution worker panicked"));
            }
        }
    })?;
    tracing::debug!(task = name, generation, task_id = %task.id(), "started T-Bank execution task");
    Ok(task)
}

fn spawn_operation_task<F, P>(
    spawner: &TaskSpawner,
    name: &'static str,
    future: F,
    on_panic: P,
) -> std::result::Result<TaskRef, TaskSpawnError>
where
    F: Future<Output = ()> + Send + 'static,
    P: FnOnce() + Send + 'static,
{
    let task = spawner.spawn_named(name, async move {
        match std::panic::AssertUnwindSafe(future).catch_unwind().await {
            Ok(()) => {}
            Err(_) => {
                on_panic();
                tracing::error!(task = name, "T-Bank admitted execution operation panicked");
                std::panic::resume_unwind(Box::new("T-Bank execution operation panicked"));
            }
        }
    })?;
    tracing::debug!(task = name, task_id = %task.id(), "admitted T-Bank execution operation");
    Ok(task)
}

/// Nautilus execution client backed by T-Bank order and operation services.
pub struct TbankExecutionClient {
    core: ExecutionClientCore,
    runtime: TbankExecutionRuntime,
    task_owner: TbankExecutionTaskOwner,
    instrument_subscriptions: Vec<(Venue, TypedHandler<InstrumentAny>)>,
}

impl TbankExecutionClient {
    /// Creates a new instance.
    #[must_use]
    pub fn new(core: ExecutionClientCore, config: TbankExecutionClientConfig) -> Self {
        crate::execution::events::register_tbank_execution_custom_data();
        let emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            core.trader_id,
            core.account_id,
            core.account_type,
            core.base_currency,
        );
        let runtime = TbankExecutionRuntime::new(config, core.client_id, core.account_id, emitter);
        Self {
            core,
            runtime,
            task_owner: TbankExecutionTaskOwner::new(),
            instrument_subscriptions: Vec::new(),
        }
    }

    /// Uses an application-owned session without taking ownership of other clients' lifecycles.
    pub fn with_session(mut self, session: crate::grpc::TbankSession) -> Result<Self> {
        self.bind_session(session)?;
        Ok(self)
    }

    /// Binds the runtime transport before connecting, without recreating the client.
    pub fn bind_session(&mut self, session: crate::grpc::TbankSession) -> Result<()> {
        if self.runtime.clients.is_some() || self.core.is_connected() {
            return Err(TbankAdapterError::ConfigError(
                "bind the session before connecting the client".into(),
            ));
        }
        session.validate_settings(
            self.runtime.config.environment,
            &self.runtime.config.endpoint_uri()?,
        )?;
        self.runtime.credential_source.bind_session(&session)?;
        self.runtime.session = Some(session);
        Ok(())
    }

    /// Subscribes the execution client to every public venue handled by the broker.
    ///
    /// Nautilus' live-node builder subscribes the execution engine only to the client's
    /// primary `venue()`. T-Bank is a multi-venue broker, so the adapter owns these additional
    /// subscriptions and feeds the same runtime metadata cache used by order translation.
    pub(crate) fn subscribe_instrument_updates(&mut self) {
        if !self.instrument_subscriptions.is_empty() {
            return;
        }

        for configured_venue in TbankVenue::all() {
            let venue = configured_venue.venue();
            let instruments = Arc::downgrade(&self.runtime.instruments);
            let handler = TypedHandler::from(move |instrument: &InstrumentAny| {
                let Some(instruments) = instruments.upgrade() else {
                    return;
                };
                let Some(metadata) = TbankInstrumentMetadata::from_instrument(instrument) else {
                    tracing::warn!(
                        instrument_id = %instrument.id(),
                        "ignoring T-Bank instrument definition without adapter metadata"
                    );
                    return;
                };
                if metadata.venue != configured_venue || !metadata.is_supported() {
                    return;
                }
                instruments
                    .lock()
                    .expect("instruments lock")
                    .insert(metadata.instrument_id.clone(), metadata);
            });
            msgbus::subscribe_instruments(
                switchboard::get_instruments_pattern(venue),
                handler.clone(),
                None,
            );
            self.instrument_subscriptions.push((venue, handler));
            tracing::debug!(%venue, "subscribed T-Bank execution client to instrument definitions");
        }
    }

    /// Removes the adapter-owned instrument subscriptions before replacing runtime state.
    pub(crate) fn unsubscribe_instrument_updates(&mut self) {
        for (venue, handler) in self.instrument_subscriptions.drain(..) {
            msgbus::unsubscribe_instruments(switchboard::get_instruments_pattern(venue), &handler);
        }
    }

    /// Connects the client to the configured T-Bank endpoint.
    pub async fn connect(&mut self) -> Result<()> {
        if self.core.is_connected() {
            return self
                .runtime
                .connect_for_node(&mut self.task_owner)
                .await
                .map(|_| ());
        }
        self.runtime.ensure_previous_generation_resolved()?;
        let pending_cancels = self.restore_cached_execution_intents()?;
        let startup_event = self.runtime.connect_for_node(&mut self.task_owner).await?;
        if let Err(error) = self.await_account_registered(startup_event).await {
            if let Err(cleanup_error) = self.disconnect_async().await {
                tracing::error!(%cleanup_error, "T-Bank account-registration rollback drain failed");
            }
            return Err(error);
        }
        self.task_owner.mark_ready(&mut self.runtime);
        self.core.set_connected();
        for cancel in pending_cancels {
            <Self as ExecutionClient>::cancel_order(self, cancel).map_err(|e| {
                TbankAdapterError::ConfigError(format!(
                    "cannot restore persisted cancel intent: {e}"
                ))
            })?;
        }
        Ok(())
    }

    fn restore_cached_execution_intents(
        &mut self,
    ) -> Result<Vec<nautilus_common::messages::execution::CancelOrder>> {
        use nautilus_model::orders::Order;
        let cache = self.core.cache();
        let orders = cache
            .orders(None, None, None, None, None)
            .into_iter()
            .filter(|o| {
                !o.is_closed()
                    && cache.client_id(&o.client_order_id()) == Some(&self.core.client_id)
                    && o.account_id().is_none_or(|id| id == self.core.account_id)
            })
            .collect::<Vec<_>>();
        let mut staged = self
            .runtime
            .broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .clone();
        let mut cancels = Vec::new();
        for order in orders {
            let id = order.client_order_id();
            let regular = matches!(order.order_type(), OrderType::Market | OrderType::Limit);
            let route = if regular {
                TbankBrokerOrderRoute::RegularOrder
            } else {
                TbankBrokerOrderRoute::StopOrder
            };
            staged.record_client_order_route(route, id.as_str());
            if regular {
                let request_id = tbank_broker_request_id_for_client_order_id(id.as_str());
                staged
                    .get_or_allocate_request_mapping(id.as_str(), Some(&request_id))
                    .map_err(TbankAdapterError::ConfigError)?;
            }
            if let Some(venue_id) = order.venue_order_id() {
                staged.record_mapping(route, id.as_str(), venue_id.as_str());
            }
            staged.record_managed_context(
                id.as_str(),
                TbankManagedOrderContext {
                    side: tbank_side(order.order_side()).ok(),
                    order_type: tbank_order_type(order.order_type()).ok(),
                    report_order_type: Some(order.order_type()),
                    time_in_force: Some(order.time_in_force()),
                    quantity_units: Some(order.quantity().as_decimal()),
                    trailing: None,
                },
            );
            if order.is_pending_cancel() {
                cancels.push(nautilus_common::messages::execution::CancelOrder::new(
                    order.trader_id(),
                    Some(self.core.client_id),
                    order.strategy_id(),
                    order.instrument_id(),
                    id,
                    order.venue_order_id(),
                    UUID4::new(),
                    current_unix_nanos(),
                    None,
                    None,
                ));
            }
        }
        *self
            .runtime
            .broker_order_index
            .lock()
            .expect("broker_order_index lock") = staged;
        Ok(cancels)
    }

    async fn await_account_registered(&self, startup_event: Option<UUID4>) -> Result<()> {
        let event_id = startup_event.ok_or_else(|| {
            TbankAdapterError::ConfigError(
                "T-Bank startup portfolio did not provide an account state".to_string(),
            )
        })?;
        let timeout = self.runtime.config.account_registration_timeout;
        tokio::time::timeout(timeout, async {
            // A previous session can already have an account. Later stream events may
            // also have arrived by the time the node polls this future again.
            while !self
                .core
                .cache()
                .account(&self.core.account_id)
                .is_some_and(|account| {
                    account
                        .events_ref()
                        .iter()
                        .rev()
                        .any(|event| event.event_id == event_id)
                })
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| {
            TbankAdapterError::ConfigError(format!(
                "timed out waiting for Nautilus account registration after {} ms",
                timeout.as_millis()
            ))
        })
    }

    /// Connects only the query services required for reconciliation.
    pub async fn connect_for_queries(&mut self) -> Result<()> {
        self.runtime
            .connect_for_queries(&mut self.task_owner)
            .await?;
        self.core.set_connected();
        Ok(())
    }

    /// Disconnects the client and stops its background tasks.
    pub fn disconnect(&mut self) {
        self.runtime.disconnect(&mut self.task_owner);
        self.core.set_disconnected();
    }

    async fn disconnect_async(&mut self) -> Result<()> {
        let result = self.runtime.disconnect_async(&mut self.task_owner).await;
        self.core.set_disconnected();
        result
    }

    /// Waits for admitted broker mutations to finish after external command admission closes.
    ///
    /// The wait is bounded by the larger of the configured RPC timeout and submit recovery
    /// budget. An incomplete task or unresolved broker outcome remains owned and is reported to
    /// the caller; this method never cancels an admitted mutation.
    ///
    /// # Errors
    ///
    /// Returns an error if command admission is open, the drain times out, or a mutation remains
    /// unresolved after its task finishes.
    pub async fn drain_mutating_operations(&self) -> anyhow::Result<()> {
        if self
            .task_owner
            .external_admission_open
            .load(Ordering::Acquire)
        {
            anyhow::bail!("cannot drain T-Bank mutations while command admission is open");
        }

        let drain_timeout = self
            .runtime
            .config
            .request_timeout
            .max(submit_outcome_recovery_budget(&self.runtime.config));
        let drain = tokio::time::timeout(drain_timeout, async {
            while !self.task_owner.operation_tasks.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        if drain.is_err() {
            anyhow::bail!(
                "timed out after {} ms waiting for {} admitted T-Bank broker mutation task(s)",
                drain_timeout.as_millis(),
                self.task_owner.operation_tasks.len()
            );
        }

        if self.runtime.has_unresolved_mutation_outcomes() {
            anyhow::bail!(
                "T-Bank broker mutation tasks drained with unresolved outcomes (unresolved_submits={})",
                self.unresolved_submits().len()
            );
        }

        Ok(())
    }

    /// Returns whether the client is connected.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.core.is_connected()
    }

    /// Returns the pending submits whose outcome no broker order report has confirmed.
    ///
    /// Consumers gate live entries on this snapshot instead of scraping adapter logs. Order is
    /// stable: oldest submit first.
    #[must_use]
    pub fn unresolved_submits(&self) -> Vec<TbankUnresolvedSubmit> {
        self.runtime.unresolved_submits()
    }
}

#[derive(Clone)]
struct TbankOrderStreamContext {
    emitter: ExecutionEventEmitter,
    query_client: TbankExecutionRuntime,
    lifecycle_active: Arc<TbankLifecycleToken>,
    pending_submits: Arc<Mutex<HashMap<String, TbankPendingSubmit>>>,
    unresolved_trade_fills: Arc<Mutex<HashMap<String, Vec<TbankFillReport>>>>,
    unresolved_cancellations: Arc<Mutex<HashSet<TbankBrokerOrderIdentity>>>,
    broker_order_index: Arc<Mutex<TbankBrokerOrderIndex>>,
    fill_projection: Arc<Mutex<TbankFillProjection>>,
    order_status_projection: Arc<Mutex<HashMap<String, TbankProjectedOrderStatus>>>,
    instruments: Arc<Mutex<HashMap<String, TbankInstrumentMetadata>>>,
    reconnect_policy: crate::config::TbankReconnectPolicy,
    activated_stop_reconciliations: Arc<Mutex<HashSet<String>>>,
    regular_order_reconciliations: Arc<Mutex<HashSet<String>>>,
    session_spawner: TaskSpawner,
    session_generation: u64,
}

struct TbankOrderStatusFillProjection<'a> {
    report: &'a OrderStatusReport,
    order_id: &'a str,
    trade_id: &'a str,
    ts_init: UnixNanos,
    order_request_id: Option<&'a str>,
    cumulative_commission: Option<Money>,
    source: TbankFillCommissionSource,
}

impl<'a> TbankOrderStatusFillProjection<'a> {
    fn new(
        report: &'a OrderStatusReport,
        order_id: &'a str,
        trade_id: &'a str,
        ts_init: UnixNanos,
        order_request_id: Option<&'a str>,
        cumulative_commission: Option<Money>,
        source: TbankFillCommissionSource,
    ) -> Self {
        Self {
            report,
            order_id,
            trade_id,
            ts_init,
            order_request_id,
            cumulative_commission,
            source,
        }
    }
}

impl TbankOrderStreamContext {
    fn is_active(&self) -> bool {
        self.lifecycle_active.load(Ordering::Acquire)
    }

    fn run_if_active<R>(&self, action: impl FnOnce() -> R) -> Option<R> {
        self.lifecycle_active.run_if_active(action)
    }
}

#[derive(Debug)]
struct TbankLifecycleToken {
    active: AtomicBool,
    publication_gate: Mutex<()>,
}

impl TbankLifecycleToken {
    fn new(active: bool) -> Self {
        Self {
            active: AtomicBool::new(active),
            publication_gate: Mutex::new(()),
        }
    }

    fn load(&self, ordering: Ordering) -> bool {
        self.active.load(ordering)
    }

    fn store(&self, active: bool, ordering: Ordering) {
        self.with_publication_gate(|| self.active.store(active, ordering));
    }

    fn with_publication_gate<R>(&self, action: impl FnOnce() -> R) -> R {
        let _guard = self
            .publication_gate
            .lock()
            .expect("lifecycle publication gate");
        action()
    }

    fn run_if_active<R>(&self, action: impl FnOnce() -> R) -> Option<R> {
        self.with_publication_gate(|| self.active.load(Ordering::Acquire).then(action))
    }
}

#[derive(Debug, Default)]
struct TbankReportRequestGate {
    state: Mutex<TbankReportRequestState>,
}

#[derive(Debug, Default)]
struct TbankReportRequestState {
    accepting: bool,
    in_flight: usize,
}

struct TbankReportRequestGuard {
    gate: Arc<TbankReportRequestGate>,
}

impl TbankReportRequestGate {
    fn open(&self) {
        self.state.lock().expect("report request gate").accepting = true;
    }

    fn close(&self) {
        self.state.lock().expect("report request gate").accepting = false;
    }

    fn begin(
        self: &Arc<Self>,
        lifecycle_active: &TbankLifecycleToken,
    ) -> Result<TbankReportRequestGuard> {
        let mut state = self.state.lock().expect("report request gate");
        if !state.accepting || !lifecycle_active.load(Ordering::Acquire) {
            return Err(TbankAdapterError::ConfigError(
                "T-Bank execution client is disconnected".to_string(),
            ));
        }
        state.in_flight = state
            .in_flight
            .checked_add(1)
            .expect("report request count overflow");
        Ok(TbankReportRequestGuard {
            gate: Arc::clone(self),
        })
    }

    fn in_flight(&self) -> usize {
        self.state.lock().expect("report request gate").in_flight
    }
}

impl Drop for TbankReportRequestGuard {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().expect("report request gate");
        state.in_flight = state
            .in_flight
            .checked_sub(1)
            .expect("report request count underflow");
    }
}

pub use super::broker_order_index::tbank_broker_request_id_for_client_order_id;
use super::broker_order_index::{
    TbankBrokerOrderIdentity, TbankBrokerOrderIndex, TbankBrokerOrderRoute, TbankCancelTarget,
    TbankManagedOrderContext, TbankResolvedStreamOrderIdentity,
};

#[cfg(test)]
use super::projections::record_position_projection_from_source;
use super::projections::{
    TbankFillProjection, TbankPositionProjectionSource, TbankProjectedOrderStatus,
    TbankProjectedPosition, apply_position_snapshot, apply_snapshot_fill_provenance,
    merge_fill_projection_alias, project_cumulative_order_fill_with_publication,
    project_order_status_report, record_position_projection,
};
#[cfg(test)]
use super::projections::{project_cumulative_order_fill, project_trade_fill_report};

/// Reconciliation stage of a pending submit.
///
/// A broker order report confirms an order outcome. `DefinitivelyAbsent` requires an explicit
/// broker guarantee that the request cannot later resolve; ordinary not-found lookups do not
/// establish it. Unresolved stages retain the request identity until an authoritative outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TbankPendingSubmitStage {
    /// The broker accepted the submit but has not confirmed a terminal state.
    Submitted,
    /// The submit reached the broker without a usable response and is being reconciled.
    Unknown,
    /// A broker order report confirmed the order.
    Accepted,
    /// A broker order report confirmed the rejection.
    Rejected,
    /// A broker order report confirmed the fill.
    Filled,
    /// A broker order report confirmed the cancellation or expiry.
    Cancelled,
    /// The broker guarantees this request cannot later resolve to an accepted order.
    ///
    /// A `50005` lookup response does not provide this guarantee and must remain unresolved.
    DefinitivelyAbsent,
    /// The bounded reconciliation ladder ended without an authoritative broker answer.
    Unresolved,
}

impl TbankPendingSubmitStage {
    /// Whether a broker order report confirmed this submit outcome.
    #[must_use]
    fn is_broker_confirmed(self) -> bool {
        matches!(
            self,
            Self::Accepted | Self::Rejected | Self::Filled | Self::Cancelled
        )
    }

    /// Whether the request identity still has to be resolved before the lifecycle may be reset.
    #[must_use]
    fn blocks_lifecycle_reset(self) -> bool {
        matches!(self, Self::Submitted | Self::Unknown | Self::Unresolved)
    }
}

/// Read-only view of a pending submit whose outcome no broker order report has confirmed.
///
/// Consumers gate live entries on this snapshot instead of scraping adapter logs. A submit leaves
/// the snapshot only when a broker order report or an explicit broker finality guarantee settles it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TbankUnresolvedSubmit {
    /// Selected broker method.
    pub submit_method: crate::execution::TbankSubmitMethod,
    /// Optional broker intent identity; never an exchange order ID.
    pub trade_intent_id: Option<String>,
    /// Broker trade-order identifier observed on the stream, separate from the exchange ID.
    pub broker_trade_order_id: Option<String>,
    /// Internal receipt identifier from an initial NEW event, never an exchange ID.
    pub broker_receipt_id: Option<String>,
    /// Nautilus client order id of the pending submit.
    pub client_order_id: String,
    /// Deterministic broker idempotency UUID.
    pub broker_request_id: String,
    /// Confirmed exchange identity, when available.
    pub venue_order_id: Option<String>,
    /// Instrument id of the pending submit.
    pub instrument_id: String,
    /// Order side sent to T-Bank.
    pub side: crate::common::TbankOrderSide,
    /// Order type sent to T-Bank.
    pub order_type: crate::common::TbankOrderType,
    /// Adapter timestamp of the broker submit attempt.
    pub submitted_ts: UnixNanos,
    /// Current reconciliation stage.
    pub stage: TbankPendingSubmitStage,
    /// Background reconciliation attempts performed so far.
    pub attempts: u32,
    /// Timestamp of the most recent reconciliation attempt.
    pub last_reconciliation_ts: Option<UnixNanos>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TbankCancelRecoveryOutcome {
    Canceled,
    Active,
}

/// One bounded reconciliation step for a submit whose broker response was lost.
enum TbankSubmitRecoveryStep {
    /// The broker returned authoritative state for the submit.
    Resolved(Box<TbankOrderReconciliationReports>),
    /// One lookup did not find the request id; T-Bank may still be indexing an accepted order.
    NotFound,
    /// The broker answer was unavailable, ambiguous, or not attributable to this submit.
    Inconclusive,
}

// Cap recovery even when a consumer configures an unusually long LiveNode in-flight window.
const SUBMIT_OUTCOME_RECOVERY_ATTEMPTS: u32 = 5;
const SUBMIT_OUTCOME_RECOVERY_DELAY_CAP: Duration = Duration::from_secs(5);
const SUBMIT_OUTCOME_RECOVERY_MIN_DELAY: Duration = Duration::from_secs(1);
const SUBMIT_OUTCOME_RECOVERY_MAX_BUDGET: Duration = Duration::from_secs(20);
// Bound a single regular-order lookup so a slow response cannot consume the retry window.
const SUBMIT_OUTCOME_RECOVERY_LOOKUP_TIMEOUT: Duration = Duration::from_secs(3);
const RECONCILIATION_RETRY_ATTEMPTS: u32 = 8;
const STOP_ORDER_SUBMIT_RECONCILIATION_WINDOW: Duration = Duration::from_secs(5 * 60);
const RECONNECT_RECONCILIATION_MAX_ATTEMPTS: u32 = 5;
const CANCEL_OUTCOME_RECOVERY_ATTEMPTS: u32 = 5;
#[cfg(not(test))]
const PENDING_CANCEL_IDENTITY_WAIT: Duration = SUBMIT_OUTCOME_RECOVERY_MAX_BUDGET;
#[cfg(test)]
const PENDING_CANCEL_IDENTITY_WAIT: Duration = Duration::from_secs(2);
const RECONNECT_RECONCILIATION_OVERLAP_NANOS: u64 = 5 * 60 * 1_000_000_000;
const STOP_ORDER_QUERY_WINDOW_NANOS: i128 = 24 * 60 * 60 * 1_000_000_000;
const STOP_ORDER_QUERY_SPLIT_FLOOR_NANOS: i128 = 60 * 60 * 1_000_000_000;
const STOP_ORDER_UNBOUNDED_FALLBACK_LOOKBACK_NANOS: i128 = 30 * 24 * 60 * 60 * 1_000_000_000;
const FUTURES_MARGIN_CACHE_TTL: Duration = Duration::from_secs(60);
const MAX_UNRESOLVED_TRADE_FILLS: usize = 1_024;
const MAX_UNRESOLVED_TRADE_FILLS_PER_ORDER: usize = 64;

fn current_utc_day_bounds() -> (prost_types::Timestamp, prost_types::Timestamp) {
    let now = Utc::now();
    let start = now
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .expect("midnight is valid")
        .and_utc();
    (
        prost_types::Timestamp {
            seconds: start.timestamp(),
            nanos: 0,
        },
        prost_types::Timestamp {
            seconds: now.timestamp(),
            nanos: i32::try_from(now.timestamp_subsec_nanos()).unwrap_or(0),
        },
    )
}

fn order_execution_status_filters() -> Vec<i32> {
    [
        TbankOrderExecutionReportStatus::ExecutionReportStatusNew,
        TbankOrderExecutionReportStatus::ExecutionReportStatusPartiallyfill,
        TbankOrderExecutionReportStatus::ExecutionReportStatusFill,
        TbankOrderExecutionReportStatus::ExecutionReportStatusCancelled,
        TbankOrderExecutionReportStatus::ExecutionReportStatusRejected,
    ]
    .into_iter()
    .map(|status| status as i32)
    .collect()
}

fn order_filter_windows(
    from_unix_nanos: i128,
    to_unix_nanos: i128,
) -> Result<Vec<get_orders_request::GetOrdersRequestFilters>> {
    const MAX_WINDOW_NANOS: i128 = 60 * 60 * 1_000_000_000;

    let (today, _) = current_utc_day_bounds();
    let today_unix_nanos = i128::from(today.seconds) * 1_000_000_000;
    let mut cursor = from_unix_nanos.max(today_unix_nanos);
    let to_unix_nanos = to_unix_nanos.max(cursor);
    let mut windows = Vec::new();
    while cursor < to_unix_nanos {
        let end = cursor.saturating_add(MAX_WINDOW_NANOS).min(to_unix_nanos);
        windows.push(get_orders_request::GetOrdersRequestFilters {
            from: Some(unix_nanos_to_timestamp(cursor)?),
            to: Some(unix_nanos_to_timestamp(end)?),
            execution_status: order_execution_status_filters(),
        });
        cursor = end;
    }
    Ok(windows)
}

fn reconnect_reconciliation_from(last_observed_unix_nanos: &AtomicU64) -> i128 {
    i128::from(
        last_observed_unix_nanos
            .load(Ordering::Acquire)
            .saturating_sub(RECONNECT_RECONCILIATION_OVERLAP_NANOS),
    )
}

const STOP_ORDER_SUBMIT_TIMESTAMP_TOLERANCE: Duration = Duration::from_secs(2);

fn stop_order_submit_earliest_timestamp(submitted_ts: UnixNanos) -> u64 {
    let tolerance_nanos =
        u64::try_from(STOP_ORDER_SUBMIT_TIMESTAMP_TOLERANCE.as_nanos()).unwrap_or(u64::MAX);
    submitted_ts.as_u64().saturating_sub(tolerance_nanos)
}

fn stop_order_submit_reconciliation_from(submitted_ts: UnixNanos) -> i128 {
    let now = current_unix_nanos().as_u64();
    let window_nanos =
        u64::try_from(STOP_ORDER_SUBMIT_RECONCILIATION_WINDOW.as_nanos()).unwrap_or(u64::MAX);
    i128::from(
        stop_order_submit_earliest_timestamp(submitted_ts).max(now.saturating_sub(window_nanos)),
    )
}

fn stop_order_is_after_submit(stop: &StopOrder, submitted_ts: UnixNanos, query_from: i128) -> bool {
    match stop.create_date.as_ref() {
        Some(create_date) => timestamp_to_unix_nanos(create_date).is_ok_and(|created_ts| {
            created_ts.as_u64() >= stop_order_submit_earliest_timestamp(submitted_ts)
        }),
        // The broker contract includes create_date. Test/reduced deployments may omit it; in
        // that case trust only an untrimmed request whose lower bound includes the full skew
        // tolerance. A reconciliation clamped by the bounded history window remains unresolved.
        None => query_from == i128::from(stop_order_submit_earliest_timestamp(submitted_ts)),
    }
}

#[derive(Debug, Clone)]
struct TbankPendingSubmit {
    submit_method: crate::execution::TbankSubmitMethod,
    trade_intent_id: Option<String>,
    broker_trade_order_id: Option<String>,
    broker_receipt_id: Option<String>,
    instrument_id: String,
    submitted_ts: UnixNanos,
    quantity_units: Decimal,
    side: crate::common::TbankOrderSide,
    order_type: crate::common::TbankOrderType,
    time_in_force: TimeInForce,
    limit_price: Option<Decimal>,
    trigger_price: Option<Decimal>,
    trailing: Option<crate::execution::TbankTrailingStopParams>,
    confirm_margin_trade: bool,
    venue_order_id: Option<String>,
    last_reconciliation_ts: Option<UnixNanos>,
    stage: TbankPendingSubmitStage,
    recovery_attempts: u32,
}

impl TbankPendingSubmit {
    fn snapshot(&self, client_order_id: &str) -> TbankUnresolvedSubmit {
        TbankUnresolvedSubmit {
            submit_method: self.submit_method,
            trade_intent_id: self.trade_intent_id.clone(),
            broker_trade_order_id: self.broker_trade_order_id.clone(),
            broker_receipt_id: self.broker_receipt_id.clone(),
            client_order_id: client_order_id.to_string(),
            broker_request_id: tbank_broker_request_id_for_client_order_id(client_order_id),
            venue_order_id: self.venue_order_id.clone(),
            instrument_id: self.instrument_id.clone(),
            side: self.side,
            order_type: self.order_type,
            submitted_ts: self.submitted_ts,
            stage: self.stage,
            attempts: self.recovery_attempts,
            last_reconciliation_ts: self.last_reconciliation_ts,
        }
    }
}

/// Returns the delay before the next bounded reconciliation attempt.
///
/// `None` stops the ladder while it can still finish inside the Nautilus in-flight window.
fn next_submit_outcome_recovery_delay(
    policy: &crate::config::TbankReconnectPolicy,
    attempt: u32,
    now: tokio::time::Instant,
    deadline: tokio::time::Instant,
) -> Option<Duration> {
    let delay = crate::grpc::retry::backoff_duration(policy, attempt)
        .max(SUBMIT_OUTCOME_RECOVERY_MIN_DELAY)
        .min(SUBMIT_OUTCOME_RECOVERY_DELAY_CAP);
    (now + delay < deadline).then_some(delay)
}

fn submit_outcome_recovery_budget(config: &TbankExecutionClientConfig) -> Duration {
    let check_interval_ms = u64::from(config.live_node_inflight_check_interval_ms);
    let check_threshold_ms = u64::from(config.live_node_inflight_check_threshold_ms);
    if check_interval_ms == 0 {
        // Nautilus permits zero to disable in-flight polling. Keep the adapter's independent
        // recovery deadline bounded without turning ordinary submission into an instant timeout.
        return SUBMIT_OUTCOME_RECOVERY_MAX_BUDGET;
    }

    // LiveNode checks at a fixed cadence and only acts once both the submit age and the age since
    // the last query reach the threshold. Round the threshold up to the next check tick, then
    // reserve 20% of that full retry window for scheduling and event delivery.
    let ticks_per_threshold = check_threshold_ms.div_ceil(check_interval_ms).max(1);
    let check_period_ms = check_interval_ms.saturating_mul(ticks_per_threshold);
    let retry_count = u64::from(config.live_node_inflight_check_retries).max(1);
    let engine_window_ms = check_period_ms.saturating_mul(retry_count);
    let recovery_budget_ms = engine_window_ms.saturating_sub(engine_window_ms / 5);

    Duration::from_millis(recovery_budget_ms).min(SUBMIT_OUTCOME_RECOVERY_MAX_BUDGET)
}

/// Covers both broker request deadlines and ambiguous-submit recovery before shutdown fails closed.
fn execution_work_drain_timeout(config: &TbankExecutionClientConfig) -> Duration {
    config
        .request_timeout
        .max(submit_outcome_recovery_budget(config))
}

fn submit_outcome_submit_budget(
    configured_timeout: Duration,
    recovery_deadline: tokio::time::Instant,
    now: tokio::time::Instant,
) -> Option<(tokio::time::Instant, Duration)> {
    let remaining = recovery_deadline.saturating_duration_since(now);
    let max_submit_timeout = remaining.saturating_sub(remaining / 2);
    let submit_timeout = configured_timeout.min(max_submit_timeout);
    (!submit_timeout.is_zero()).then_some((now + submit_timeout, submit_timeout))
}

fn submit_outcome_recovery_lookup_deadline(
    recovery_deadline: tokio::time::Instant,
    now: tokio::time::Instant,
) -> tokio::time::Instant {
    (now + SUBMIT_OUTCOME_RECOVERY_LOOKUP_TIMEOUT).min(recovery_deadline)
}

#[derive(Clone)]
enum TbankFuturesMarginFlightState {
    Pending,
    Completed(Box<TbankFuturesMarginResult>),
    Cancelled,
}

type TbankFuturesMarginResult = std::result::Result<TbankInstrumentMetadata, TbankAdapterError>;

struct TbankFuturesMarginFlight {
    state: watch::Sender<TbankFuturesMarginFlightState>,
    _receiver: watch::Receiver<TbankFuturesMarginFlightState>,
}

type TbankFuturesMarginFlights = Arc<Mutex<HashMap<String, Arc<TbankFuturesMarginFlight>>>>;

struct TbankFuturesMarginFlightGuard {
    flights: TbankFuturesMarginFlights,
    cache_key: String,
    flight: Arc<TbankFuturesMarginFlight>,
}

impl Drop for TbankFuturesMarginFlightGuard {
    fn drop(&mut self) {
        let mut flights = self.flights.lock().expect("futures_margin_inflight lock");
        if flights
            .get(&self.cache_key)
            .is_some_and(|flight| Arc::ptr_eq(flight, &self.flight))
        {
            flights.remove(&self.cache_key);
        }
        if matches!(
            &*self.flight.state.borrow(),
            TbankFuturesMarginFlightState::Pending
        ) {
            let _ = self
                .flight
                .state
                .send(TbankFuturesMarginFlightState::Cancelled);
        }
    }
}

// Allow time for quota admission and response headers within the default 30 s deadline.
const EXECUTION_STREAM_PING_MS: i32 = 10_000;

fn execution_stream_requests(
    account_id: String,
) -> (
    OrderStateStreamRequest,
    TradesStreamRequest,
    PortfolioStreamRequest,
    PositionsStreamRequest,
) {
    let ping_settings = Some(crate::grpc::generated::PingDelaySettings {
        ping_delay_ms: Some(EXECUTION_STREAM_PING_MS),
    });
    (
        OrderStateStreamRequest {
            accounts: vec![account_id.clone()],
            ping_delay_millis: Some(EXECUTION_STREAM_PING_MS),
        },
        TradesStreamRequest {
            accounts: vec![account_id.clone()],
            ping_delay_ms: Some(EXECUTION_STREAM_PING_MS),
        },
        PortfolioStreamRequest {
            accounts: vec![account_id.clone()],
            ping_settings,
        },
        PositionsStreamRequest {
            accounts: vec![account_id],
            with_initial_positions: true,
            ping_settings,
        },
    )
}

impl TbankExecutionRuntime {
    fn new(
        mut config: TbankExecutionClientConfig,
        client_id: ClientId,
        account_id: AccountId,
        emitter: ExecutionEventEmitter,
    ) -> Self {
        let credential_source = TbankCredentialSource::take_from_config(&mut config.token);
        Self {
            session: None,
            client_id,
            account_id,
            config,
            credential_source,
            active_credentials: None,
            clients: None,
            connected: Arc::new(AtomicBool::new(false)),
            data_event_sender: Arc::new(Mutex::new(try_get_data_event_sender())),
            instruments: Arc::new(Mutex::new(HashMap::new())),
            futures_margin_refreshed_at: Arc::new(Mutex::new(HashMap::new())),
            futures_margin_inflight: Arc::new(Mutex::new(HashMap::new())),
            futures_margin_generation: Arc::new(Mutex::new(0)),
            futures_margin_generation_id: 0,
            broker_order_index: Arc::new(Mutex::new(TbankBrokerOrderIndex::default())),
            fill_projection: Arc::new(Mutex::new(TbankFillProjection::default())),
            order_status_projection: Arc::new(Mutex::new(HashMap::new())),
            position_projection: Arc::new(Mutex::new(HashMap::new())),
            pending_submits: Arc::new(Mutex::new(HashMap::new())),
            recovery_rpc_deadline: None,
            unresolved_trade_fills: Arc::new(Mutex::new(HashMap::new())),
            unresolved_cancellations: Arc::new(Mutex::new(HashSet::new())),
            pending_cancel_waiters: Arc::new(Mutex::new(HashMap::new())),
            report_requests: Arc::new(TbankReportRequestGate::default()),
            lifecycle_active: Arc::new(TbankLifecycleToken::new(false)),
            emitter,
        }
    }

    fn ensure_lifecycle_active(&self) -> Result<()> {
        if self.lifecycle_active.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(TbankAdapterError::ConfigError(
                "T-Bank execution client is disconnected".to_string(),
            ))
        }
    }

    fn begin_report_request(&self) -> Result<TbankReportRequestGuard> {
        self.report_requests.begin(&self.lifecycle_active)
    }

    fn ensure_previous_generation_resolved(&self) -> Result<()> {
        if self.report_requests.in_flight() != 0 || self.has_unresolved_mutation_outcomes() {
            return Err(TbankAdapterError::ConfigError(
                "cannot connect T-Bank execution client while execution work or mutation outcomes from the previous generation remain unresolved".to_string(),
            ));
        }
        Ok(())
    }

    fn ensure_previous_generation_quiescent(&self) -> Result<()> {
        if self.report_requests.in_flight() != 0 {
            return Err(TbankAdapterError::ConfigError(
                "cannot connect T-Bank execution client for queries while execution work from the previous generation is still active".to_string(),
            ));
        }
        Ok(())
    }

    fn has_unresolved_execution_work(&self) -> bool {
        self.report_requests.in_flight() != 0 || self.has_unresolved_mutation_outcomes()
    }

    fn register_pending_cancel_waiter(
        &self,
        client_order_id: &str,
    ) -> tokio::sync::oneshot::Receiver<std::result::Result<TbankBrokerOrderIdentity, String>> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let mut waiters = self
            .pending_cancel_waiters
            .lock()
            .expect("pending_cancel_waiters lock");
        let order_waiters = waiters.entry(client_order_id.to_string()).or_default();
        order_waiters.retain(|waiter| !waiter.is_closed());
        order_waiters.push(sender);
        receiver
    }

    fn remove_closed_pending_cancel_waiters(&self, client_order_id: &str) {
        let mut waiters = self
            .pending_cancel_waiters
            .lock()
            .expect("pending_cancel_waiters lock");
        let remove_key = if let Some(order_waiters) = waiters.get_mut(client_order_id) {
            order_waiters.retain(|waiter| !waiter.is_closed());
            order_waiters.is_empty()
        } else {
            false
        };
        if remove_key {
            waiters.remove(client_order_id);
        }
    }

    fn notify_pending_cancel(&self, client_order_id: &str, identity: TbankBrokerOrderIdentity) {
        let mut broker_order_index = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock");
        let mut unresolved_cancellations = self
            .unresolved_cancellations
            .lock()
            .expect("unresolved_cancellations lock");
        let already_claimed =
            broker_order_index.take_pending_cancel_identity_claim(client_order_id);
        if !already_claimed {
            unresolved_cancellations.insert(identity.clone());
        }
        drop(unresolved_cancellations);
        drop(broker_order_index);
        let waiters = self
            .pending_cancel_waiters
            .lock()
            .expect("pending_cancel_waiters lock")
            .remove(client_order_id)
            .unwrap_or_default();
        let mut delivered = false;
        for waiter in waiters {
            if waiter.send(Ok(identity.clone())).is_ok() {
                delivered = true;
            }
        }
        if !delivered && !already_claimed {
            tracing::warn!(
                broker_order_id = %identity.broker_order_id,
                "retained resolved T-Bank cancel for reconnect reconciliation"
            );
        }
    }

    fn reject_pending_cancel_waiters(&self, client_order_id: &str, reason: &str) {
        let waiters = self
            .pending_cancel_waiters
            .lock()
            .expect("pending_cancel_waiters lock")
            .remove(client_order_id)
            .unwrap_or_default();
        for waiter in waiters {
            let _ = waiter.send(Err(reason.to_string()));
        }
    }

    fn has_pending_cancel_waiters(&self) -> bool {
        self.pending_cancel_waiters
            .lock()
            .expect("pending_cancel_waiters lock")
            .values()
            .any(|waiters| waiters.iter().any(|waiter| !waiter.is_closed()))
    }

    fn finish_pending_cancel_wait(
        &self,
        client_order_id: &str,
    ) -> Option<TbankBrokerOrderIdentity> {
        let mut broker_order_index = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock");
        let identity = broker_order_index.finish_pending_cancel_wait(client_order_id);
        if let Some(identity) = &identity {
            self.unresolved_cancellations
                .lock()
                .expect("unresolved_cancellations lock")
                .insert(identity.clone());
        }
        identity
    }

    fn refresh_data_event_sender(&self) {
        // Nautilus binds this sender in thread-local runner state. The adapter can be constructed
        // before that binding (notably through a bridge), so resolve it at the lifecycle boundary
        // where the runner has initialized its channels. The shared slot is deliberately updated
        // so already-created worker contexts observe the same channel.
        if let Some(sender) = try_get_data_event_sender() {
            *self
                .data_event_sender
                .lock()
                .expect("data_event_sender lock") = Some(sender);
        }
    }

    fn current_data_event_sender(&self) -> Option<TbankDataEventSender> {
        if let Some(sender) = try_get_data_event_sender() {
            *self
                .data_event_sender
                .lock()
                .expect("data_event_sender lock") = Some(sender.clone());
            return Some(sender);
        }
        self.data_event_sender
            .lock()
            .expect("data_event_sender lock")
            .clone()
    }

    fn publish_snapshot_fill_provenance(&self, fills: &[TbankFillReport]) {
        if fills.is_empty() {
            return;
        }

        self.lifecycle_active.run_if_active(|| {
            let mut projection = self.fill_projection.lock().expect("fill_projection lock");
            // Resolve the runner channel only after the snapshot's RPCs and metadata lookups have
            // finished. The lifecycle gate serializes this provenance update and event with
            // teardown and live publication. Only the commission ledger advances here; execution
            // quantities and deduplication state remain owned by fill projection.
            let sender = self.current_data_event_sender();
            for fill in fills {
                if apply_snapshot_fill_provenance(
                    &mut projection,
                    fill.venue_order_id.as_str(),
                    fill.trade_id.as_str(),
                    fill.report.last_qty.as_decimal(),
                    fill.provenance_commission(),
                ) {
                    fill.publish_provenance_best_effort(sender.as_ref());
                }
            }
        });
    }

    fn has_unresolved_mutation_outcomes(&self) -> bool {
        let unresolved_submit = self
            .pending_submits
            .lock()
            .expect("pending_submits lock")
            .values()
            .any(|pending| pending.stage.blocks_lifecycle_reset());
        let unresolved_cancel = !self
            .unresolved_cancellations
            .lock()
            .expect("unresolved_cancellations lock")
            .is_empty();
        let unresolved_trade_fills = !self
            .unresolved_trade_fills
            .lock()
            .expect("unresolved_trade_fills lock")
            .values()
            .all(Vec::is_empty);
        let pending_cancel_waiters = self.has_pending_cancel_waiters();
        let pending_cancel_index = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .has_pending_cancels();

        unresolved_submit
            || unresolved_cancel
            || unresolved_trade_fills
            || pending_cancel_waiters
            || pending_cancel_index
    }

    fn reset_state(&mut self) {
        // Reset is admitted only after both task groups are drained and mutation outcomes settle.
        let generation = {
            let mut generation = self
                .futures_margin_generation
                .lock()
                .expect("futures_margin_generation lock");
            *generation = generation.saturating_add(1);
            *generation
        };
        self.instruments = Arc::new(Mutex::new(HashMap::new()));
        self.futures_margin_refreshed_at = Arc::new(Mutex::new(HashMap::new()));
        self.futures_margin_inflight = Arc::new(Mutex::new(HashMap::new()));
        self.futures_margin_generation_id = generation;
        self.broker_order_index = Arc::new(Mutex::new(TbankBrokerOrderIndex::default()));
        self.fill_projection = Arc::new(Mutex::new(TbankFillProjection::default()));
        self.order_status_projection = Arc::new(Mutex::new(HashMap::new()));
        self.position_projection = Arc::new(Mutex::new(HashMap::new()));
        self.pending_submits = Arc::new(Mutex::new(HashMap::new()));
        self.unresolved_trade_fills = Arc::new(Mutex::new(HashMap::new()));
        self.unresolved_cancellations = Arc::new(Mutex::new(HashSet::new()));
        self.pending_cancel_waiters = Arc::new(Mutex::new(HashMap::new()));
        self.report_requests = Arc::new(TbankReportRequestGate::default());
        // TaskOwner calls reset only after session and admitted operation tasks have drained.
        self.active_credentials = None;
        self.connected.store(false, Ordering::Release);
        self.lifecycle_active = Arc::new(TbankLifecycleToken::new(false));
    }

    fn begin_connection_generation(&mut self) {
        // Freshness belongs to a broker connection generation. A reconnect must not let a
        // previous session's futures contract suppress GetFuturesMargin for the new session.
        // Replacing the Arc also prevents an in-flight task from the old generation from
        // repopulating the cache used by the new one.
        let generation = *self
            .futures_margin_generation
            .lock()
            .expect("futures_margin_generation lock")
            + 1;
        *self
            .futures_margin_generation
            .lock()
            .expect("futures_margin_generation lock") = generation;
        self.futures_margin_generation_id = generation;
        self.connected = Arc::new(AtomicBool::new(false));
        self.futures_margin_refreshed_at = Arc::new(Mutex::new(HashMap::new()));
        self.futures_margin_inflight = Arc::new(Mutex::new(HashMap::new()));
    }

    fn account_id(&self) -> AccountId {
        self.account_id
    }

    fn publish_account_state(
        &self,
        state: nautilus_model::events::AccountState,
    ) -> anyhow::Result<()> {
        self.emitter.try_send_account_state(state)
    }

    /// Connects the client to the configured T-Bank endpoint.
    #[cfg(test)]
    pub async fn connect(&mut self, task_owner: &mut TbankExecutionTaskOwner) -> Result<()> {
        self.connect_for_node(task_owner).await?;
        task_owner.mark_ready(self);
        Ok(())
    }

    async fn connect_for_node(
        &mut self,
        task_owner: &mut TbankExecutionTaskOwner,
    ) -> Result<Option<UUID4>> {
        self.refresh_data_event_sender();
        if self.is_connected() && self.lifecycle_active.load(Ordering::Acquire) {
            return if task_owner.mutation_admission_open.load(Ordering::Acquire)
                && task_owner.session_tasks.is_open()
            {
                Ok(None)
            } else {
                Err(TbankAdapterError::ConfigError(
                    "T-Bank execution client is already connected for queries only; disconnect before opening an execution session".to_string(),
                ))
            };
        }
        self.ensure_previous_generation_resolved()?;
        task_owner.prepare_operation_generation(self).await?;
        task_owner.prepare_session_generation(self).await?;
        self.clients = None;
        let endpoint = self.config.endpoint_uri()?;
        let credentials = self.credential_source.resolve(self.config.environment)?;
        self.config.validate_settings()?;
        let channel = match &self.session {
            Some(channel) => channel.channel(),
            None => connect_channel(&endpoint, self.config.request_timeout).await?,
        };
        let interceptor = TbankAuthInterceptor::new(Arc::clone(&credentials))?;
        self.clients = Some(TbankGrpcClients::new_with_quota_scope(
            channel,
            interceptor,
            self.config.quota_scope.clone(),
        ));
        self.active_credentials = Some(credentials);
        self.begin_connection_generation();
        self.lifecycle_active = Arc::new(TbankLifecycleToken::new(true));
        self.report_requests.open();
        task_owner.connected_generation = true;
        task_owner.session_drain_completed = false;
        let rollback_lifecycle = self.lifecycle_active.clone();
        let setup_guard = TaskGroupGuard::new(&[&task_owner.session_tasks], move || {
            rollback_lifecycle.store(false, Ordering::Release);
        });
        let setup_result = async {
            self.spawn_execution_streams(task_owner)
                .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?;
            self.publish_startup_account_state().await
        }
        .await;
        let startup_event = match setup_result {
            Ok(event) => event,
            Err(error) => {
                drop(setup_guard);
                if let Err(cleanup_error) = self.disconnect_async(task_owner).await {
                    tracing::error!(%cleanup_error, "T-Bank execution setup rollback drain failed");
                }
                return Err(error);
            }
        };
        setup_guard.disarm();
        tracing::info!(
            environment = ?self.config.environment,
            endpoint = endpoint.as_str(),
            token_present = true,
            account_id_present = true,
            "connected T-Bank execution client"
        );
        Ok(startup_event)
    }

    /// Connects only the query services required for reconciliation.
    pub async fn connect_for_queries(
        &mut self,
        task_owner: &mut TbankExecutionTaskOwner,
    ) -> Result<()> {
        self.refresh_data_event_sender();
        if self.is_connected()
            && self.lifecycle_active.load(Ordering::Acquire)
            && task_owner.session_tasks.is_open()
        {
            return Ok(());
        }
        task_owner.prepare_operation_generation(self).await?;
        task_owner.prepare_session_generation(self).await?;
        self.clients = None;
        let endpoint = self.config.endpoint_uri()?;
        let credentials = self.credential_source.resolve(self.config.environment)?;
        self.config.validate_settings()?;
        let channel = match &self.session {
            Some(channel) => channel.channel(),
            None => connect_channel(&endpoint, self.config.request_timeout).await?,
        };
        let interceptor = TbankAuthInterceptor::new(Arc::clone(&credentials))?;
        self.clients = Some(TbankGrpcClients::new_with_quota_scope(
            channel,
            interceptor,
            self.config.quota_scope.clone(),
        ));
        self.active_credentials = Some(credentials);
        self.begin_connection_generation();
        self.lifecycle_active = Arc::new(TbankLifecycleToken::new(true));
        self.report_requests.open();
        task_owner.connected_generation = true;
        // This connection starts without session workers; a read-only command marks the group
        // as needing async drain before its failure state can be observed.
        task_owner.session_drain_completed = true;
        {
            let _admission = task_owner
                .operation_admission
                .lock()
                .expect("operation_admission lock");
            task_owner
                .external_admission_open
                .store(true, Ordering::Release);
            task_owner
                .mutation_admission_open
                .store(false, Ordering::Release);
            self.connected.store(true, Ordering::Release);
        }
        tracing::info!(
            environment = ?self.config.environment,
            endpoint = endpoint.as_str(),
            token_present = true,
            account_id_present = true,
            "connected T-Bank execution client for query-only snapshot"
        );
        Ok(())
    }

    /// Disconnects the client and stops its background tasks.
    fn disconnect(&mut self, task_owner: &mut TbankExecutionTaskOwner) {
        task_owner.begin_disconnect(self);
        tracing::info!("disconnected T-Bank execution client; session task shutdown requested");
    }

    async fn disconnect_async(&mut self, task_owner: &mut TbankExecutionTaskOwner) -> Result<()> {
        let should_drain = task_owner.begin_disconnect(self);
        let mut first_error = None;
        if should_drain {
            let result = task_owner
                .session_tasks
                .finish_shutdown(TASK_SHUTDOWN_GRACE, TASK_SHUTDOWN_ABORT)
                .await;
            if task_owner.session_tasks.is_empty()
                && !matches!(result, Err(TaskShutdownError::Timeout { .. }))
            {
                task_owner.session_drain_completed = true;
            }
            if let Err(error) = result {
                first_error = Some(task_shutdown_error(error));
            }
        }
        if task_owner.operation_tasks.is_open() {
            task_owner.operation_tasks.begin_shutdown();
        }
        let drain_timeout = execution_work_drain_timeout(&self.config);
        let drained = tokio::time::timeout(drain_timeout, async {
            loop {
                if task_owner.operation_tasks.is_empty() && self.report_requests.in_flight() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        if drained.is_err() {
            return Err(TbankAdapterError::ConfigError(format!(
                "T-Bank execution client timed out draining execution work after {} ms; report requests or mutation outcomes remain unresolved",
                drain_timeout.as_millis()
            )));
        }
        task_owner
            .operation_tasks
            .finish_shutdown(Duration::ZERO, Duration::ZERO)
            .await
            .map_err(task_shutdown_error)?;
        if self.has_unresolved_mutation_outcomes() {
            return Err(TbankAdapterError::ConfigError(
                "T-Bank execution client disconnected with unresolved broker mutation outcomes"
                    .to_string(),
            ));
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        task_owner.apply_pending_reset(self);
        tracing::info!("disconnected T-Bank execution client");
        Ok(())
    }

    /// Returns whether the client is connected.
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    fn record_broker_order_mapping(
        &self,
        route: TbankBrokerOrderRoute,
        client_order_id: &str,
        venue_order_id: &str,
    ) -> bool {
        let should_cancel = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .record_mapping(route, client_order_id, venue_order_id);
        if should_cancel {
            self.notify_pending_cancel(
                client_order_id,
                TbankBrokerOrderIdentity {
                    route,
                    broker_order_id: venue_order_id.to_string(),
                },
            );
        }
        should_cancel
    }

    fn record_activated_stop_child_mapping(
        &self,
        client_order_id: &str,
        stop_order_id: &str,
        child_order_id: &str,
    ) -> bool {
        let mut index = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock");
        let should_cancel = index.record_activated_stop_child_mapping(
            client_order_id,
            stop_order_id,
            child_order_id,
        );
        let mut projection = self.fill_projection.lock().expect("fill_projection lock");
        merge_fill_projection_alias(&mut projection, child_order_id, stop_order_id);
        drop(projection);
        drop(index);
        if should_cancel {
            self.notify_pending_cancel(
                client_order_id,
                TbankBrokerOrderIdentity {
                    route: TbankBrokerOrderRoute::RegularOrder,
                    broker_order_id: child_order_id.to_string(),
                },
            );
        }
        should_cancel
    }

    fn record_activated_stop_child_alias(&self, stop_order_id: &str, child_order_id: &str) {
        self.broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .record_activated_stop_child_alias(stop_order_id, child_order_id);
        merge_fill_projection_alias(
            &mut self.fill_projection.lock().expect("fill_projection lock"),
            child_order_id,
            stop_order_id,
        );
    }

    fn record_activated_stop_child_mapping_and_notify_cancel(
        &mut self,
        client_order_id: &str,
        stop_order_id: &str,
        child_order_id: &str,
    ) {
        self.record_activated_stop_child_mapping(client_order_id, stop_order_id, child_order_id);
        self.record_pending_submit_venue_order_id(client_order_id, child_order_id);
    }

    fn record_broker_order_mapping_and_notify_cancel(
        &mut self,
        route: TbankBrokerOrderRoute,
        client_order_id: &str,
        venue_order_id: &str,
    ) {
        self.record_broker_order_mapping(route, client_order_id, venue_order_id);
        self.record_pending_submit_venue_order_id(client_order_id, venue_order_id);
    }

    fn record_regular_order_alias_and_notify_cancel(
        &mut self,
        client_order_id: &str,
        canonical_order_id: &str,
        current_order_id: &str,
    ) {
        let should_cancel = {
            let mut index = self
                .broker_order_index
                .lock()
                .expect("broker_order_index lock");
            let should_cancel = index.record_regular_order_alias(
                client_order_id,
                canonical_order_id,
                current_order_id,
            );
            let mut projection = self.fill_projection.lock().expect("fill_projection lock");
            merge_fill_projection_alias(&mut projection, current_order_id, canonical_order_id);
            should_cancel
        };
        self.record_pending_submit_venue_order_id(client_order_id, current_order_id);
        if should_cancel {
            self.notify_pending_cancel(
                client_order_id,
                TbankBrokerOrderIdentity {
                    route: TbankBrokerOrderRoute::RegularOrder,
                    broker_order_id: current_order_id.to_string(),
                },
            );
        }
    }

    fn record_pending_submit_venue_order_id(&self, client_order_id: &str, venue_order_id: &str) {
        if client_order_id.is_empty() || venue_order_id.is_empty() {
            return;
        }
        if let Some(pending) = self
            .pending_submits
            .lock()
            .expect("pending_submits lock")
            .get_mut(client_order_id)
        {
            pending.venue_order_id = Some(venue_order_id.to_string());
        }
    }

    fn record_broker_order_route(&self, route: TbankBrokerOrderRoute, client_order_id: &str) {
        self.broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .record_client_order_route(route, client_order_id);
    }

    fn remove_unresolved_broker_order_route(&self, client_order_id: &str) {
        self.broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .remove_unresolved_client_order_route(client_order_id);
        let rejected_or_not_sent = self
            .pending_submits
            .lock()
            .expect("pending_submits lock")
            .get(client_order_id)
            .is_none_or(|p| {
                matches!(
                    p.stage,
                    TbankPendingSubmitStage::Rejected | TbankPendingSubmitStage::DefinitivelyAbsent
                )
            });
        if rejected_or_not_sent {
            self.unresolved_cancellations
                .lock()
                .expect("unresolved_cancellations lock")
                .remove(&TbankBrokerOrderIdentity {
                    route: TbankBrokerOrderRoute::RegularOrder,
                    broker_order_id: tbank_broker_request_id_for_client_order_id(client_order_id),
                });
        }
        self.reject_pending_cancel_waiters(
            client_order_id,
            "T-Bank order submission was rejected before a broker order identity was available",
        );
    }

    fn record_broker_order_id(&self, route: TbankBrokerOrderRoute, venue_order_id: &str) {
        self.broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .record_venue_order_id(route, venue_order_id);
    }

    fn record_managed_order_context(
        &self,
        client_order_id: &str,
        context: TbankManagedOrderContext,
    ) {
        self.broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .record_managed_context(client_order_id, context);
    }

    fn record_submit_order_context(&self, order: &TbankSubmitOrder) {
        let mut index = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock");
        index.record_managed_context(
            order.client_order_id.as_str(),
            TbankManagedOrderContext {
                side: Some(order.side),
                order_type: Some(order.order_type),
                report_order_type: None,
                time_in_force: Some(order.time_in_force),
                quantity_units: Some(order.quantity_units),
                trailing: order.trailing,
            },
        );
    }

    fn get_or_allocate_broker_request_id(&self, client_order_id: &str) -> Result<String> {
        let deterministic = tbank_broker_request_id_for_client_order_id(client_order_id);
        self.broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .get_or_allocate_request_mapping(client_order_id, Some(deterministic.as_str()))
            .map_err(TbankAdapterError::ConfigError)
    }

    fn ensure_broker_request_mapping(&self, order: &TbankSubmitOrder) -> Result<()> {
        let deterministic =
            tbank_broker_request_id_for_client_order_id(order.client_order_id.as_str());
        if order.broker_request_id != deterministic {
            return Err(TbankAdapterError::ConfigError(format!(
                "custom broker request id {} is unsupported for client order {}; use deterministic id {deterministic}",
                order.broker_request_id, order.client_order_id
            )));
        }
        let mapped = self.get_or_allocate_broker_request_id(order.client_order_id.as_str())?;
        if mapped != order.broker_request_id {
            return Err(TbankAdapterError::ConfigError(format!(
                "client order {} is already mapped to broker request id {mapped}, refusing conflicting id {}",
                order.client_order_id, order.broker_request_id
            )));
        }
        Ok(())
    }

    fn record_stop_order_context(
        &self,
        client_order_id: &str,
        stop: &StopOrder,
        metadata: &TbankInstrumentMetadata,
    ) {
        let existing = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .managed_context_for_client_order_id(client_order_id);
        let trailing = match trailing_params_from_stop(stop) {
            Ok(Some(params)) => Some(params),
            Ok(None) => existing.as_ref().and_then(|context| context.trailing),
            Err(error) => {
                tracing::warn!(%error, "could not preserve external T-Bank trailing-stop context");
                existing.as_ref().and_then(|context| context.trailing)
            }
        };
        self.record_managed_order_context(
            client_order_id,
            TbankManagedOrderContext {
                side: existing
                    .as_ref()
                    .and_then(|context| context.side)
                    .or_else(|| tbank_side_from_stop_direction(stop.direction)),
                order_type: existing
                    .as_ref()
                    .and_then(|context| context.order_type)
                    .or_else(|| tbank_order_type_from_stop_order(stop)),
                report_order_type: existing
                    .as_ref()
                    .and_then(|context| context.report_order_type)
                    .or_else(|| Some(nautilus_stop_order_type(stop))),
                time_in_force: existing
                    .as_ref()
                    .and_then(|context| context.time_in_force)
                    .or(Some(TimeInForce::Gtc)),
                quantity_units: existing
                    .as_ref()
                    .and_then(|context| context.quantity_units)
                    .or_else(|| {
                        Some(Decimal::from(stop.lots_requested) * Decimal::from(metadata.lot))
                    }),
                trailing,
            },
        );
    }

    fn managed_order_type_for_client_order_id(
        &self,
        client_order_id: Option<&str>,
    ) -> Option<crate::common::TbankOrderType> {
        client_order_id.and_then(|client_order_id| {
            self.broker_order_index
                .lock()
                .expect("broker_order_index lock")
                .managed_context_for_client_order_id(client_order_id)
                .and_then(|context| context.order_type)
        })
    }

    fn known_broker_order_identity(
        &self,
        client_order_id: Option<&ClientOrderId>,
        venue_order_id: Option<&VenueOrderId>,
    ) -> Option<TbankBrokerOrderIdentity> {
        self.broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .identity_for(
                client_order_id.as_ref().map(|id| id.as_str()),
                venue_order_id.as_ref().map(|id| id.as_str()),
            )
    }

    fn known_regular_broker_order_ids(&self) -> Vec<String> {
        self.broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .known_regular_broker_order_ids()
    }

    fn unresolved_regular_request_mappings(&self) -> Vec<(String, String)> {
        self.broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .unresolved_regular_request_mappings()
    }

    fn known_stop_broker_order_ids(&self) -> Vec<String> {
        self.broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .known_stop_broker_order_ids()
    }

    async fn resolve_cancel_target(
        &mut self,
        client_order_id: &str,
        venue_order_id: Option<&str>,
    ) -> Result<TbankCancelTarget> {
        let venue_order_id = venue_order_id.filter(|venue_order_id| !venue_order_id.is_empty());
        let (known_identity, pending_route, pending_cancel_owner) = {
            let mut index = self
                .broker_order_index
                .lock()
                .expect("broker_order_index lock");
            let known_identity = index
                .identity_for(Some(client_order_id), venue_order_id)
                .or_else(|| {
                    let request_id = tbank_broker_request_id_for_client_order_id(client_order_id);
                    (venue_order_id.is_none()
                        && index.is_known_regular_order_request_id(&request_id))
                    .then_some(TbankBrokerOrderIdentity {
                        route: TbankBrokerOrderRoute::RegularOrder,
                        broker_order_id: request_id,
                    })
                });
            let (pending_route, pending_cancel_owner) = if known_identity.is_none() {
                let route = index.route_for_client_order_id(client_order_id);
                let owner = route.is_some()
                    && venue_order_id.is_none()
                    && index.record_pending_cancel(client_order_id);
                (route, owner)
            } else {
                (None, false)
            };
            (known_identity, pending_route, pending_cancel_owner)
        };
        if let Some(identity) = known_identity {
            return Ok(TbankCancelTarget::Ready(identity));
        }
        if let Some(route) = pending_route {
            if let Some(venue_order_id) = venue_order_id {
                return Ok(TbankCancelTarget::Ready(TbankBrokerOrderIdentity {
                    route,
                    broker_order_id: venue_order_id.to_string(),
                }));
            }
            return Ok(TbankCancelTarget::Pending {
                route,
                client_order_id: client_order_id.to_string(),
                owner: pending_cancel_owner,
            });
        }
        if venue_order_id.is_some()
            && let Some(identity) = self.stop_order_identity_from_broker(venue_order_id).await?
        {
            return Ok(TbankCancelTarget::Ready(identity));
        }
        if let Some(venue_order_id) = venue_order_id {
            return Ok(TbankCancelTarget::Ready(TbankBrokerOrderIdentity {
                route: TbankBrokerOrderRoute::RegularOrder,
                broker_order_id: venue_order_id.to_string(),
            }));
        }
        Err(TbankAdapterError::BrokerOrderIdentityUnresolved(format!(
            "client order {client_order_id} has no resolved broker order ID"
        )))
    }

    async fn recover_ambiguous_cancel(
        &mut self,
        identity: TbankBrokerOrderIdentity,
    ) -> Result<TbankCancelRecoveryOutcome> {
        self.unresolved_cancellations
            .lock()
            .expect("unresolved_cancellations lock")
            .insert(identity.clone());
        let mut last_error = None;
        for attempt in 0..CANCEL_OUTCOME_RECOVERY_ATTEMPTS {
            tokio::time::sleep(crate::grpc::retry::backoff_duration(
                &self.config.reconnect_policy,
                attempt,
            ))
            .await;
            match self
                .cancel_resolved_broker_order_unchecked(identity.clone())
                .await
            {
                Ok(()) => {
                    // Cancel RPC success does not account for executions racing the cancellation.
                    return Ok(
                        if self
                            .reconcile_cancel_after_terminal_response(&identity)
                            .await?
                        {
                            TbankCancelRecoveryOutcome::Canceled
                        } else {
                            TbankCancelRecoveryOutcome::Active
                        },
                    );
                }
                Err(error)
                    if matches!(
                        classify_command_failure(&error),
                        CommandFailure::Ambiguous(_)
                    ) =>
                {
                    tracing::warn!(
                        %error,
                        attempt = attempt + 1,
                        "T-Bank cancel outcome is still ambiguous"
                    );
                    last_error = Some(error);
                }
                Err(error) => {
                    tracing::info!(
                        %error,
                        attempt = attempt + 1,
                        "T-Bank cancel retry reached a terminal broker response"
                    );
                    match self
                        .reconcile_cancel_after_terminal_response(&identity)
                        .await
                    {
                        Ok(true) => {
                            tracing::info!(
                                attempt = attempt + 1,
                                "reconciled ambiguous T-Bank cancel as completed"
                            );
                            return Ok(TbankCancelRecoveryOutcome::Canceled);
                        }
                        Ok(false) => return Ok(TbankCancelRecoveryOutcome::Active),
                        Err(reconciliation_error) => {
                            tracing::warn!(
                                %reconciliation_error,
                                attempt = attempt + 1,
                                "could not reconcile terminal T-Bank cancel response"
                            );
                            return Err(reconciliation_error);
                        }
                    }
                }
            }
        }
        tracing::warn!(
            attempts = CANCEL_OUTCOME_RECOVERY_ATTEMPTS,
            "T-Bank cancel outcome remained ambiguous after bounded retries"
        );
        Err(last_error.map_or_else(
            || {
                TbankAdapterError::ConfigError(
                    "T-Bank cancel outcome remained unresolved".to_string(),
                )
            },
            |error| error.error,
        ))
    }

    async fn reconcile_cancel_after_terminal_response(
        &mut self,
        identity: &TbankBrokerOrderIdentity,
    ) -> Result<bool> {
        let broker_order_id = identity.broker_order_id.as_str();
        let cancelled = match identity.route {
            TbankBrokerOrderRoute::RegularOrder => {
                let state = self.query_order(broker_order_id).await?;
                if self.emitter.is_initialized() {
                    let now = current_unix_nanos();
                    let report = self
                        .order_status_report_from_state_with_lots(
                            self.account_id(),
                            state.clone(),
                            now,
                        )
                        .await
                        .map_err(|e| TbankAdapterError::ConversionError(e.to_string()))?;
                    let fills = self
                        .reconciled_fill_reports_from_state(&state, &report, now)
                        .map_err(|e| TbankAdapterError::ConversionError(e.to_string()))?;
                    self.lifecycle_active.run_if_active(|| {
                        if let Some(report) =
                            project_order_status_report(&self.order_status_projection, report)
                        {
                            self.emitter.send_order_with_fills(report, fills);
                        } else {
                            for fill in fills {
                                self.emitter.send_fill_report(fill);
                            }
                        }
                    });
                }
                match TbankOrderExecutionReportStatus::try_from(state.execution_report_status).ok()
                {
                    Some(TbankOrderExecutionReportStatus::ExecutionReportStatusCancelled) => true,
                    Some(
                        TbankOrderExecutionReportStatus::ExecutionReportStatusNew
                        | TbankOrderExecutionReportStatus::ExecutionReportStatusPartiallyfill
                        | TbankOrderExecutionReportStatus::ExecutionReportStatusFill
                        | TbankOrderExecutionReportStatus::ExecutionReportStatusRejected,
                    ) => false,
                    _ => {
                        return Err(TbankAdapterError::ConfigError(format!(
                            "T-Bank order {broker_order_id} has unknown status during cancel reconciliation"
                        )));
                    }
                }
            }
            TbankBrokerOrderRoute::StopOrder => {
                let stop = self
                    .query_stop_orders_for_reconciliation(None)
                    .await?
                    .stop_orders
                    .into_iter()
                    .find(|order| order.stop_order_id == broker_order_id)
                    .ok_or_else(|| {
                        TbankAdapterError::ConfigError(format!(
                            "T-Bank stop order {broker_order_id} was absent during cancel reconciliation"
                        ))
                    })?;
                match StopOrderStatusOption::try_from(stop.status).ok() {
                    Some(StopOrderStatusOption::StopOrderStatusCanceled) => true,
                    Some(
                        StopOrderStatusOption::StopOrderStatusActive
                        | StopOrderStatusOption::StopOrderStatusExecuted
                        | StopOrderStatusOption::StopOrderStatusExpired,
                    ) => false,
                    _ => {
                        return Err(TbankAdapterError::ConfigError(format!(
                            "T-Bank stop order {broker_order_id} has unknown status during cancel reconciliation"
                        )));
                    }
                }
            }
        };
        self.unresolved_cancellations
            .lock()
            .expect("unresolved_cancellations lock")
            .remove(identity);
        Ok(cancelled)
    }

    #[cfg(test)]
    fn cancellation_is_unresolved(&self, identity: &TbankBrokerOrderIdentity) -> bool {
        self.unresolved_cancellations
            .lock()
            .expect("unresolved_cancellations lock")
            .contains(identity)
    }

    async fn stop_order_identity_from_broker(
        &mut self,
        venue_order_id: Option<&str>,
    ) -> Result<Option<TbankBrokerOrderIdentity>> {
        let stop = self.stop_order_from_broker(venue_order_id).await?;
        let Some(stop) = stop else {
            return Ok(None);
        };
        self.record_broker_order_id(
            TbankBrokerOrderRoute::StopOrder,
            stop.stop_order_id.as_str(),
        );
        Ok(Some(TbankBrokerOrderIdentity {
            route: TbankBrokerOrderRoute::StopOrder,
            broker_order_id: stop.stop_order_id,
        }))
    }

    async fn stop_order_from_broker(
        &mut self,
        venue_order_id: Option<&str>,
    ) -> Result<Option<StopOrder>> {
        let stops = match self.query_stop_orders_for_reconciliation(None).await {
            Ok(response) => response.stop_orders,
            // A venue may expose only the regular-order API in a test or reduced
            // deployment. Preserve the regular-order fallback in that case.
            Err(TbankAdapterError::GrpcStatus {
                code: tonic::Code::Unimplemented,
                ..
            }) => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(stops.into_iter().find(|stop| {
            venue_order_id.is_some_and(|venue_order_id| {
                stop.stop_order_id == venue_order_id
                    || stop.exchange_order_id.as_deref() == Some(venue_order_id)
            })
        }))
    }

    fn record_pending_submit(&self, order: &TbankSubmitOrder, submitted_ts: UnixNanos) {
        self.pending_submits
            .lock()
            .expect("pending_submits lock")
            .entry(order.client_order_id.clone())
            .or_insert_with(|| TbankPendingSubmit {
                submit_method: order.submit_method,
                trade_intent_id: None,
                broker_trade_order_id: None,
                broker_receipt_id: None,
                instrument_id: order.instrument_id.clone(),
                submitted_ts,
                quantity_units: order.quantity_units,
                side: order.side,
                order_type: order.order_type,
                time_in_force: order.time_in_force,
                limit_price: order.limit_price,
                trigger_price: order.trigger_price,
                trailing: order.trailing,
                confirm_margin_trade: order.confirm_margin_trade,
                venue_order_id: None,
                last_reconciliation_ts: None,
                stage: TbankPendingSubmitStage::Submitted,
                recovery_attempts: 0,
            });
    }

    fn prepare_submit_route(&self, client_order_id: &ClientOrderId, order_type: OrderType) {
        let route = if matches!(
            order_type,
            OrderType::StopMarket
                | OrderType::MarketIfTouched
                | OrderType::TrailingStopMarket
                | OrderType::TrailingStopLimit
        ) {
            TbankBrokerOrderRoute::StopOrder
        } else {
            TbankBrokerOrderRoute::RegularOrder
        };
        let mut index = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock");
        if route == TbankBrokerOrderRoute::RegularOrder {
            let request_id = tbank_broker_request_id_for_client_order_id(client_order_id.as_str());
            index
                .get_or_allocate_request_mapping(client_order_id.as_str(), Some(&request_id))
                .expect("Nautilus client order must retain its deterministic request UUID");
        }
        index.record_client_order_route(route, client_order_id.as_str());
    }

    fn mark_pending_submit_stage(
        &self,
        client_order_id: &str,
        stage: TbankPendingSubmitStage,
        reconciliation_ts: Option<UnixNanos>,
    ) {
        if let Some(pending) = self
            .pending_submits
            .lock()
            .expect("pending_submits lock")
            .get_mut(client_order_id)
        {
            if pending.stage.is_broker_confirmed() && !stage.is_broker_confirmed() {
                return;
            }
            pending.stage = stage;
            if let Some(ts) = reconciliation_ts {
                pending.last_reconciliation_ts = Some(ts);
            }
            tracing::debug!(
                instrument_id = %pending.instrument_id,
                submitted_ts = %pending.submitted_ts,
                quantity_units = %pending.quantity_units,
                side = ?pending.side,
                order_type = ?pending.order_type,
                stage = ?pending.stage,
                "updated T-Bank pending submit state"
            );
        }
        if stage == TbankPendingSubmitStage::Rejected {
            self.unresolved_cancellations
                .lock()
                .expect("unresolved_cancellations lock")
                .remove(&TbankBrokerOrderIdentity {
                    route: TbankBrokerOrderRoute::RegularOrder,
                    broker_order_id: tbank_broker_request_id_for_client_order_id(client_order_id),
                });
        }
    }

    fn mark_pending_submit_report(&self, report: &OrderStatusReport) {
        mark_pending_submit_order_report(&self.pending_submits, report);
    }

    /// Settles a pending submit with an adapter-side outcome no broker order report confirmed.
    fn mark_pending_submit_terminal(
        &self,
        client_order_id: &str,
        stage: TbankPendingSubmitStage,
        attempts: u32,
        reconciliation_ts: UnixNanos,
    ) {
        let snapshot = {
            let mut pending_submits = self.pending_submits.lock().expect("pending_submits lock");
            let Some(pending) = pending_submits.get_mut(client_order_id) else {
                return;
            };
            if pending.stage.is_broker_confirmed() {
                return;
            }
            pending.stage = stage;
            pending.recovery_attempts = attempts;
            pending.last_reconciliation_ts = Some(reconciliation_ts);
            pending.snapshot(client_order_id)
        };
        tracing::warn!(
            client_order_id = %snapshot.client_order_id,
            instrument_id = %snapshot.instrument_id,
            side = ?snapshot.side,
            order_type = ?snapshot.order_type,
            submitted_ts = %snapshot.submitted_ts,
            stage = ?snapshot.stage,
            attempts = snapshot.attempts,
            last_reconciliation_ts = ?snapshot.last_reconciliation_ts,
            "T-Bank submit outcome settled without a broker response"
        );
    }

    fn touch_pending_submit_reconciliation(
        &self,
        client_order_id: &str,
        attempts: u32,
        reconciliation_ts: UnixNanos,
    ) {
        if let Some(pending) = self
            .pending_submits
            .lock()
            .expect("pending_submits lock")
            .get_mut(client_order_id)
        {
            pending.recovery_attempts = attempts;
            pending.last_reconciliation_ts = Some(reconciliation_ts);
        }
    }

    /// Returns the pending submits whose outcome no broker order report has confirmed.
    ///
    /// Consumers gate live entries on this snapshot instead of scraping adapter logs. Order is
    /// stable: oldest submit first.
    #[must_use]
    pub fn unresolved_submits(&self) -> Vec<TbankUnresolvedSubmit> {
        let mut unresolved = self
            .pending_submits
            .lock()
            .expect("pending_submits lock")
            .iter()
            .filter(|(_, pending)| !pending.stage.is_broker_confirmed())
            .map(|(client_order_id, pending)| pending.snapshot(client_order_id))
            .collect::<Vec<_>>();
        unresolved.sort_by_key(|pending| pending.submitted_ts);
        unresolved
    }

    fn pending_submit_timestamp(&self, client_order_id: &str) -> Option<UnixNanos> {
        self.pending_submits
            .lock()
            .expect("pending_submits lock")
            .get(client_order_id)
            .map(|pending| pending.submitted_ts)
    }

    fn mark_pending_submit_fill_report(&self, report: &FillReport) {
        mark_pending_submit_fill_report(&self.pending_submits, report);
    }

    fn record_trade_order_mappings_from_order_state(
        &self,
        state: &OrderState,
        venue_order_id: &str,
    ) {
        if venue_order_id.is_empty() {
            return;
        }
        let mut index = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock");
        for stage in &state.stages {
            index.record_trade_order_mapping(stage.trade_id.as_str(), venue_order_id);
        }
    }

    async fn recover_submit_outcome(
        &mut self,
        order: TbankSubmitOrder,
        metadata: TbankInstrumentMetadata,
        ts_init: UnixNanos,
        deadline: tokio::time::Instant,
        emitter: ExecutionEventEmitter,
    ) {
        let policy = self.config.reconnect_policy.clone();
        let mut attempts = 0_u32;
        for attempt in 0..SUBMIT_OUTCOME_RECOVERY_ATTEMPTS {
            let Some(delay) = next_submit_outcome_recovery_delay(
                &policy,
                attempt,
                tokio::time::Instant::now(),
                deadline,
            ) else {
                break;
            };
            tokio::time::sleep(delay).await;
            attempts = attempt + 1;
            let reconciliation_ts = current_unix_nanos();
            match self
                .step_submit_outcome_recovery(&order, &metadata, ts_init, deadline)
                .await
            {
                TbankSubmitRecoveryStep::Resolved(reconciled) => {
                    self.mark_pending_submit_report(&reconciled.order_report);
                    let reports = order_status_execution_reports(
                        reconciled.order_report,
                        reconciled.fill_reports,
                    );
                    self.lifecycle_active.run_if_active(|| {
                        for report in reports {
                            emitter.send_execution_report(report);
                        }
                    });
                    tracing::info!(
                        client_order_id = %order.client_order_id,
                        attempt = attempts,
                        "recovered unresolved T-Bank submit outcome"
                    );
                    return;
                }
                // A single miss is not broker finality; retain request identity for later recovery.
                TbankSubmitRecoveryStep::NotFound | TbankSubmitRecoveryStep::Inconclusive => {
                    self.touch_pending_submit_reconciliation(
                        order.client_order_id.as_str(),
                        attempts,
                        reconciliation_ts,
                    );
                }
            }
        }
        self.mark_pending_submit_terminal(
            order.client_order_id.as_str(),
            TbankPendingSubmitStage::Unresolved,
            attempts,
            current_unix_nanos(),
        );
    }

    /// Submits an order to T-Bank.
    pub(super) async fn submit_order_with_recovery_deadline(
        &mut self,
        order: &TbankSubmitOrder,
        instrument: &TbankInstrumentMetadata,
        recovery_deadline: tokio::time::Instant,
    ) -> std::result::Result<TbankSubmitResponse, TbankCommandError> {
        let preserve_prior_outcome = self
            .pending_submits
            .lock()
            .expect("pending_submits lock")
            .get(&order.client_order_id)
            .is_some_and(|p| {
                p.stage != TbankPendingSubmitStage::Rejected
                    && p.stage != TbankPendingSubmitStage::DefinitivelyAbsent
            });
        if let Err(error) = self.ensure_broker_request_mapping(order) {
            if !preserve_prior_outcome {
                self.remove_unresolved_broker_order_route(order.client_order_id.as_str());
            }
            return Err(TbankCommandError::before_rpc(error));
        }
        let (submit_deadline, request_timeout) = match submit_outcome_submit_budget(
            self.config.request_timeout,
            recovery_deadline,
            tokio::time::Instant::now(),
        ) {
            Some(budget) => budget,
            None => {
                if !preserve_prior_outcome {
                    self.remove_unresolved_broker_order_route(order.client_order_id.as_str());
                }
                return Err(TbankCommandError::before_rpc(
                    TbankAdapterError::GrpcStatus {
                        code: tonic::Code::DeadlineExceeded,
                        message: "submit recovery deadline leaves no dispatch window".into(),
                    },
                ));
            }
        };
        if self
            .pending_submits
            .lock()
            .expect("pending_submits lock")
            .get(&order.client_order_id)
            .is_some_and(|p| {
                p.submit_method != order.submit_method
                    || p.instrument_id != order.instrument_id
                    || p.side != order.side
                    || p.order_type != order.order_type
                    || p.quantity_units != order.quantity_units
                    || p.time_in_force != order.time_in_force
                    || p.limit_price != order.limit_price
                    || p.trigger_price != order.trigger_price
                    || p.trailing != order.trailing
                    || p.confirm_margin_trade != order.confirm_margin_trade
            })
        {
            return Err(TbankCommandError::before_rpc(
                TbankAdapterError::ConfigError(
                    "a logical order cannot change method or normalized terms during retry".into(),
                ),
            ));
        }
        self.record_pending_submit(order, current_unix_nanos());
        let dispatch_marker = self.config.submit_admission.as_ref().map_or_else(
            || {
                crate::grpc::limited_channel::TbankDispatchMarker::for_order(
                    order.client_order_id.clone(),
                )
            },
            |admission| admission.marker(order.client_order_id.clone()),
        );
        let result = match tokio::time::timeout_at(
            submit_deadline,
            self.submit_order_request(
                order,
                instrument,
                request_timeout,
                dispatch_marker.clone(),
                preserve_prior_outcome,
            ),
        )
        .await
        {
            Ok(Err(mut error)) => {
                if !dispatch_marker.started() {
                    error.stage = TbankCommandStage::BeforeRpc;
                }
                Err(error)
            }
            Ok(result) => result,
            Err(_) => Err(TbankCommandError {
                stage: if dispatch_marker.started() {
                    TbankCommandStage::RpcStarted
                } else {
                    TbankCommandStage::BeforeRpc
                },
                error: TbankAdapterError::GrpcStatus {
                    code: tonic::Code::DeadlineExceeded,
                    message: "submit exceeded its reserved deadline".into(),
                },
            }),
        };
        if result.is_err() && !dispatch_marker.started() && !preserve_prior_outcome {
            let confirmed = self
                .pending_submits
                .lock()
                .expect("pending_submits lock")
                .get(&order.client_order_id)
                .is_some_and(|p| p.stage.is_broker_confirmed());
            if !confirmed {
                self.remove_unresolved_broker_order_route(&order.client_order_id);
                self.mark_pending_submit_stage(
                    &order.client_order_id,
                    TbankPendingSubmitStage::Rejected,
                    None,
                );
                self.unresolved_cancellations
                    .lock()
                    .expect("unresolved_cancellations lock")
                    .remove(&TbankBrokerOrderIdentity {
                        route: TbankBrokerOrderRoute::RegularOrder,
                        broker_order_id: order.broker_request_id.clone(),
                    });
            }
        }
        result
    }

    async fn submit_order_request(
        &mut self,
        order: &TbankSubmitOrder,
        instrument: &TbankInstrumentMetadata,
        request_timeout: Duration,
        dispatch_marker: crate::grpc::limited_channel::TbankDispatchMarker,
        preserve_prior_outcome: bool,
    ) -> std::result::Result<TbankSubmitResponse, TbankCommandError> {
        if let Err(error) = self.config.ensure_submit_allowed() {
            if !preserve_prior_outcome {
                self.remove_unresolved_broker_order_route(order.client_order_id.as_str());
                self.mark_pending_submit_stage(
                    order.client_order_id.as_str(),
                    TbankPendingSubmitStage::Rejected,
                    None,
                );
            }
            return Err(TbankCommandError::before_rpc(error));
        }
        let account_id = match self.config.resolve_account_id() {
            Ok(account_id) => account_id,
            Err(error) => {
                if !preserve_prior_outcome {
                    self.remove_unresolved_broker_order_route(order.client_order_id.as_str());
                    self.mark_pending_submit_stage(
                        order.client_order_id.as_str(),
                        TbankPendingSubmitStage::Rejected,
                        None,
                    );
                }
                return Err(TbankCommandError::before_rpc(error));
            }
        };

        let service = order.service(self.config.environment);
        let route = broker_order_route_for_submit(order, service);
        self.record_broker_order_route(route, order.client_order_id.as_str());
        self.record_submit_order_context(order);

        let result = if order.submit_method == crate::execution::TbankSubmitMethod::PostOrderAsync {
            let request =
                crate::execution::build_post_order_async_request(order, &account_id, instrument)
                    .map_err(TbankCommandError::before_rpc)?;
            let live = self.config.environment.is_live();
            let clients = self.clients_mut().map_err(TbankCommandError::before_rpc)?;
            let response = if live {
                clients
                    .orders
                    .post_order_async(crate::grpc::request::with_dispatch_marker(
                        request,
                        request_timeout,
                        dispatch_marker.clone(),
                    ))
                    .await
            } else {
                clients
                    .sandbox
                    .post_sandbox_order_async(crate::grpc::request::with_dispatch_marker(
                        request,
                        request_timeout,
                        dispatch_marker.clone(),
                    ))
                    .await
            };
            response
                .map(|r| TbankSubmitResponse::Async(r.into_inner()))
                .map_err(|s| TbankCommandError::rpc_started(s.into()))
        } else {
            match service {
                TbankExecutionService::LiveOrders => {
                    match build_post_order_request(order, &account_id, instrument) {
                        Ok(request) => match self.clients_mut() {
                            Ok(clients) => clients
                                .orders
                                .post_order(crate::grpc::request::with_dispatch_marker(
                                    request,
                                    request_timeout,
                                    dispatch_marker.clone(),
                                ))
                                .await
                                .map_err(|status| {
                                    TbankCommandError::rpc_started(TbankAdapterError::from(status))
                                })
                                .map(|response| TbankSubmitResponse::Order(response.into_inner())),
                            Err(error) => Err(TbankCommandError::before_rpc(error)),
                        },
                        Err(error) => Err(TbankCommandError::before_rpc(error)),
                    }
                }
                TbankExecutionService::LiveStopOrders => {
                    match build_post_stop_order_request(order, &account_id, instrument) {
                        Ok(request) => match self.clients_mut() {
                            Ok(clients) => clients
                                .stop_orders
                                .post_stop_order(crate::grpc::request::with_dispatch_marker(
                                    request,
                                    request_timeout,
                                    dispatch_marker.clone(),
                                ))
                                .await
                                .map_err(|status| {
                                    TbankCommandError::rpc_started(TbankAdapterError::from(status))
                                })
                                .map(|response| {
                                    TbankSubmitResponse::StopOrder(response.into_inner())
                                }),
                            Err(error) => Err(TbankCommandError::before_rpc(error)),
                        },
                        Err(error) => Err(TbankCommandError::before_rpc(error)),
                    }
                }
                TbankExecutionService::Sandbox => match order.order_type {
                    crate::common::TbankOrderType::Market
                    | crate::common::TbankOrderType::Limit => {
                        match build_post_order_request(order, &account_id, instrument) {
                            Ok(request) => match self.clients_mut() {
                                Ok(clients) => clients
                                    .sandbox
                                    .post_sandbox_order(crate::grpc::request::with_dispatch_marker(
                                        request,
                                        request_timeout,
                                        dispatch_marker.clone(),
                                    ))
                                    .await
                                    .map_err(|status| {
                                        TbankCommandError::rpc_started(TbankAdapterError::from(
                                            status,
                                        ))
                                    })
                                    .map(|response| {
                                        TbankSubmitResponse::Order(response.into_inner())
                                    }),
                                Err(error) => Err(TbankCommandError::before_rpc(error)),
                            },
                            Err(error) => Err(TbankCommandError::before_rpc(error)),
                        }
                    }
                    crate::common::TbankOrderType::StopMarket
                    | crate::common::TbankOrderType::MarketIfTouched
                    | crate::common::TbankOrderType::TrailingStopMarket
                    | crate::common::TbankOrderType::TrailingStopLimit => {
                        const RPC: &str = "SandboxService.PostSandboxStopOrder";
                        tracing::debug!(
                            rpc = RPC,
                            instrument_id = %order.instrument_id,
                            order_type = ?order.order_type,
                            "calling T-Bank RPC"
                        );
                        match build_post_stop_order_request(order, &account_id, instrument) {
                            Ok(request) => match self.clients_mut() {
                                Ok(clients) => clients
                                    .sandbox
                                    .post_sandbox_stop_order(
                                        crate::grpc::request::with_dispatch_marker(
                                            request,
                                            request_timeout,
                                            dispatch_marker.clone(),
                                        ),
                                    )
                                    .await
                                    .map_err(|status| {
                                        TbankCommandError::rpc_started(TbankAdapterError::from(
                                            status,
                                        ))
                                    })
                                    .map(|response| {
                                        TbankSubmitResponse::StopOrder(response.into_inner())
                                    }),
                                Err(error) => Err(TbankCommandError::before_rpc(error)),
                            },
                            Err(error) => Err(TbankCommandError::before_rpc(error)),
                        }
                    }
                },
            }
        };

        if let Err(error) = &result {
            let rpc = match service {
                TbankExecutionService::Sandbox
                    if matches!(
                        order.order_type,
                        crate::common::TbankOrderType::StopMarket
                            | crate::common::TbankOrderType::MarketIfTouched
                            | crate::common::TbankOrderType::TrailingStopMarket
                            | crate::common::TbankOrderType::TrailingStopLimit
                    ) =>
                {
                    "SandboxService.PostSandboxStopOrder"
                }
                TbankExecutionService::Sandbox
                    if order.submit_method
                        == crate::execution::TbankSubmitMethod::PostOrderAsync =>
                {
                    "SandboxService.PostSandboxOrderAsync"
                }
                TbankExecutionService::Sandbox => "SandboxService.PostSandboxOrder",
                TbankExecutionService::LiveOrders
                    if order.submit_method
                        == crate::execution::TbankSubmitMethod::PostOrderAsync =>
                {
                    "OrdersService.PostOrderAsync"
                }
                TbankExecutionService::LiveOrders => "OrdersService.PostOrder",
                TbankExecutionService::LiveStopOrders => "StopOrdersService.PostStopOrder",
            };
            log_tbank_rpc_failure(rpc, &error.error);
        }

        match result {
            Ok(response) => {
                if let TbankSubmitResponse::Async(ack) = &response {
                    if ack.order_request_id != order.broker_request_id {
                        return Err(TbankCommandError::rpc_started(
                            TbankAdapterError::SubmitOutcomeUnknown(
                                "async response request UUID does not match submitted order".into(),
                            ),
                        ));
                    }
                    // A stream can already have confirmed the order. Do not regress its state.
                    if let Some(pending) = self
                        .pending_submits
                        .lock()
                        .expect("pending_submits lock")
                        .get_mut(&order.client_order_id)
                    {
                        pending.trade_intent_id = ack.trade_intent_id.clone();
                    }
                    return Ok(response);
                }
                let (route, broker_order_id, identity_name) = match &response {
                    TbankSubmitResponse::Async(_) => unreachable!(),
                    TbankSubmitResponse::Order(response) => (
                        TbankBrokerOrderRoute::RegularOrder,
                        response.order_id.as_str(),
                        "order_id",
                    ),
                    TbankSubmitResponse::StopOrder(response) => (
                        TbankBrokerOrderRoute::StopOrder,
                        response.stop_order_id.as_str(),
                        "stop_order_id",
                    ),
                };
                if broker_order_id.is_empty() {
                    let error = TbankAdapterError::SubmitOutcomeUnknown(format!(
                        "submit response is missing {identity_name}"
                    ));
                    self.mark_pending_submit_stage(
                        order.client_order_id.as_str(),
                        TbankPendingSubmitStage::Unknown,
                        Some(current_unix_nanos()),
                    );
                    return Err(TbankCommandError::rpc_started(error));
                }
                self.mark_pending_submit_stage(
                    order.client_order_id.as_str(),
                    pending_stage_after_submit_response(&response),
                    None,
                );
                self.record_broker_order_mapping_and_notify_cancel(
                    route,
                    order.client_order_id.as_str(),
                    broker_order_id,
                );
                Ok(response)
            }
            Err(error) => {
                if !preserve_prior_outcome
                    && matches!(
                        classify_command_failure(&error),
                        CommandFailure::NotSent(_) | CommandFailure::VenueRejected(_)
                    )
                {
                    self.remove_unresolved_broker_order_route(order.client_order_id.as_str());
                    self.mark_pending_submit_stage(
                        order.client_order_id.as_str(),
                        TbankPendingSubmitStage::Rejected,
                        None,
                    );
                }
                Err(error)
            }
        }
    }

    fn cancel_dispatch_marker(
        &self,
        broker_order_id: &str,
    ) -> crate::grpc::limited_channel::TbankDispatchMarker {
        let client_order_id = {
            let index = self
                .broker_order_index
                .lock()
                .expect("broker_order_index lock");
            index
                .client_order_id_for_request_id(broker_order_id)
                .or_else(|| index.client_order_id_for_venue_order_id(broker_order_id))
        };
        client_order_id
            .map(crate::grpc::limited_channel::TbankDispatchMarker::for_order)
            .unwrap_or_default()
    }

    fn cancel_command_error(
        marker: &crate::grpc::limited_channel::TbankDispatchMarker,
        status: tonic::Status,
    ) -> TbankCommandError {
        let error = TbankAdapterError::from(status);
        if marker.started() {
            TbankCommandError::rpc_started(error)
        } else {
            TbankCommandError::before_rpc(error)
        }
    }

    /// Cancels a regular T-Bank order.
    pub async fn cancel_order(
        &mut self,
        order_id: &str,
    ) -> std::result::Result<CancelOrderResponse, TbankCommandError> {
        let account_id = self
            .config
            .resolve_account_id()
            .map_err(TbankCommandError::before_rpc)?;
        let request = CancelOrderRequest {
            account_id,
            order_id: order_id.to_string(),
            order_id_type: Some(self.regular_order_id_type(order_id) as i32),
        };
        let marker = self.cancel_dispatch_marker(order_id);
        let request = crate::grpc::request::with_dispatch_marker(
            request,
            self.rpc_request_timeout()
                .map_err(TbankCommandError::before_rpc)?,
            marker.clone(),
        );

        if self.config.environment.is_live() {
            let clients = self.clients_mut().map_err(TbankCommandError::before_rpc)?;
            Ok(clients
                .orders
                .cancel_order(request)
                .await
                .map_err(|status| Self::cancel_command_error(&marker, status))?
                .into_inner())
        } else {
            let clients = self.clients_mut().map_err(TbankCommandError::before_rpc)?;
            Ok(clients
                .sandbox
                .cancel_sandbox_order(request)
                .await
                .map_err(|status| Self::cancel_command_error(&marker, status))?
                .into_inner())
        }
    }

    /// Cancels a T-Bank stop order.
    pub async fn cancel_stop_order(
        &mut self,
        stop_order_id: &str,
    ) -> std::result::Result<CancelStopOrderResponse, TbankCommandError> {
        let account_id = self
            .config
            .resolve_account_id()
            .map_err(TbankCommandError::before_rpc)?;
        let request = CancelStopOrderRequest {
            account_id,
            stop_order_id: stop_order_id.to_string(),
        };
        let marker = self.cancel_dispatch_marker(stop_order_id);
        let request = crate::grpc::request::with_dispatch_marker(
            request,
            self.rpc_request_timeout()
                .map_err(TbankCommandError::before_rpc)?,
            marker.clone(),
        );

        if self.config.environment.is_live() {
            let clients = self.clients_mut().map_err(TbankCommandError::before_rpc)?;
            Ok(clients
                .stop_orders
                .cancel_stop_order(request)
                .await
                .map_err(|status| Self::cancel_command_error(&marker, status))?
                .into_inner())
        } else {
            let clients = self.clients_mut().map_err(TbankCommandError::before_rpc)?;
            Ok(clients
                .sandbox
                .cancel_sandbox_stop_order(request)
                .await
                .map_err(|status| Self::cancel_command_error(&marker, status))?
                .into_inner())
        }
    }

    async fn cancel_resolved_broker_order_admitted(
        &mut self,
        identity: TbankBrokerOrderIdentity,
    ) -> std::result::Result<(), TbankCommandError> {
        let was_unresolved = self
            .unresolved_cancellations
            .lock()
            .expect("unresolved_cancellations lock")
            .contains(&identity);
        self.unresolved_cancellations
            .lock()
            .expect("unresolved_cancellations lock")
            .insert(identity.clone());
        let result = self
            .cancel_resolved_broker_order_unchecked(identity.clone())
            .await;
        match &result {
            Ok(()) => {
                self.unresolved_cancellations
                    .lock()
                    .expect("unresolved_cancellations lock")
                    .remove(&identity);
            }
            Err(error)
                if matches!(
                    classify_command_failure(error),
                    CommandFailure::Ambiguous(_)
                ) =>
            {
                self.unresolved_cancellations
                    .lock()
                    .expect("unresolved_cancellations lock")
                    .insert(identity.clone());
            }
            Err(_) => {
                if !was_unresolved {
                    self.unresolved_cancellations
                        .lock()
                        .expect("unresolved_cancellations lock")
                        .remove(&identity);
                }
            }
        }
        if was_unresolved
            && result.as_ref().is_err_and(|error| {
                !matches!(
                    classify_command_failure(error),
                    CommandFailure::Ambiguous(_)
                )
            })
        {
            return match self
                .reconcile_cancel_after_terminal_response(&identity)
                .await
            {
                Ok(true) => Ok(()),
                Ok(false) => result,
                Err(error) => Err(TbankCommandError::rpc_started(error)),
            };
        }
        result
    }

    async fn cancel_resolved_broker_order_unchecked(
        &mut self,
        identity: TbankBrokerOrderIdentity,
    ) -> std::result::Result<(), TbankCommandError> {
        let mut broker_order_id = identity.broker_order_id;
        match identity.route {
            TbankBrokerOrderRoute::RegularOrder => {
                let (request_client_id, confirmed, route_known) = {
                    let index = self
                        .broker_order_index
                        .lock()
                        .expect("broker_order_index lock");
                    let client_id = index.client_order_id_for_request_id(&broker_order_id);
                    let confirmed = client_id
                        .as_deref()
                        .and_then(|id| index.identity_for(Some(id), None));
                    let route_known = client_id
                        .as_deref()
                        .is_none_or(|id| index.route_for_client_order_id(id).is_some());
                    (client_id, confirmed, route_known)
                };
                if !route_known {
                    return Err(TbankCommandError::before_rpc(
                        TbankAdapterError::BrokerOrderIdentityUnresolved(
                            "the cancel target submission was rejected before exchange acceptance"
                                .into(),
                        ),
                    ));
                }
                if let Some(confirmed) = confirmed {
                    broker_order_id = confirmed.broker_order_id;
                }
                if let Err(error) =
                    TbankExecutionRuntime::cancel_order(self, &broker_order_id).await
                {
                    let pending_request = request_client_id.as_deref().is_some_and(|id| {
                        self.pending_submits
                            .lock()
                            .expect("pending_submits lock")
                            .get(id)
                            .is_none_or(|p| p.stage.blocks_lifecycle_reset())
                    });
                    if pending_request && error.error.is_order_absent() {
                        return Err(TbankCommandError::rpc_started(TbankAdapterError::SubmitOutcomeUnknown(
                            "cancel target is not indexed yet; retaining the request UUID cancellation intent".into())));
                    }
                    return Err(error);
                }
            }
            TbankBrokerOrderRoute::StopOrder => {
                TbankExecutionRuntime::cancel_stop_order(self, &broker_order_id).await?;
            }
        }
        Ok(())
    }

    /// Cancels open regular and stop orders for the requested instrument and optional side.
    async fn cancel_all_orders_admitted(
        &mut self,
        instrument_id: InstrumentId,
        order_side: Option<OrderSide>,
    ) -> Result<usize> {
        let instrument_id = instrument_id.to_string();
        let (scope, known_instruments) = {
            let instruments = self.instruments.lock().expect("instruments lock");
            let scope = instruments
                .get(&instrument_id)
                .cloned()
                .filter(|metadata| metadata.instrument_id == instrument_id)
                .ok_or_else(|| TbankAdapterError::InstrumentNotFound(instrument_id.clone()))?;
            (scope, instruments.values().cloned().collect::<Vec<_>>())
        };
        if !Self::has_broker_instrument_identity(&scope) {
            return Err(TbankAdapterError::InstrumentNotFound(instrument_id));
        }
        let orders = self.query_open_orders().await?;
        let stops = self.query_stop_orders().await?;
        let mut identities = Vec::new();
        for order in orders.orders {
            if Self::order_matches_cancel_scope(&scope, &known_instruments, order_side, &order)? {
                identities.push(TbankBrokerOrderIdentity {
                    route: TbankBrokerOrderRoute::RegularOrder,
                    broker_order_id: order.order_id,
                });
            }
        }
        for stop in stops.stop_orders {
            if Self::stop_order_matches_cancel_scope(&scope, &known_instruments, order_side, &stop)?
            {
                identities.push(TbankBrokerOrderIdentity {
                    route: TbankBrokerOrderRoute::StopOrder,
                    broker_order_id: stop.stop_order_id,
                });
            }
        }
        let mut cancelled = 0;
        let mut first_error: Option<TbankAdapterError> = None;
        for identity in identities {
            match self
                .cancel_resolved_broker_order_admitted(identity.clone())
                .await
            {
                Ok(()) => cancelled += 1,
                Err(error)
                    if matches!(
                        classify_command_failure(&error),
                        CommandFailure::Ambiguous(_)
                    ) =>
                {
                    match self.recover_ambiguous_cancel(identity.clone()).await {
                        Ok(TbankCancelRecoveryOutcome::Canceled) => cancelled += 1,
                        Ok(TbankCancelRecoveryOutcome::Active) => {
                            if first_error.is_none() {
                                first_error = Some(TbankAdapterError::ConfigError(
                                    "T-Bank cancel reconciliation confirmed the order remains active"
                                        .to_string(),
                                ));
                            }
                        }
                        Err(recovery_error) if first_error.is_none() => {
                            first_error = Some(recovery_error);
                        }
                        Err(_) => {}
                    }
                }
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error.error);
                    }
                }
            }
        }
        first_error.map_or(Ok(cancelled), Err)
    }

    fn has_broker_instrument_identity(metadata: &TbankInstrumentMetadata) -> bool {
        !metadata.instrument_uid.is_empty()
            || !metadata.figi.is_empty()
            || (!metadata.ticker.is_empty() && !metadata.class_code.is_empty())
    }

    fn broker_instrument_matches_scope(
        scope: &TbankInstrumentMetadata,
        known_instruments: &[TbankInstrumentMetadata],
        instrument_uid: &str,
        figi: &str,
        ticker: &str,
        class_code: &str,
    ) -> Result<bool> {
        if instrument_uid.is_empty() && figi.is_empty() {
            if ticker.is_empty() || class_code.is_empty() {
                return Ok(false);
            }
            if !scope.ticker.eq_ignore_ascii_case(ticker)
                || !scope.class_code.eq_ignore_ascii_case(class_code)
            {
                return Ok(false);
            }
            let mut matches = known_instruments.iter().filter(|metadata| {
                metadata.ticker.eq_ignore_ascii_case(ticker)
                    && metadata.class_code.eq_ignore_ascii_case(class_code)
            });
            let Some(metadata) = matches.next() else {
                return Err(invalid_instrument_identity_error(
                    "",
                    "",
                    ticker,
                    class_code,
                    "cancel-all could not resolve ticker/class to a known instrument",
                ));
            };
            if matches.next().is_some() {
                return Err(invalid_instrument_identity_error(
                    "",
                    "",
                    ticker,
                    class_code,
                    "cancel-all ticker/class identity is ambiguous",
                ));
            }
            return Ok(metadata.instrument_id == scope.instrument_id);
        }
        let strong_identity_matches = (!scope.instrument_uid.is_empty()
            && scope.instrument_uid == instrument_uid)
            || (!scope.figi.is_empty() && scope.figi == figi);
        if !strong_identity_matches {
            return Ok(false);
        }
        if !metadata_matches_event_identity(scope, instrument_uid, figi, ticker, class_code) {
            return Err(invalid_instrument_identity_error(
                instrument_uid,
                figi,
                ticker,
                class_code,
                "cancel-all broker identity components contradict the requested instrument",
            ));
        }
        Ok(true)
    }

    fn order_matches_cancel_scope(
        scope: &TbankInstrumentMetadata,
        known_instruments: &[TbankInstrumentMetadata],
        order_side: Option<OrderSide>,
        order: &OrderState,
    ) -> Result<bool> {
        if order_side.is_some_and(|side| nautilus_order_side(order.direction) != Some(side)) {
            return Ok(false);
        }
        Self::broker_instrument_matches_scope(
            scope,
            known_instruments,
            &order.instrument_uid,
            &order.figi,
            &order.ticker,
            &order.class_code,
        )
    }

    fn stop_order_matches_cancel_scope(
        scope: &TbankInstrumentMetadata,
        known_instruments: &[TbankInstrumentMetadata],
        order_side: Option<OrderSide>,
        stop: &StopOrder,
    ) -> Result<bool> {
        if order_side.is_some_and(|side| nautilus_stop_order_side(stop.direction) != Some(side)) {
            return Ok(false);
        }
        Self::broker_instrument_matches_scope(
            scope,
            known_instruments,
            &stop.instrument_uid,
            &stop.figi,
            &stop.ticker,
            &stop.class_code,
        )
    }

    async fn query_order_with_id_type(
        &mut self,
        order_id: &str,
        order_id_type: OrderIdType,
    ) -> Result<OrderState> {
        let request = GetOrderStateRequest {
            account_id: self.config.resolve_account_id()?,
            order_id: order_id.to_string(),
            price_type: PriceType::Currency as i32,
            order_id_type: Some(order_id_type as i32),
            order_date: None,
        };
        let request = with_timeout(request, self.rpc_request_timeout()?);
        let rpc = if self.config.environment.is_live() {
            "OrdersService.GetOrderState"
        } else {
            "SandboxService.GetSandboxOrderState"
        };

        let response = if self.config.environment.is_live() {
            self.clients_mut()?
                .orders
                .get_order_state(request)
                .await
                .map(|response| response.into_inner())
        } else {
            self.clients_mut()?
                .sandbox
                .get_sandbox_order_state(request)
                .await
                .map(|response| response.into_inner())
        };
        match response {
            Ok(response) => Ok(response),
            Err(error) => {
                let error = TbankAdapterError::from(error);
                log_tbank_rpc_failure(rpc, &error);
                Err(error)
            }
        }
    }

    fn regular_order_id_type(&self, order_id: &str) -> OrderIdType {
        let index = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock");
        if index.is_known_regular_order_request_id(order_id) {
            OrderIdType::Request
        } else {
            OrderIdType::Exchange
        }
    }

    /// Queries a regular order by a known exchange identity or pending request UUID.
    pub async fn query_order(&mut self, order_id: &str) -> Result<OrderState> {
        self.query_order_with_id_type(order_id, self.regular_order_id_type(order_id))
            .await
    }

    /// Queries a regular order by its broker request ID.
    pub async fn query_order_by_request_id(
        &mut self,
        order_request_id: &str,
    ) -> Result<OrderState> {
        self.query_order_with_id_type(order_request_id, OrderIdType::Request)
            .await
    }

    /// Queries the order owning an OperationsService operation ID.
    ///
    /// T-Bank documents the operation ID as a direct `GetOrderState.order_id` lookup key. It is
    /// neither an exchange order ID nor the client's idempotency key, so keep the ID type
    /// unspecified instead of routing it through either namespace.
    pub async fn query_order_by_operation_id(&mut self, operation_id: &str) -> Result<OrderState> {
        self.query_order_with_id_type(operation_id, OrderIdType::Unspecified)
            .await
    }

    /// Queries all open regular orders for the configured account.
    pub async fn query_open_orders(&mut self) -> Result<GetOrdersResponse> {
        self.query_orders(false).await
    }

    /// Queries regular orders for the configured account.
    pub async fn query_orders(&mut self, include_terminal: bool) -> Result<GetOrdersResponse> {
        if include_terminal {
            let (from, _) = current_utc_day_bounds();
            self.query_orders_since(i128::from(from.seconds) * 1_000_000_000)
                .await
        } else {
            self.query_orders_with_filters(None).await
        }
    }

    async fn query_orders_since(&mut self, from_unix_nanos: i128) -> Result<GetOrdersResponse> {
        let (today, _) = current_utc_day_bounds();
        let today_unix_nanos = i128::from(today.seconds) * 1_000_000_000;
        if from_unix_nanos < today_unix_nanos {
            return Err(TbankAdapterError::ConfigError(
                "T-Bank order identity recovery starts before the broker's current-day order-history window; refusing incomplete recovery"
                    .to_string(),
            ));
        }
        let to_unix_nanos = i128::from(current_unix_nanos().as_u64());
        let mut windows = VecDeque::from(order_filter_windows(from_unix_nanos, to_unix_nanos)?);
        let mut orders = Vec::new();
        let mut order_index = HashMap::<String, usize>::new();
        while let Some(filters) = windows.pop_front() {
            let response = self
                .query_orders_with_filters(Some(filters.clone()))
                .await?;
            if response.orders.len() >= 100 {
                let from = filters.from.as_ref().ok_or_else(|| {
                    TbankAdapterError::ConfigError(
                        "T-Bank saturated order-history window has no lower bound".to_string(),
                    )
                })?;
                let to = filters.to.as_ref().ok_or_else(|| {
                    TbankAdapterError::ConfigError(
                        "T-Bank saturated order-history window has no upper bound".to_string(),
                    )
                })?;
                let from_unix_nanos = i128::from(
                    timestamp_to_unix_nanos(from)
                        .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?
                        .as_u64(),
                );
                let to_unix_nanos = i128::from(
                    timestamp_to_unix_nanos(to)
                        .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?
                        .as_u64(),
                );
                if to_unix_nanos.saturating_sub(from_unix_nanos) <= 1 {
                    return Err(TbankAdapterError::ConfigError(
                        "T-Bank returned 100 orders in the minimum temporal window; complete order history cannot be recovered"
                            .to_string(),
                    ));
                }
                let midpoint = from_unix_nanos + (to_unix_nanos - from_unix_nanos) / 2;
                let left = get_orders_request::GetOrdersRequestFilters {
                    from: Some(unix_nanos_to_timestamp(from_unix_nanos)?),
                    to: Some(unix_nanos_to_timestamp(midpoint)?),
                    execution_status: filters.execution_status.clone(),
                };
                let right = get_orders_request::GetOrdersRequestFilters {
                    from: Some(unix_nanos_to_timestamp(midpoint)?),
                    to: Some(unix_nanos_to_timestamp(to_unix_nanos)?),
                    execution_status: filters.execution_status,
                };
                windows.push_front(right);
                windows.push_front(left);
                continue;
            }
            for order in response.orders {
                if let Some(index) = order_index.get(order.order_id.as_str()).copied() {
                    orders[index] = order;
                } else {
                    order_index.insert(order.order_id.clone(), orders.len());
                    orders.push(order);
                }
            }
        }
        Ok(GetOrdersResponse { orders })
    }

    async fn query_orders_with_filters(
        &mut self,
        advanced_filters: Option<get_orders_request::GetOrdersRequestFilters>,
    ) -> Result<GetOrdersResponse> {
        let request = GetOrdersRequest {
            account_id: self.config.resolve_account_id()?,
            advanced_filters,
        };
        let request = with_timeout(request, self.rpc_request_timeout()?);

        if self.config.environment.is_live() {
            Ok(self
                .clients_mut()?
                .orders
                .get_orders(request)
                .await
                .map_err(TbankAdapterError::from)?
                .into_inner())
        } else {
            Ok(self
                .clients_mut()?
                .sandbox
                .get_sandbox_orders(request)
                .await
                .map_err(TbankAdapterError::from)?
                .into_inner())
        }
    }

    /// Queries active stop orders for the configured account.
    pub async fn query_stop_orders(&mut self) -> Result<GetStopOrdersResponse> {
        self.query_stop_orders_by_status(StopOrderStatusOption::StopOrderStatusActive, None)
            .await
    }

    /// Queries stop orders needed for lifecycle reconciliation.
    pub async fn query_stop_orders_for_reconciliation(
        &mut self,
        from_unix_nanos: Option<i128>,
    ) -> Result<GetStopOrdersResponse> {
        let Some(from_unix_nanos) = from_unix_nanos else {
            return self
                .query_stop_orders_by_status(StopOrderStatusOption::StopOrderStatusAll, None)
                .await;
        };
        let active = self.query_stop_orders().await?;
        let terminal = self
            .query_stop_orders_by_status(
                StopOrderStatusOption::StopOrderStatusAll,
                Some((
                    unix_nanos_to_timestamp(from_unix_nanos)?,
                    unix_nanos_to_timestamp(i128::from(current_unix_nanos().as_u64()))?,
                )),
            )
            .await?;
        Ok(merge_stop_order_snapshots(active, terminal))
    }

    async fn append_missing_activated_stop_children(
        &mut self,
        order_states: &mut Vec<OrderState>,
        stops: &[StopOrder],
    ) -> Result<()> {
        let mut known_order_ids = order_states
            .iter()
            .map(|state| state.order_id.clone())
            .collect::<HashSet<_>>();
        let mut children = Vec::new();
        for stop in stops {
            if StopOrderStatusOption::try_from(stop.status).ok()
                != Some(StopOrderStatusOption::StopOrderStatusExecuted)
            {
                continue;
            }
            let Some(exchange_order_id) = stop
                .exchange_order_id
                .as_deref()
                .filter(|order_id| !order_id.is_empty())
            else {
                continue;
            };
            if known_order_ids.contains(exchange_order_id) {
                continue;
            }
            match self.query_order(exchange_order_id).await {
                Ok(state) => {
                    known_order_ids.insert(state.order_id.clone());
                    children.push(state);
                }
                Err(error) if error.is_order_absent() => tracing::debug!(
                    %error,
                    "activated T-Bank stop child was absent from GetOrderState"
                ),
                Err(error) => return Err(error),
            }
        }
        order_states.extend(children);
        Ok(())
    }

    async fn query_stop_orders_by_status(
        &mut self,
        status: StopOrderStatusOption,
        range: Option<(prost_types::Timestamp, prost_types::Timestamp)>,
    ) -> Result<GetStopOrdersResponse> {
        if let Some((from, to)) = range {
            let from = crate::common::time::timestamp_to_unix_nanos(&from)?;
            let to = crate::common::time::timestamp_to_unix_nanos(&to)?;
            return self.query_stop_orders_range(status, from, to).await;
        }
        match self.query_stop_orders_request(status, None, None).await {
            Ok(response) => Ok(response),
            Err(TbankAdapterError::StopOrdersResponseLimitExceeded(_)) => {
                let to = i128::from(current_unix_nanos().as_u64());
                let from = to.saturating_sub(STOP_ORDER_UNBOUNDED_FALLBACK_LOOKBACK_NANOS);
                tracing::warn!(
                    lookback_days = 30,
                    "T-Bank stop-order history exceeded the unbounded response limit; retrying in bounded windows"
                );
                self.query_stop_orders_range(status, from, to).await
            }
            Err(error) => Err(error),
        }
    }

    async fn query_stop_orders_range(
        &mut self,
        status: StopOrderStatusOption,
        from_unix_nanos: i128,
        to_unix_nanos: i128,
    ) -> Result<GetStopOrdersResponse> {
        if from_unix_nanos >= to_unix_nanos {
            return Ok(GetStopOrdersResponse::default());
        }
        let mut merged = GetStopOrdersResponse::default();
        let mut windows = VecDeque::new();
        let mut cursor = from_unix_nanos;
        while cursor < to_unix_nanos {
            let end = cursor
                .saturating_add(STOP_ORDER_QUERY_WINDOW_NANOS)
                .min(to_unix_nanos);
            windows.push_back((cursor, end));
            cursor = end;
        }
        while let Some((window_from, window_to)) = windows.pop_front() {
            match self
                .query_stop_orders_request(
                    status,
                    Some(unix_nanos_to_timestamp(window_from)?),
                    Some(unix_nanos_to_timestamp(window_to)?),
                )
                .await
            {
                Ok(response) => merged = merge_stop_order_snapshots(merged, response),
                Err(TbankAdapterError::StopOrdersResponseLimitExceeded(_))
                    if window_to.saturating_sub(window_from)
                        > STOP_ORDER_QUERY_SPLIT_FLOOR_NANOS =>
                {
                    let midpoint =
                        window_from.saturating_add(window_to.saturating_sub(window_from) / 2);
                    windows.push_front((midpoint, window_to));
                    windows.push_front((window_from, midpoint));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(merged)
    }

    async fn query_stop_orders_request(
        &mut self,
        status: StopOrderStatusOption,
        from: Option<prost_types::Timestamp>,
        to: Option<prost_types::Timestamp>,
    ) -> Result<GetStopOrdersResponse> {
        let request = GetStopOrdersRequest {
            account_id: self.config.resolve_account_id()?,
            status: status as i32,
            from,
            to,
        };
        let request = with_timeout(request, self.rpc_request_timeout()?);
        let rpc = if self.config.environment.is_live() {
            "StopOrdersService.GetStopOrders"
        } else {
            "SandboxService.GetSandboxStopOrders"
        };

        let response = if self.config.environment.is_live() {
            self.clients_mut()?
                .stop_orders
                .get_stop_orders(request)
                .await
                .map(|response| response.into_inner())
        } else {
            self.clients_mut()?
                .sandbox
                .get_sandbox_stop_orders(request)
                .await
                .map(|response| response.into_inner())
        };
        match response {
            Ok(response) => Ok(response),
            Err(error) => {
                let error = TbankAdapterError::from(error);
                log_tbank_rpc_failure(rpc, &error);
                Err(error)
            }
        }
    }

    /// Queries the portfolio for the configured account.
    pub async fn query_portfolio(&mut self) -> Result<PortfolioResponse> {
        let request = PortfolioRequest {
            account_id: self.config.resolve_account_id()?,
            currency: None,
        };
        let request = with_timeout(request, self.rpc_request_timeout()?);
        let rpc = if self.config.environment.is_live() {
            "OperationsService.GetPortfolio"
        } else {
            "SandboxService.GetSandboxPortfolio"
        };

        let response = if self.config.environment.is_live() {
            self.clients_mut()?
                .operations
                .get_portfolio(request)
                .await
                .map(|response| response.into_inner())
        } else {
            self.clients_mut()?
                .sandbox
                .get_sandbox_portfolio(request)
                .await
                .map(|response| response.into_inner())
        };
        match response {
            Ok(response) => Ok(response),
            Err(error) => {
                let error = TbankAdapterError::from(error);
                log_tbank_rpc_failure(rpc, &error);
                Err(error)
            }
        }
    }

    /// Queries positions for the configured account.
    pub async fn query_positions(&mut self) -> Result<PositionsResponse> {
        let request = PositionsRequest {
            account_id: self.config.resolve_account_id()?,
        };
        let request = with_timeout(request, self.rpc_request_timeout()?);

        if self.config.environment.is_live() {
            Ok(self
                .clients_mut()?
                .operations
                .get_positions(request)
                .await
                .map_err(TbankAdapterError::from)?
                .into_inner())
        } else {
            Ok(self
                .clients_mut()?
                .sandbox
                .get_sandbox_positions(request)
                .await
                .map_err(TbankAdapterError::from)?
                .into_inner())
        }
    }

    /// Queries executed operations and fills for the configured account.
    pub async fn query_fills(
        &mut self,
        instrument_uid: Option<String>,
        from_unix_nanos: Option<i128>,
        to_unix_nanos: Option<i128>,
    ) -> Result<GetOperationsByCursorResponse> {
        let mut request = GetOperationsByCursorRequest {
            account_id: self.config.resolve_account_id()?,
            instrument_id: instrument_uid,
            from: from_unix_nanos.map(unix_nanos_to_timestamp).transpose()?,
            to: to_unix_nanos.map(unix_nanos_to_timestamp).transpose()?,
            cursor: None,
            limit: Some(1000),
            operation_types: Vec::new(),
            state: Some(OperationState::Executed as i32),
            without_commissions: Some(false),
            without_trades: Some(false),
            without_overnights: Some(false),
        };

        let request_timeout = self.config.request_timeout;
        let mut response = GetOperationsByCursorResponse::default();
        loop {
            let mut page = if self.config.environment.is_live() {
                self.clients_mut()?
                    .operations
                    .get_operations_by_cursor(with_timeout(request.clone(), request_timeout))
                    .await
                    .map_err(TbankAdapterError::from)?
                    .into_inner()
            } else {
                self.clients_mut()?
                    .sandbox
                    .get_sandbox_operations_by_cursor(with_timeout(
                        request.clone(),
                        request_timeout,
                    ))
                    .await
                    .map_err(TbankAdapterError::from)?
                    .into_inner()
            };

            let has_next = page.has_next && !page.next_cursor.is_empty();
            let next_cursor = page.next_cursor.clone();
            response.items.append(&mut page.items);

            if !has_next {
                response.has_next = false;
                response.next_cursor.clear();
                break;
            }

            response.has_next = true;
            response.next_cursor = next_cursor.clone();
            request.cursor = Some(next_cursor);
        }

        Ok(response)
    }

    /// Reconciles an order submission by its broker request ID.
    ///
    /// `Ok(None)` means this lookup did not find the request id. For an ambiguous submit this is
    /// only one observation: submit recovery requires repeated misses over a minimum horizon before
    /// it settles the lifecycle as definitively absent. Query failures remain errors so they are
    /// never treated as evidence of absence.
    pub async fn reconcile_order_by_request_id(
        &mut self,
        order_request_id: &str,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<TbankOrderReconciliationReports>> {
        let state = match self.query_order_by_request_id(order_request_id).await {
            Ok(state) => state,
            Err(error) if error.is_order_absent() => {
                tracing::debug!(
                    %order_request_id,
                    "T-Bank has no order for this request id"
                );
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let account_id = self.account_id();
        let report = self
            .order_status_report_from_state_with_lots(account_id, state.clone(), ts_init)
            .await?;
        let fills = self.reconciled_fill_reports_from_state(&state, &report, ts_init)?;
        self.mark_pending_submit_report(&report);
        Ok(Some(TbankOrderReconciliationReports {
            order_report: report,
            fill_reports: fills,
        }))
    }

    /// Performs one bounded reconciliation step for a submit whose broker response was lost.
    ///
    /// Never emits an execution event and never re-sends the order: the submit outcome is resolved
    /// only from broker state, or reported as unresolved for the caller to record.
    pub async fn step_submit_outcome_recovery(
        &mut self,
        order: &TbankSubmitOrder,
        metadata: &TbankInstrumentMetadata,
        ts_init: UnixNanos,
        deadline: tokio::time::Instant,
    ) -> TbankSubmitRecoveryStep {
        let previous_deadline = self.recovery_rpc_deadline.replace(deadline);
        let outcome = tokio::time::timeout_at(
            deadline,
            self.step_submit_outcome_recovery_inner(order, metadata, ts_init, deadline),
        )
        .await;
        self.recovery_rpc_deadline = previous_deadline;
        match outcome {
            Ok(step) => step,
            Err(_) => {
                tracing::warn!(
                    client_order_id = %order.client_order_id,
                    "T-Bank submit reconciliation reached its deadline"
                );
                TbankSubmitRecoveryStep::Inconclusive
            }
        }
    }

    async fn step_submit_outcome_recovery_inner(
        &mut self,
        order: &TbankSubmitOrder,
        metadata: &TbankInstrumentMetadata,
        ts_init: UnixNanos,
        deadline: tokio::time::Instant,
    ) -> TbankSubmitRecoveryStep {
        let service = order.service(self.config.environment);
        match broker_order_route_for_submit(order, service) {
            TbankBrokerOrderRoute::RegularOrder => {
                let lookup_deadline =
                    submit_outcome_recovery_lookup_deadline(deadline, tokio::time::Instant::now());
                let previous_deadline = self.recovery_rpc_deadline.replace(lookup_deadline);
                let lookup = tokio::time::timeout_at(
                    lookup_deadline,
                    self.reconcile_order_by_request_id(order.broker_request_id.as_str(), ts_init),
                )
                .await;
                self.recovery_rpc_deadline = previous_deadline;
                match lookup {
                    Err(_) => {
                        tracing::warn!(
                            client_order_id = %order.client_order_id,
                            "T-Bank submit order-state lookup reached its per-attempt timeout"
                        );
                        TbankSubmitRecoveryStep::Inconclusive
                    }
                    Ok(Ok(Some(reconciled))) => {
                        TbankSubmitRecoveryStep::Resolved(Box::new(reconciled))
                    }
                    Ok(Ok(None)) => TbankSubmitRecoveryStep::NotFound,
                    Ok(Err(error)) => {
                        tracing::warn!(
                            %error,
                            client_order_id = %order.client_order_id,
                            "T-Bank submit reconciliation query failed"
                        );
                        TbankSubmitRecoveryStep::Inconclusive
                    }
                }
            }
            TbankBrokerOrderRoute::StopOrder => {
                match self
                    .reconcile_stop_order_submit_outcome(order, metadata, ts_init)
                    .await
                {
                    Ok(Some(reconciled)) => TbankSubmitRecoveryStep::Resolved(Box::new(reconciled)),
                    // GetStopOrders omits the request id and the query window is bounded, so
                    // absence from that snapshot is not authoritative for a stop submit.
                    Ok(None) => TbankSubmitRecoveryStep::Inconclusive,
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            client_order_id = %order.client_order_id,
                            "T-Bank stop-order submit reconciliation failed"
                        );
                        TbankSubmitRecoveryStep::Inconclusive
                    }
                }
            }
        }
    }

    async fn reconcile_stop_order_submit_outcome(
        &mut self,
        order: &TbankSubmitOrder,
        metadata: &TbankInstrumentMetadata,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<TbankOrderReconciliationReports>> {
        let Some(submitted_ts) = self.pending_submit_timestamp(order.client_order_id.as_str())
        else {
            return Err(anyhow::anyhow!(
                "T-Bank stop-order submit has no pending timestamp for bounded reconciliation"
            ));
        };
        let query_from = stop_order_submit_reconciliation_from(submitted_ts);
        // GetStopOrders omits order_request_id. Query only active orders and terminal orders from
        // the bounded submit window, then accept exactly one full wire-shape match. Ambiguity must
        // remain outcome-unknown.
        let stop_orders = self
            .query_stop_orders_for_reconciliation(Some(query_from))
            .await?
            .stop_orders;
        let candidates = {
            let broker_order_index = self
                .broker_order_index
                .lock()
                .expect("broker_order_index lock");
            stop_orders
                .into_iter()
                .filter(|stop| {
                    broker_order_index
                        .identity_for(None, Some(stop.stop_order_id.as_str()))
                        .is_none()
                })
                .filter(|stop| stop_order_is_after_submit(stop, submitted_ts, query_from))
                .filter(|stop| stop_order_matches_submit(order, metadata, stop))
                .collect::<Vec<_>>()
        };
        let [stop] = candidates.as_slice() else {
            if candidates.len() > 1 {
                tracing::warn!(
                    client_order_id = %order.client_order_id,
                    candidates = candidates.len(),
                    "T-Bank stop-order submit reconciliation found ambiguous broker candidates"
                );
            }
            return Ok(None);
        };
        let report = self
            .stop_order_status_report_for_stop(
                Some(ClientOrderId::from(order.client_order_id.as_str())),
                stop.clone(),
                ts_init,
            )
            .await?;
        Ok(report.map(|order_report| TbankOrderReconciliationReports {
            order_report,
            fill_reports: Vec::new(),
        }))
    }

    fn reconciled_fill_reports_from_state(
        &self,
        state: &OrderState,
        report: &OrderStatusReport,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Vec<FillReport>> {
        if state.lots_executed <= 0 {
            return Ok(Vec::new());
        }
        let order_id = if !state.order_id.is_empty() {
            state.order_id.as_str()
        } else {
            report.venue_order_id.as_str()
        };
        let trade_id =
            synthetic_fill_trade_id("reconciled", order_id, report.filled_qty.as_decimal());
        let cumulative_commission =
            commission_from_money_value(state.executed_commission.as_ref())?;
        match self.lifecycle_active.run_if_active(|| {
            let sender = self.current_data_event_sender();
            let Some(fill) = self.project_order_status_fill_report_and_publish(
                TbankOrderStatusFillProjection::new(
                    report,
                    order_id,
                    trade_id.as_str(),
                    ts_init,
                    Some(state.order_request_id.as_str()),
                    cumulative_commission,
                    TbankFillCommissionSource::OrderStateQuery,
                ),
                sender.as_ref(),
            )?
            else {
                return Ok(Vec::new());
            };
            Ok(self
                .finish_order_status_fill_report(fill)
                .into_iter()
                .collect())
        }) {
            Some(result) => result,
            None => Ok(Vec::new()),
        }
    }

    #[cfg(test)]
    fn project_order_status_fill_report(
        &self,
        projection: TbankOrderStatusFillProjection<'_>,
    ) -> anyhow::Result<Option<TbankFillReport>> {
        self.project_order_status_fill_report_with_publisher(projection, |_| Ok(()))
    }

    fn project_order_status_fill_report_and_publish(
        &self,
        projection: TbankOrderStatusFillProjection<'_>,
        sender: Option<&TbankDataEventSender>,
    ) -> anyhow::Result<Option<TbankFillReport>> {
        self.project_order_status_fill_report_with_publisher(projection, |fill| {
            fill.publish_provenance_best_effort(sender);
            Ok(())
        })
    }

    fn project_order_status_fill_report_with_publisher(
        &self,
        projection: TbankOrderStatusFillProjection<'_>,
        publish: impl FnOnce(&TbankFillReport) -> anyhow::Result<()>,
    ) -> anyhow::Result<Option<TbankFillReport>> {
        let TbankOrderStatusFillProjection {
            report,
            order_id,
            trade_id,
            ts_init,
            order_request_id,
            cumulative_commission,
            source,
        } = projection;
        let cumulative_quantity = report.filled_qty.as_decimal();
        if cumulative_quantity <= Decimal::ZERO {
            return Ok(None);
        }
        let Some(cumulative_avg_px) = report.avg_px else {
            tracing::warn!(
                order_id,
                order_request_id = order_request_id.unwrap_or(""),
                "skipping order-status fill report because T-Bank order state has no execution average price"
            );
            return Ok(None);
        };
        let Some(order_side) = report.order_side else {
            tracing::warn!(
                order_id,
                order_request_id = order_request_id.unwrap_or(""),
                "skipping order-status fill report because T-Bank order state has unknown direction"
            );
            return Ok(None);
        };
        let cumulative_notional = cumulative_avg_px * cumulative_quantity;
        let mut fill_report = None;
        project_cumulative_order_fill_with_publication(
            &self.fill_projection,
            order_id,
            trade_id,
            cumulative_quantity,
            cumulative_notional,
            cumulative_commission,
            |projected| {
                let Some(projected) = projected else {
                    return Ok(());
                };
                let report = FillReport::new(
                    report.account_id,
                    report.instrument_id,
                    report.venue_order_id,
                    projected.trade_id.as_deref().unwrap_or(trade_id).into(),
                    order_side,
                    projected.quantity,
                    projected.price,
                    fill_report_commission(projected.commission),
                    LiquiditySide::NoLiquiditySide,
                    report.client_order_id,
                    None,
                    report.ts_last,
                    ts_init,
                    Some(UUID4::new()),
                );
                let report =
                    canonicalize_managed_trade_fill_report(&self.broker_order_index, report);
                let fill = if projected.provenance_only {
                    TbankFillReport::commission_correction(report, projected.commission, source)
                } else {
                    TbankFillReport::new(report, projected.commission, source)
                };
                publish(&fill)?;
                fill_report = Some(fill);
                Ok(())
            },
        )?;
        Ok(fill_report)
    }

    #[cfg(test)]
    fn project_trade_fill_report(
        &self,
        report: TbankFillReport,
    ) -> anyhow::Result<Option<FillReport>> {
        let report = project_managed_trade_fill_report(
            &self.broker_order_index,
            &self.fill_projection,
            report,
            self.current_data_event_sender().as_ref(),
        )?;
        if let Some(report) = report.as_ref() {
            self.mark_pending_submit_fill_report(report);
        }
        Ok(report)
    }

    fn finish_order_status_fill_report(&self, fill: TbankFillReport) -> Option<FillReport> {
        if fill.provenance_only {
            return None;
        }
        let report = fill.report;
        self.mark_pending_submit_fill_report(&report);
        Some(report)
    }

    #[cfg(test)]
    fn publish_order_status_fill_report(&self, mut fill: TbankFillReport) -> Option<FillReport> {
        fill.report = canonicalize_managed_trade_fill_report(&self.broker_order_index, fill.report);
        let report = fill.report.clone();
        fill.publish_provenance_best_effort(self.current_data_event_sender().as_ref());
        if fill.provenance_only {
            return None;
        }
        self.mark_pending_submit_fill_report(&report);
        Some(report)
    }

    fn clients_mut(&mut self) -> Result<&mut TbankGrpcClients<TbankAuthInterceptor>> {
        self.clients.as_mut().ok_or_else(|| {
            TbankAdapterError::ConfigError("execution client is not connected".to_string())
        })
    }

    fn rpc_request_timeout(&self) -> Result<Duration> {
        let timeout = self
            .recovery_rpc_deadline
            .map(|deadline| {
                self.config
                    .request_timeout
                    .min(deadline.saturating_duration_since(tokio::time::Instant::now()))
            })
            .unwrap_or(self.config.request_timeout);
        if timeout.is_zero() {
            return Err(TbankAdapterError::GrpcStatus {
                code: tonic::Code::DeadlineExceeded,
                message: "submit outcome recovery deadline elapsed".to_string(),
            });
        }
        Ok(timeout)
    }

    fn detached_query_clone(&self) -> Self {
        Self {
            session: self.session.clone(),
            client_id: self.client_id,
            account_id: self.account_id,
            config: self.config.clone(),
            credential_source: self.credential_source.clone(),
            active_credentials: self.active_credentials.clone(),
            clients: self.clients.clone(),
            connected: self.connected.clone(),
            // Detached clones share the refreshable sender slot. Worker threads do not have
            // Nautilus' thread-local runner state, so snapshotting an Option here would make
            // late sender initialization or replacement invisible to already-running streams.
            data_event_sender: self.data_event_sender.clone(),
            instruments: self.instruments.clone(),
            futures_margin_refreshed_at: self.futures_margin_refreshed_at.clone(),
            futures_margin_inflight: self.futures_margin_inflight.clone(),
            futures_margin_generation: self.futures_margin_generation.clone(),
            futures_margin_generation_id: self.futures_margin_generation_id,
            broker_order_index: self.broker_order_index.clone(),
            fill_projection: self.fill_projection.clone(),
            order_status_projection: self.order_status_projection.clone(),
            position_projection: self.position_projection.clone(),
            pending_submits: self.pending_submits.clone(),
            recovery_rpc_deadline: None,
            unresolved_trade_fills: self.unresolved_trade_fills.clone(),
            unresolved_cancellations: self.unresolved_cancellations.clone(),
            pending_cancel_waiters: self.pending_cancel_waiters.clone(),
            report_requests: Arc::clone(&self.report_requests),
            lifecycle_active: self.lifecycle_active.clone(),
            emitter: self.emitter.clone(),
        }
    }

    fn spawn_execution_streams(
        &mut self,
        task_owner: &TbankExecutionTaskOwner,
    ) -> anyhow::Result<()> {
        self.refresh_data_event_sender();
        if !self.emitter.is_initialized() {
            tracing::debug!("Nautilus execution event sender not initialized; skipping streams");
            return Ok(());
        }
        let Some(clients) = self.clients.as_ref() else {
            return Ok(());
        };
        let session_spawner = task_owner
            .session_tasks
            .spawner()
            .map_err(anyhow::Error::new)?;
        let session_generation = task_owner.session_generation;
        let (order_request, trades_request, portfolio_request, positions_request) =
            execution_stream_requests(self.config.resolve_account_id()?);
        let reconnect_reconciler =
            TbankReconnectReconciler::new(self.detached_query_clone(), self.emitter.clone());

        let mut order_stream = clients.orders_stream.clone();
        let order_reconnect_policy = self.config.reconnect_policy.clone();
        let order_context = TbankOrderStreamContext {
            emitter: self.emitter.clone(),
            query_client: self.detached_query_clone(),
            lifecycle_active: self.lifecycle_active.clone(),
            pending_submits: self.pending_submits.clone(),
            unresolved_trade_fills: self.unresolved_trade_fills.clone(),
            unresolved_cancellations: self.unresolved_cancellations.clone(),
            broker_order_index: self.broker_order_index.clone(),
            fill_projection: self.fill_projection.clone(),
            order_status_projection: self.order_status_projection.clone(),
            instruments: self.instruments.clone(),
            reconnect_policy: self.config.reconnect_policy.clone(),
            activated_stop_reconciliations: Arc::new(Mutex::new(HashSet::new())),
            regular_order_reconciliations: Arc::new(Mutex::new(HashSet::new())),
            session_spawner: session_spawner.clone(),
            session_generation,
        };
        let trades_order_context = order_context.clone();
        let order_reconciler = reconnect_reconciler.clone();
        let order_last_observed_unix_nanos =
            Arc::new(AtomicU64::new(current_unix_nanos().as_u64()));
        let order_task = async move {
            let mut attempt = 0;
            let mut stream_generation = 0_u64;
            let mut recovery_from = None;
            loop {
                match order_stream.order_state_stream(order_request.clone()).await {
                    Ok(response) => {
                        stream_generation = stream_generation.saturating_add(1);
                        if recovery_from.is_none() {
                            attempt = 0;
                        }
                        let stream = response.into_inner();
                        let recovery_pending = Arc::new(AtomicBool::new(false));
                        if let Some(from_unix_nanos) = recovery_from {
                            let outcome = reconcile_after_stream_reopen(
                                &order_reconciler,
                                "order_state_stream",
                                from_unix_nanos,
                                &order_reconnect_policy,
                            )
                            .await;
                            if apply_reconnect_reconciliation_outcome(
                                &mut recovery_from,
                                from_unix_nanos,
                                outcome,
                            ) {
                                attempt = 0;
                                order_last_observed_unix_nanos
                                    .store(current_unix_nanos().as_u64(), Ordering::Release);
                            } else {
                                recovery_pending.store(true, Ordering::Release);
                            }
                        }
                        let publish = publish_order_state_stream(
                            stream,
                            order_context.clone(),
                            stream_generation,
                            recovery_pending.clone(),
                            order_last_observed_unix_nanos.clone(),
                        );
                        tokio::pin!(publish);
                        let stream_result = if let Some(from_unix_nanos) = recovery_from {
                            let reconciliation = reconcile_degraded_stream_until_complete(
                                &order_reconciler,
                                "order_state_stream_background",
                                from_unix_nanos,
                                &order_reconnect_policy,
                            );
                            tokio::pin!(reconciliation);
                            tokio::select! {
                                result = &mut publish => result,
                                () = &mut reconciliation => {
                                    recovery_from = None;
                                    attempt = 0;
                                    order_last_observed_unix_nanos
                                        .store(current_unix_nanos().as_u64(), Ordering::Release);
                                    recovery_pending.store(false, Ordering::Release);
                                    publish.await
                                }
                            }
                        } else {
                            publish.await
                        };
                        match stream_result {
                            Ok(()) => {
                                tracing::warn!("T-Bank order-state stream closed by server");
                            }
                            Err(error) => {
                                tracing::warn!(%error, "T-Bank order-state stream closed with error");
                            }
                        }
                        recovery_from.get_or_insert_with(|| {
                            reconnect_reconciliation_from(&order_last_observed_unix_nanos)
                        });
                    }
                    Err(error) => {
                        tracing::warn!(%error, "failed to open T-Bank order-state stream");
                    }
                }
                recovery_from.get_or_insert_with(|| {
                    reconnect_reconciliation_from(&order_last_observed_unix_nanos)
                });
                let delay = crate::grpc::retry::backoff_duration(&order_reconnect_policy, attempt);
                attempt = attempt.saturating_add(1);
                tracing::warn!(
                    delay_ms = delay.as_millis(),
                    "reopening T-Bank order-state stream after disconnect"
                );
                tokio::time::sleep(delay).await;
            }
        };
        spawn_session_task(
            &session_spawner,
            session_generation,
            "order_state_stream",
            false,
            order_task,
        )
        .map_err(anyhow::Error::new)?;

        let mut trades_stream = clients.orders_stream.clone();
        let trades_emitter = self.emitter.clone();
        let trades_instruments = self.instruments.clone();
        let trades_fill_projection = self.fill_projection.clone();
        let trades_broker_order_index = self.broker_order_index.clone();
        let trades_pending_submits = self.pending_submits.clone();
        let trades_unresolved_trade_fills = self.unresolved_trade_fills.clone();
        let trades_reconnect_policy = self.config.reconnect_policy.clone();
        let trades_reconciler = reconnect_reconciler.clone();
        let trades_last_observed_unix_nanos =
            Arc::new(AtomicU64::new(current_unix_nanos().as_u64()));
        let trades_task = async move {
            let mut attempt = 0;
            let mut recovery_from = None;
            loop {
                match trades_stream.trades_stream(trades_request.clone()).await {
                    Ok(response) => {
                        if recovery_from.is_none() {
                            attempt = 0;
                        }
                        let stream = response.into_inner();
                        if let Some(from_unix_nanos) = recovery_from {
                            let outcome = reconcile_after_stream_reopen(
                                &trades_reconciler,
                                "trades_stream",
                                from_unix_nanos,
                                &trades_reconnect_policy,
                            )
                            .await;
                            let completed = apply_reconnect_reconciliation_outcome(
                                &mut recovery_from,
                                from_unix_nanos,
                                outcome,
                            );
                            if completed {
                                attempt = 0;
                                trades_last_observed_unix_nanos
                                    .store(current_unix_nanos().as_u64(), Ordering::Release);
                            }
                        }
                        let publish = publish_trades_stream(
                            stream,
                            trades_emitter.clone(),
                            trades_instruments.clone(),
                            trades_fill_projection.clone(),
                            trades_broker_order_index.clone(),
                            trades_pending_submits.clone(),
                            trades_unresolved_trade_fills.clone(),
                            trades_last_observed_unix_nanos.clone(),
                            trades_order_context.clone(),
                        );
                        tokio::pin!(publish);
                        let stream_result = if let Some(from_unix_nanos) = recovery_from {
                            let reconciliation = reconcile_degraded_stream_until_complete(
                                &trades_reconciler,
                                "trades_stream_background",
                                from_unix_nanos,
                                &trades_reconnect_policy,
                            );
                            tokio::pin!(reconciliation);
                            tokio::select! {
                                result = &mut publish => result,
                                () = &mut reconciliation => {
                                    recovery_from = None;
                                    attempt = 0;
                                    trades_last_observed_unix_nanos
                                        .store(current_unix_nanos().as_u64(), Ordering::Release);
                                    publish.await
                                }
                            }
                        } else {
                            publish.await
                        };
                        match stream_result {
                            Ok(()) => tracing::warn!("T-Bank trades stream closed by server"),
                            Err(error) => {
                                tracing::warn!(%error, "T-Bank trades stream closed with error")
                            }
                        }
                        recovery_from.get_or_insert_with(|| {
                            reconnect_reconciliation_from(&trades_last_observed_unix_nanos)
                        });
                    }
                    Err(error) => tracing::warn!(%error, "failed to open T-Bank trades stream"),
                }
                recovery_from.get_or_insert_with(|| {
                    reconnect_reconciliation_from(&trades_last_observed_unix_nanos)
                });
                let delay = crate::grpc::retry::backoff_duration(&trades_reconnect_policy, attempt);
                attempt = attempt.saturating_add(1);
                tracing::warn!(
                    delay_ms = delay.as_millis(),
                    "reopening T-Bank trades stream after disconnect"
                );
                tokio::time::sleep(delay).await;
            }
        };
        spawn_session_task(
            &session_spawner,
            session_generation,
            "trades_stream",
            false,
            trades_task,
        )
        .map_err(anyhow::Error::new)?;

        let mut portfolio_stream = clients.operations_stream.clone();
        let portfolio_emitter = self.emitter.clone();
        let portfolio_position_projection = self.position_projection.clone();
        let portfolio_instruments = self.instruments.clone();
        let portfolio_lifecycle_active = self.lifecycle_active.clone();
        let portfolio_query_client = self.detached_query_clone();
        let portfolio_reconnect_policy = self.config.reconnect_policy.clone();
        let portfolio_task = async move {
            let mut attempt = 0;
            loop {
                match portfolio_stream
                    .portfolio_stream(portfolio_request.clone())
                    .await
                {
                    Ok(response) => {
                        attempt = 0;
                        let stream = response.into_inner();
                        let stream_result = publish_portfolio_stream(
                            stream,
                            portfolio_emitter.clone(),
                            portfolio_position_projection.clone(),
                            portfolio_instruments.clone(),
                            portfolio_lifecycle_active.clone(),
                            portfolio_query_client.clone(),
                        )
                        .await;
                        match stream_result {
                            Ok(()) => {
                                tracing::warn!("T-Bank portfolio stream closed by server")
                            }
                            Err(error) => {
                                tracing::warn!(%error, "T-Bank portfolio stream closed with error")
                            }
                        }
                    }
                    Err(error) => tracing::warn!(%error, "failed to open T-Bank portfolio stream"),
                }
                let delay =
                    crate::grpc::retry::backoff_duration(&portfolio_reconnect_policy, attempt);
                attempt = attempt.saturating_add(1);
                tracing::warn!(
                    delay_ms = delay.as_millis(),
                    "reopening T-Bank portfolio stream after disconnect"
                );
                tokio::time::sleep(delay).await;
            }
        };
        spawn_session_task(
            &session_spawner,
            session_generation,
            "portfolio_stream",
            false,
            portfolio_task,
        )
        .map_err(anyhow::Error::new)?;

        let mut positions_stream = clients.operations_stream.clone();
        let positions_emitter = self.emitter.clone();
        let positions_projection = self.position_projection.clone();
        let positions_instruments = self.instruments.clone();
        let positions_lifecycle_active = self.lifecycle_active.clone();
        let positions_query_client = self.detached_query_clone();
        let positions_reconnect_policy = self.config.reconnect_policy.clone();
        let positions_task = async move {
            let mut attempt = 0;
            loop {
                match positions_stream
                    .positions_stream(positions_request.clone())
                    .await
                {
                    Ok(response) => {
                        attempt = 0;
                        let stream = response.into_inner();
                        let stream_result = publish_positions_stream(
                            stream,
                            positions_emitter.clone(),
                            positions_projection.clone(),
                            positions_instruments.clone(),
                            positions_lifecycle_active.clone(),
                            positions_query_client.clone(),
                        )
                        .await;
                        match stream_result {
                            Ok(()) => {
                                tracing::warn!("T-Bank positions stream closed by server")
                            }
                            Err(error) => {
                                tracing::warn!(%error, "T-Bank positions stream closed with error")
                            }
                        }
                    }
                    Err(error) => tracing::warn!(%error, "failed to open T-Bank positions stream"),
                }
                let delay =
                    crate::grpc::retry::backoff_duration(&positions_reconnect_policy, attempt);
                attempt = attempt.saturating_add(1);
                tracing::warn!(
                    delay_ms = delay.as_millis(),
                    "reopening T-Bank positions stream after disconnect"
                );
                tokio::time::sleep(delay).await;
            }
        };
        spawn_session_task(
            &session_spawner,
            session_generation,
            "positions_stream",
            false,
            positions_task,
        )
        .map_err(anyhow::Error::new)?;

        Ok(())
    }

    async fn publish_startup_account_state(&mut self) -> Result<Option<UUID4>> {
        if !self.emitter.is_initialized() {
            return Ok(None);
        }
        let portfolio = self.query_portfolio().await?;
        if let Some(state) = account_state_from_portfolio(&portfolio)
            .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?
        {
            let event_id = state.event_id;
            self.publish_account_state(state)
                .map_err(|error| TbankAdapterError::ConfigError(error.to_string()))?;
            return Ok(Some(event_id));
        }
        Ok(None)
    }

    async fn load_instrument_metadata(
        &mut self,
        instrument_id: &str,
    ) -> Result<TbankInstrumentMetadata> {
        let cached_metadata = self
            .instruments
            .lock()
            .expect("instruments lock")
            .get(instrument_id)
            .cloned();
        if let Some(metadata) = cached_metadata {
            self.ensure_metadata_supported(&metadata)?;
            if metadata.instrument_type != TbankInstrumentType::Futures
                || metadata.conservative_initial_margin_rate().is_some()
            {
                return self.refresh_futures_margin(metadata).await;
            }

            // A persisted FuturesContract is only a cache seed. The current v0.2 futures
            // contract requires both T-Bank risk rates from FutureBy; an older or otherwise
            // incomplete definition must not be passed to GetFuturesMargin and rebuilt as if it
            // were current. Drop it and resolve the authoritative definition below.
            self.instruments
                .lock()
                .expect("instruments lock")
                .remove(instrument_id);
            self.futures_margin_refreshed_at
                .lock()
                .expect("futures_margin_refreshed_at lock")
                .remove(instrument_id);
        }

        let parts = crate::common::ids::TbankInstrumentIdParts::from_str(instrument_id)?;
        let is_share = parts.is_spbe_share() || parts.is_moex_tqbr_equity();
        let is_moex_futures = parts.is_moex_futures();
        let request = InstrumentRequest {
            id_type: InstrumentIdType::Ticker as i32,
            class_code: Some(parts.class_code),
            id: parts.ticker,
        };
        let metadata = if is_share {
            self.fetch_share_metadata(request, instrument_id).await?
        } else if is_moex_futures {
            self.fetch_future_metadata(request, instrument_id).await?
        } else {
            return Err(TbankAdapterError::UnsupportedInstrument(
                instrument_id.to_string(),
            ));
        };
        if metadata.instrument_id != instrument_id {
            return Err(TbankAdapterError::InstrumentNotFound(
                instrument_id.to_string(),
            ));
        }
        self.ensure_metadata_supported(&metadata)?;
        self.cache_instrument_metadata(metadata.clone());
        self.refresh_futures_margin(metadata).await
    }

    async fn refresh_futures_margin(
        &mut self,
        metadata: TbankInstrumentMetadata,
    ) -> Result<TbankInstrumentMetadata> {
        if !metadata.price_in_points {
            return Ok(metadata);
        }
        let cache_key = metadata.instrument_id.clone();
        let expected_generation = self.futures_margin_generation_id;
        loop {
            // Hold the generation lock across the cache/flight transition. If reconnect has
            // already advanced the generation, reject this detached runtime before it can
            // observe any state belonging to the previous connection.
            let (flight, is_leader) = {
                let generation_guard = self
                    .futures_margin_generation
                    .lock()
                    .expect("futures_margin_generation lock");
                if *generation_guard != expected_generation {
                    return Err(TbankAdapterError::FuturesMarginUnresolved(format!(
                        "discarding stale futures margin request for {}",
                        metadata.instrument_id
                    )));
                }

                let margin_is_fresh = self
                    .futures_margin_refreshed_at
                    .lock()
                    .expect("futures_margin_refreshed_at lock")
                    .get(&cache_key)
                    .is_some_and(|refreshed_at| refreshed_at.elapsed() < FUTURES_MARGIN_CACHE_TTL);
                if margin_is_fresh {
                    return Ok(self
                        .instruments
                        .lock()
                        .expect("instruments lock")
                        .get(&cache_key)
                        .cloned()
                        .unwrap_or_else(|| metadata.clone()));
                }

                let mut flights = self
                    .futures_margin_inflight
                    .lock()
                    .expect("futures_margin_inflight lock");
                if let Some(flight) = flights.get(&cache_key) {
                    (Arc::clone(flight), false)
                } else {
                    let (state, receiver) = watch::channel(TbankFuturesMarginFlightState::Pending);
                    let flight = Arc::new(TbankFuturesMarginFlight {
                        state,
                        _receiver: receiver,
                    });
                    flights.insert(cache_key.clone(), Arc::clone(&flight));
                    (flight, true)
                }
            };

            if !is_leader {
                let mut state = flight.state.subscribe();
                loop {
                    let current_state = state.borrow().clone();
                    match current_state {
                        TbankFuturesMarginFlightState::Completed(result) => {
                            let generation_guard = self
                                .futures_margin_generation
                                .lock()
                                .expect("futures_margin_generation lock");
                            if *generation_guard != expected_generation {
                                return Err(TbankAdapterError::FuturesMarginUnresolved(format!(
                                    "discarding stale futures margin response for {}",
                                    metadata.instrument_id
                                )));
                            }
                            return *result;
                        }
                        TbankFuturesMarginFlightState::Cancelled => break,
                        TbankFuturesMarginFlightState::Pending => {
                            if state.changed().await.is_err() {
                                break;
                            }
                        }
                    }
                }
                continue;
            }

            let _flight_guard = TbankFuturesMarginFlightGuard {
                flights: Arc::clone(&self.futures_margin_inflight),
                cache_key: cache_key.clone(),
                flight: Arc::clone(&flight),
            };
            let result = self
                .refresh_futures_margin_uncached(
                    metadata.clone(),
                    cache_key.clone(),
                    expected_generation,
                )
                .await;

            let generation_guard = self
                .futures_margin_generation
                .lock()
                .expect("futures_margin_generation lock");
            if *generation_guard != expected_generation {
                let result = Err(TbankAdapterError::FuturesMarginUnresolved(format!(
                    "discarding stale futures margin response for {}",
                    metadata.instrument_id
                )));
                let _ = flight
                    .state
                    .send(TbankFuturesMarginFlightState::Completed(Box::new(
                        result.clone(),
                    )));
                return result;
            }
            let _ = flight
                .state
                .send(TbankFuturesMarginFlightState::Completed(Box::new(
                    result.clone(),
                )));
            return result;
        }
    }

    async fn refresh_futures_margin_uncached(
        &mut self,
        mut metadata: TbankInstrumentMetadata,
        cache_key: String,
        generation: u64,
    ) -> Result<TbankInstrumentMetadata> {
        let instrument_id = metadata.futures_margin_instrument_id()?;
        let request = GetFuturesMarginRequest {
            #[allow(deprecated)]
            figi: String::new(),
            instrument_id,
        };
        let request_timeout = self.rpc_request_timeout()?;
        let response =
            self.clients_mut()?
                .instruments
                .get_futures_margin(with_timeout(request, request_timeout))
                .await
                .map_err(|status| {
                    let error = TbankAdapterError::from(status);
                    log_tbank_rpc_failure("InstrumentsService.GetFuturesMargin", &error);
                    match error {
                        TbankAdapterError::PermissionDenied(_)
                        | TbankAdapterError::RateLimited(_) => error,
                        error => TbankAdapterError::FuturesMarginUnresolved(format!(
                            "{}: {error}",
                            metadata.instrument_id
                        )),
                    }
                })?
                .into_inner();
        metadata.update_futures_margin_contract(&response)?;

        let generation_guard = self
            .futures_margin_generation
            .lock()
            .expect("futures_margin_generation lock");
        if *generation_guard != generation {
            return Err(TbankAdapterError::FuturesMarginUnresolved(format!(
                "discarding stale futures margin response for {}",
                metadata.instrument_id
            )));
        }

        // The Nautilus cache is the shared instrument owner. Publish the rebuilt definition
        // before committing the execution metadata, so market-data and risk consumers cannot
        // observe a partially applied tick/multiplier/GO update.
        let instrument =
            crate::instruments::build_futures_instrument(&metadata).map_err(|error| {
                TbankAdapterError::FuturesMarginUnresolved(format!(
                    "cannot publish current futures risk definition for {}: {error}",
                    metadata.instrument_id
                ))
            })?;
        if let Some(sender) = self.current_data_event_sender() {
            sender
                .send(DataEvent::Data(nautilus_model::data::Data::from(
                    instrument,
                )))
                .map_err(|error| {
                    TbankAdapterError::ConversionError(format!(
                        "failed to publish current futures instrument definition: {error}"
                    ))
                })?;
        }
        self.cache_instrument_metadata(metadata.clone());
        self.futures_margin_refreshed_at
            .lock()
            .expect("futures_margin_refreshed_at lock")
            .insert(cache_key, Instant::now());
        drop(generation_guard);
        Ok(metadata)
    }

    fn ensure_metadata_supported(&self, metadata: &TbankInstrumentMetadata) -> Result<()> {
        if !metadata.is_supported() {
            return Err(TbankAdapterError::InstrumentOutOfScope(
                metadata.instrument_id.clone(),
            ));
        }
        Ok(())
    }

    fn cache_instrument_metadata(&self, metadata: TbankInstrumentMetadata) {
        self.instruments
            .lock()
            .expect("instruments lock")
            .insert(metadata.instrument_id.clone(), metadata);
    }

    async fn fetch_share_metadata(
        &mut self,
        request: InstrumentRequest,
        requested_id: &str,
    ) -> Result<TbankInstrumentMetadata> {
        let request_timeout = self.rpc_request_timeout()?;
        let response = self
            .clients_mut()?
            .instruments
            .share_by(with_timeout(request, request_timeout))
            .await
            .map_err(|status| {
                let error = TbankAdapterError::from(status);
                log_tbank_rpc_failure("InstrumentsService.ShareBy", &error);
                error
            })?
            .into_inner();
        let share = response
            .instrument
            .ok_or_else(|| TbankAdapterError::InstrumentNotFound(requested_id.to_string()))?;
        let metadata = TbankInstrumentMetadata::from_share(&share)?;
        Ok(metadata)
    }

    async fn fetch_future_metadata(
        &mut self,
        request: InstrumentRequest,
        requested_id: &str,
    ) -> Result<TbankInstrumentMetadata> {
        let request_timeout = self.rpc_request_timeout()?;
        let response = self
            .clients_mut()?
            .instruments
            .future_by(with_timeout(request, request_timeout))
            .await
            .map_err(|status| {
                let error = TbankAdapterError::from(status);
                log_tbank_rpc_failure("InstrumentsService.FutureBy", &error);
                error
            })?
            .into_inner();
        let future = response
            .instrument
            .ok_or_else(|| TbankAdapterError::InstrumentNotFound(requested_id.to_string()))?;
        let metadata = TbankInstrumentMetadata::from_future(&future)?;
        Ok(metadata)
    }

    fn metadata_lookup_error_is_miss(error: &TbankAdapterError) -> bool {
        match error {
            TbankAdapterError::InstrumentNotFound(_) => true,
            TbankAdapterError::GrpcStatus { code, .. } => matches!(
                *code,
                tonic::Code::InvalidArgument | tonic::Code::NotFound | tonic::Code::Unimplemented
            ),
            _ => false,
        }
    }

    fn metadata_identity_error_allows_alternate(error: &TbankAdapterError) -> bool {
        Self::metadata_lookup_error_is_miss(error)
            || matches!(
                error,
                TbankAdapterError::UnsupportedInstrument(_)
                    | TbankAdapterError::InstrumentOutOfScope(_)
            )
    }

    fn metadata_error_is_event_rejection(error: &TbankAdapterError) -> bool {
        Self::metadata_lookup_error_is_miss(error)
            || matches!(error, TbankAdapterError::InvalidInstrumentIdentity(_))
    }

    fn metadata_lookup_allows_fallback(error: &TbankAdapterError) -> bool {
        Self::metadata_lookup_error_is_miss(error) || tbank_adapter_error_is_transient(error)
    }

    fn select_metadata_lookup_error(
        first: TbankAdapterError,
        second: TbankAdapterError,
    ) -> TbankAdapterError {
        if tbank_adapter_error_is_transient(&second) {
            second
        } else if tbank_adapter_error_is_transient(&first)
            && Self::metadata_lookup_error_is_miss(&second)
        {
            first
        } else if !Self::metadata_lookup_error_is_miss(&second) {
            second
        } else {
            first
        }
    }

    async fn fetch_metadata_by_identifier(
        &mut self,
        request: InstrumentRequest,
        identifier: &str,
    ) -> Result<TbankInstrumentMetadata> {
        let identifier_for_error = identifier;
        let request_for_details = request.clone();
        let request_timeout = self.rpc_request_timeout()?;
        let kind = match self
            .clients_mut()?
            .instruments
            .get_instrument_by(with_timeout(request_for_details, request_timeout))
            .await
        {
            Ok(response) => response
                .into_inner()
                .instrument
                .and_then(|instrument| InstrumentType::try_from(instrument.instrument_kind).ok()),
            Err(status) => {
                let error = TbankAdapterError::from(status);
                if Self::metadata_lookup_error_is_miss(&error) {
                    None
                } else {
                    return Err(error);
                }
            }
        };

        match kind {
            Some(InstrumentType::Share) => {
                self.fetch_share_metadata(request, identifier_for_error)
                    .await
            }
            Some(InstrumentType::Futures) => {
                self.fetch_future_metadata(request, identifier_for_error)
                    .await
            }
            Some(other) => Err(TbankAdapterError::InstrumentOutOfScope(format!(
                "unsupported instrument type {other:?} for {identifier_for_error}"
            ))),
            None => {
                let request_for_future = request.clone();
                match self
                    .fetch_share_metadata(request, identifier_for_error)
                    .await
                {
                    Ok(metadata) => Ok(metadata),
                    Err(share_error) if Self::metadata_lookup_allows_fallback(&share_error) => {
                        match self
                            .fetch_future_metadata(request_for_future, identifier_for_error)
                            .await
                        {
                            Ok(metadata) => Ok(metadata),
                            Err(future_error) => Err(Self::select_metadata_lookup_error(
                                share_error,
                                future_error,
                            )),
                        }
                    }
                    Err(error) => Err(error),
                }
            }
        }
    }

    async fn metadata_for_stop_order(
        &mut self,
        stop: &StopOrder,
    ) -> Result<TbankInstrumentMetadata> {
        self.load_supported_metadata_for_identity(
            &stop.instrument_uid,
            &stop.figi,
            &stop.ticker,
            &stop.class_code,
        )
        .await
    }

    async fn load_instrument_metadata_by_uid(
        &mut self,
        instrument_uid: &str,
    ) -> Result<TbankInstrumentMetadata> {
        if let Some(metadata) = self
            .instruments
            .lock()
            .expect("instruments lock")
            .values()
            .find(|metadata| metadata.instrument_uid == instrument_uid)
            .cloned()
        {
            self.ensure_metadata_supported(&metadata)?;
            return Ok(metadata);
        }

        let request = InstrumentRequest {
            id_type: InstrumentIdType::Uid as i32,
            class_code: None,
            id: instrument_uid.to_string(),
        };
        let metadata = self
            .fetch_metadata_by_identifier(request, instrument_uid)
            .await?;
        if metadata.instrument_uid != instrument_uid {
            return Err(TbankAdapterError::InstrumentNotFound(
                instrument_uid.to_string(),
            ));
        }
        self.ensure_metadata_supported(&metadata)?;
        self.cache_instrument_metadata(metadata.clone());
        Ok(metadata)
    }

    async fn load_instrument_metadata_by_figi(
        &mut self,
        figi: &str,
    ) -> Result<TbankInstrumentMetadata> {
        if let Some(metadata) = self
            .instruments
            .lock()
            .expect("instruments lock")
            .values()
            .find(|metadata| metadata.figi == figi)
            .cloned()
        {
            self.ensure_metadata_supported(&metadata)?;
            return Ok(metadata);
        }

        let request = InstrumentRequest {
            id_type: InstrumentIdType::Figi as i32,
            class_code: None,
            id: figi.to_string(),
        };
        let metadata = self.fetch_metadata_by_identifier(request, figi).await?;
        if metadata.figi != figi {
            return Err(TbankAdapterError::InstrumentNotFound(figi.to_string()));
        }
        self.ensure_metadata_supported(&metadata)?;
        self.cache_instrument_metadata(metadata.clone());
        Ok(metadata)
    }

    async fn load_instrument_metadata_by_ticker_class(
        &mut self,
        ticker: &str,
        class_code: &str,
    ) -> Result<TbankInstrumentMetadata> {
        let metadata = {
            let instruments = self.instruments.lock().expect("instruments lock");
            let mut matches = instruments.values().filter(|metadata| {
                metadata.ticker.eq_ignore_ascii_case(ticker)
                    && metadata.class_code.eq_ignore_ascii_case(class_code)
            });
            let first = matches.next().cloned();
            first.filter(|_| matches.next().is_none())
        };
        if let Some(metadata) = metadata {
            self.ensure_metadata_supported(&metadata)?;
            return Ok(metadata);
        }

        let request = InstrumentRequest {
            id_type: InstrumentIdType::Ticker as i32,
            class_code: Some(class_code.to_string()),
            id: ticker.to_string(),
        };
        let requested_identity = format!("{ticker}_{class_code}");
        let metadata = self
            .fetch_metadata_by_identifier(request, &requested_identity)
            .await?;
        if !metadata.ticker.eq_ignore_ascii_case(ticker)
            || !metadata.class_code.eq_ignore_ascii_case(class_code)
        {
            return Err(TbankAdapterError::InstrumentNotFound(requested_identity));
        }
        self.ensure_metadata_supported(&metadata)?;
        self.cache_instrument_metadata(metadata.clone());
        Ok(metadata)
    }

    async fn metadata_for_identity(
        &mut self,
        instrument_uid: &str,
        figi: &str,
        ticker: &str,
        class_code: &str,
    ) -> Result<TbankInstrumentMetadata> {
        let mut metadata = None;
        let mut identity_error = None;

        if !instrument_uid.is_empty() {
            match self.load_instrument_metadata_by_uid(instrument_uid).await {
                Ok(value) => metadata = Some(value),
                Err(error) if tbank_adapter_error_is_transient(&error) => return Err(error),
                Err(error) if Self::metadata_identity_error_allows_alternate(&error) => {
                    identity_error = Some(error);
                }
                Err(error) => return Err(error),
            }
        }
        if metadata.is_none() && !figi.is_empty() && figi != instrument_uid {
            match self.load_instrument_metadata_by_figi(figi).await {
                Ok(value) => metadata = Some(value),
                Err(error) if tbank_adapter_error_is_transient(&error) => return Err(error),
                Err(error) if Self::metadata_identity_error_allows_alternate(&error) => {
                    identity_error = Some(match identity_error {
                        Some(first) => Self::select_metadata_lookup_error(first, error),
                        None => error,
                    });
                }
                Err(error) => return Err(error),
            }
        }

        let metadata = if let Some(metadata) = metadata {
            metadata
        } else if instrument_uid.is_empty() && figi.is_empty() {
            if ticker.is_empty() || class_code.is_empty() {
                return Err(invalid_instrument_identity_error(
                    "",
                    "",
                    ticker,
                    class_code,
                    "event has no broker identity or complete ticker/class_code pair",
                ));
            }
            self.load_instrument_metadata_by_ticker_class(ticker, class_code)
                .await?
        } else {
            return Err(identity_error.unwrap_or_else(|| {
                TbankAdapterError::InstrumentNotFound(instrument_metadata_identity(
                    instrument_uid,
                    figi,
                    ticker,
                    class_code,
                ))
            }));
        };

        if !metadata_matches_event_identity(&metadata, instrument_uid, figi, ticker, class_code) {
            return Err(invalid_instrument_identity_error(
                instrument_uid,
                figi,
                ticker,
                class_code,
                "resolved identity contradicts the event identity",
            ));
        }
        self.refresh_futures_margin(metadata).await
    }

    async fn metadata_resolution_for_identity(
        &mut self,
        instrument_uid: &str,
        figi: &str,
        ticker: &str,
        class_code: &str,
    ) -> Result<TbankInstrumentMetadataResolution> {
        match self
            .metadata_for_identity(instrument_uid, figi, ticker, class_code)
            .await
        {
            Ok(_) => Ok(TbankInstrumentMetadataResolution::Enabled),
            Err(error) if tbank_adapter_error_is_transient(&error) => Err(error),
            Err(TbankAdapterError::InstrumentOutOfScope(_))
            | Err(TbankAdapterError::UnsupportedInstrument(_)) => {
                Ok(TbankInstrumentMetadataResolution::OutOfScope)
            }
            Err(error) if Self::metadata_error_is_event_rejection(&error) => {
                Ok(TbankInstrumentMetadataResolution::Rejected)
            }
            Err(error) => Err(error),
        }
    }

    async fn load_supported_metadata_for_identity(
        &mut self,
        instrument_uid: &str,
        figi: &str,
        ticker: &str,
        class_code: &str,
    ) -> Result<TbankInstrumentMetadata> {
        match self
            .metadata_for_identity(instrument_uid, figi, ticker, class_code)
            .await
        {
            Err(TbankAdapterError::UnsupportedInstrument(_)) => {
                Err(TbankAdapterError::InstrumentOutOfScope(
                    instrument_metadata_identity(instrument_uid, figi, ticker, class_code),
                ))
            }
            result => result,
        }
    }

    async fn metadata_for_order_state(
        &mut self,
        state: &OrderState,
    ) -> Result<TbankInstrumentMetadata> {
        self.load_supported_metadata_for_identity(
            &state.instrument_uid,
            &state.figi,
            &state.ticker,
            &state.class_code,
        )
        .await
    }

    async fn order_status_report_from_state_with_lots(
        &mut self,
        account_id: AccountId,
        state: OrderState,
        ts_init: UnixNanos,
    ) -> anyhow::Result<OrderStatusReport> {
        let (
            client_order_id,
            managed_time_in_force,
            known_current_order_id,
            canonical_order_id,
            activated_stop_order_id,
        ) = {
            let index = self
                .broker_order_index
                .lock()
                .expect("broker_order_index lock");
            let client_order_id = index
                .client_order_id_for_request_id(state.order_request_id.as_str())
                .or_else(|| index.client_order_id_for_venue_order_id(state.order_id.as_str()));
            let managed_time_in_force = client_order_id
                .as_deref()
                .and_then(|client_order_id| {
                    index.managed_context_for_client_order_id(client_order_id)
                })
                .and_then(|context| context.time_in_force);
            let known_current_order_id = client_order_id
                .as_deref()
                .and_then(|client_order_id| index.identity_for(Some(client_order_id), None))
                .map(|identity| identity.broker_order_id);
            let canonical_order_id = known_current_order_id
                .as_deref()
                .map(|order_id| index.canonical_venue_order_id_or_self(order_id))
                .or_else(|| (!state.order_id.is_empty()).then(|| state.order_id.clone()));
            let activated_stop_order_id = canonical_order_id
                .as_deref()
                .filter(|order_id| index.is_known_stop_broker_order_id(order_id))
                .map(str::to_string);
            (
                client_order_id,
                managed_time_in_force,
                known_current_order_id,
                canonical_order_id,
                activated_stop_order_id,
            )
        };
        if let Some(stop_order_id) = activated_stop_order_id.as_deref() {
            let stop = self
                .query_stop_orders_for_reconciliation(None)
                .await?
                .stop_orders
                .into_iter()
                .find(|stop| stop.stop_order_id == stop_order_id)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "activated T-Bank stop parent {stop_order_id} was absent during child reconciliation"
                    )
                })?;
            let metadata = self.metadata_for_stop_order(&stop).await?;
            let managed_order_type =
                self.managed_order_type_for_client_order_id(client_order_id.as_deref());
            let report = activated_stop_child_status_report_with_context(
                account_id,
                &stop,
                &state,
                ts_init,
                metadata.lot,
                client_order_id.as_deref(),
                Some(&self.instruments),
                managed_order_type,
            )?;
            self.record_order_state_mappings_after_report(
                &state,
                client_order_id.as_deref(),
                known_current_order_id.as_deref(),
                canonical_order_id.as_deref(),
                activated_stop_order_id.as_deref(),
            );
            return Ok(report);
        }
        let metadata = self.metadata_for_order_state(&state).await?;
        let instrument_id = metadata
            .instrument_id
            .parse()
            .map_err(|error| anyhow::anyhow!("invalid cached instrument id: {error}"))?;
        let lot_size = metadata.lot;
        let mut report = order_status_report_from_state_with_metadata(
            account_id,
            state.clone(),
            ts_init,
            instrument_id,
            lot_size,
            Some(&metadata),
        )?;
        report.client_order_id = client_order_id
            .as_deref()
            .and_then(nonempty_client_order_id);
        if client_order_id.is_some()
            && let Some(canonical_order_id) = canonical_order_id.as_deref()
        {
            report.venue_order_id = canonical_order_id.into();
        }
        if let Some(time_in_force) = managed_time_in_force {
            report.time_in_force = time_in_force;
        }
        self.record_order_state_mappings_after_report(
            &state,
            client_order_id.as_deref(),
            known_current_order_id.as_deref(),
            canonical_order_id.as_deref(),
            activated_stop_order_id.as_deref(),
        );
        Ok(report)
    }

    fn record_order_state_mappings_after_report(
        &mut self,
        state: &OrderState,
        client_order_id: Option<&str>,
        known_current_order_id: Option<&str>,
        canonical_order_id: Option<&str>,
        activated_stop_order_id: Option<&str>,
    ) {
        if let Some(client_order_id) = client_order_id {
            if known_current_order_id.is_none() {
                self.record_broker_order_mapping_and_notify_cancel(
                    TbankBrokerOrderRoute::RegularOrder,
                    client_order_id,
                    state.order_id.as_str(),
                );
            } else if let Some(canonical_order_id) = canonical_order_id {
                self.record_regular_order_alias_and_notify_cancel(
                    client_order_id,
                    canonical_order_id,
                    state.order_id.as_str(),
                );
            }
        } else if activated_stop_order_id.is_none() {
            self.record_broker_order_id(
                TbankBrokerOrderRoute::RegularOrder,
                state.order_id.as_str(),
            );
        }
        if let Some(venue_order_id) = canonical_order_id {
            self.record_trade_order_mappings_from_order_state(state, venue_order_id);
        }
    }

    async fn resolve_activated_stop_mapping(
        &mut self,
        exchange_order_id: &str,
        order_request_id: Option<&str>,
    ) -> anyhow::Result<Option<(StopOrder, Option<String>)>> {
        let stops = self
            .query_stop_orders_for_reconciliation(None)
            .await?
            .stop_orders;
        // During activation, OrderState can expose the child before the stop-order
        // projection has populated optional exchange_order_id. The parent request ID
        // is the authoritative correlation key for that transition.
        let stop = stops
            .iter()
            .find(|stop| stop.exchange_order_id.as_deref() == Some(exchange_order_id))
            .cloned()
            .or_else(|| {
                order_request_id
                    .filter(|order_request_id| !order_request_id.is_empty())
                    .and_then(|order_request_id| {
                        stops
                            .into_iter()
                            .find(|stop| stop.stop_order_id == order_request_id)
                    })
            });
        let Some(stop) = stop else {
            return Ok(None);
        };
        let client_order_id = self
            .broker_order_index
            .lock()
            .expect("broker_order_index lock")
            .client_order_id_for_venue_order_id(stop.stop_order_id.as_str());
        self.record_broker_order_id(
            TbankBrokerOrderRoute::StopOrder,
            stop.stop_order_id.as_str(),
        );
        if let Some(client_order_id) = client_order_id.as_deref() {
            self.record_activated_stop_child_mapping_and_notify_cancel(
                client_order_id,
                stop.stop_order_id.as_str(),
                exchange_order_id,
            );
        } else {
            self.record_activated_stop_child_alias(stop.stop_order_id.as_str(), exchange_order_id);
        }
        Ok(Some((stop, client_order_id)))
    }

    async fn stop_order_status_report_for_known_id(
        &mut self,
        client_order_id: Option<ClientOrderId>,
        stop_order_id: String,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let stops = self
            .query_stop_orders_for_reconciliation(None)
            .await?
            .stop_orders;
        let Some(stop) = stops
            .into_iter()
            .find(|stop| stop.stop_order_id == stop_order_id)
        else {
            tracing::warn!(
                client_order_id = client_order_id.as_ref().map(|id| id.as_str()).unwrap_or(""),
                "known T-Bank stop order was not returned by StopOrders query"
            );
            return Ok(None);
        };

        self.stop_order_status_report_for_stop(client_order_id, stop, ts_init)
            .await
    }

    async fn stop_order_status_report_for_stop(
        &mut self,
        client_order_id: Option<ClientOrderId>,
        stop: StopOrder,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        if let Some(client_order_id) = client_order_id.as_ref() {
            self.record_broker_order_mapping_and_notify_cancel(
                TbankBrokerOrderRoute::StopOrder,
                client_order_id.as_str(),
                stop.stop_order_id.as_str(),
            );
        } else {
            self.record_broker_order_id(
                TbankBrokerOrderRoute::StopOrder,
                stop.stop_order_id.as_str(),
            );
        }
        let metadata = self.metadata_for_stop_order(&stop).await?;
        if let Some(client_order_id) = client_order_id.as_ref() {
            self.record_stop_order_context(client_order_id.as_str(), &stop, &metadata);
        }
        if StopOrderStatusOption::try_from(stop.status).ok()
            == Some(StopOrderStatusOption::StopOrderStatusExecuted)
            && let Some(exchange_order_id) = stop
                .exchange_order_id
                .as_deref()
                .filter(|order_id| !order_id.is_empty())
        {
            match self.query_order(exchange_order_id).await {
                Ok(state) => {
                    self.record_activated_stop_child_mapping(
                        client_order_id.as_ref().map(|id| id.as_str()).unwrap_or(""),
                        stop.stop_order_id.as_str(),
                        state.order_id.as_str(),
                    );
                    self.record_trade_order_mappings_from_order_state(
                        &state,
                        state.order_id.as_str(),
                    );
                    let managed_order_type = self.managed_order_type_for_client_order_id(
                        client_order_id.as_ref().map(|id| id.as_str()),
                    );
                    let report = activated_stop_child_status_report_with_context(
                        self.account_id(),
                        &stop,
                        &state,
                        ts_init,
                        metadata.lot,
                        client_order_id.as_ref().map(|id| id.as_str()),
                        Some(&self.instruments),
                        managed_order_type,
                    )?;
                    self.mark_pending_submit_report(&report);
                    return Ok(Some(report));
                }
                Err(error) if error.is_order_absent() => tracing::debug!(
                    %error,
                    "activated T-Bank stop child was absent during single-order lookup"
                ),
                Err(error) => return Err(error.into()),
            }
        }
        let managed_order_type = self
            .managed_order_type_for_client_order_id(client_order_id.as_ref().map(|id| id.as_str()));
        let mut report = stop_order_status_report_with_context(
            self.account_id(),
            stop,
            ts_init,
            metadata.lot,
            Some(&self.instruments),
            managed_order_type,
        )?;
        report.client_order_id = client_order_id;
        self.mark_pending_submit_report(&report);
        Ok(Some(report))
    }

    async fn query_order_status_report_by_ids(
        &mut self,
        instrument_id: Option<InstrumentId>,
        client_order_id: Option<ClientOrderId>,
        venue_order_id: Option<VenueOrderId>,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        if let Some(id) = instrument_id {
            anyhow::ensure!(
                supports_execution(&id),
                "T-Bank does not support order status queries for {id}"
            );
        }
        let requested_client_order_id = client_order_id;
        if let Some(identity) =
            self.known_broker_order_identity(client_order_id.as_ref(), venue_order_id.as_ref())
            && identity.route == TbankBrokerOrderRoute::StopOrder
        {
            return self
                .stop_order_status_report_for_known_id(
                    client_order_id,
                    identity.broker_order_id,
                    ts_init,
                )
                .await;
        }

        // The in-memory broker-order index is empty after a fresh client is created on
        // reconnect. Resolve a supplied venue ID against T-Bank's stop-order history before
        // falling back to OrdersService.GetOrderState: a stop-order ID is not a regular order ID.
        if venue_order_id.is_some()
            && let Some(stop) = self
                .stop_order_from_broker(venue_order_id.as_ref().map(|id| id.as_str()))
                .await?
        {
            return self
                .stop_order_status_report_for_stop(client_order_id, stop, ts_init)
                .await;
        }

        let state = match (venue_order_id, client_order_id) {
            (Some(venue_order_id), _) => {
                TbankExecutionRuntime::query_order(self, venue_order_id.as_str()).await?
            }
            (None, Some(client_order_id)) => {
                let broker_request_id =
                    self.get_or_allocate_broker_request_id(client_order_id.as_str())?;
                TbankExecutionRuntime::query_order_by_request_id(self, broker_request_id.as_str())
                    .await?
            }
            (None, None) => {
                return Err(anyhow::anyhow!(
                    "venue_order_id or client_order_id is required"
                ));
            }
        };

        let mut report = self
            .order_status_report_from_state_with_lots(self.account_id(), state, ts_init)
            .await?;
        if requested_client_order_id.is_some() {
            report.client_order_id = requested_client_order_id;
        }
        Ok(Some(report))
    }
}

/// Converts a raw T-Bank account identifier into the canonical Nautilus account identity.
///
/// Numeric broker identifiers receive the `TBANK-` prefix. Already namespaced identifiers
/// containing a hyphen are preserved.
/// Maps a broker account ID to the canonical Nautilus account ID.
#[must_use]
pub fn tbank_account_id(account_id: &str) -> AccountId {
    nautilus_account_id(account_id)
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
/// Broker response returned after submitting a regular or stop order.
pub enum TbankSubmitResponse {
    /// Regular-order response.
    Order(PostOrderResponse),
    /// Async acknowledgement, without an exchange order identity.
    Async(crate::grpc::generated::PostOrderAsyncResponse),
    /// Stop-order response.
    StopOrder(PostStopOrderResponse),
}

#[derive(Debug, Clone, PartialEq)]
/// Nautilus reports reconstructed while reconciling one broker order.
pub struct TbankOrderReconciliationReports {
    /// Current order-status report.
    pub order_report: OrderStatusReport,
    /// Fill reports associated with the order.
    pub fill_reports: Vec<FillReport>,
}

#[cfg(test)]
mod tests;
