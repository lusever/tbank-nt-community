#![allow(deprecated)]
#![cfg_attr(
    any(feature = "sandbox-futures-tests", feature = "sandbox-repair-tests"),
    allow(dead_code, unused_imports)
)]

use std::{
    cell::RefCell, collections::HashSet, env, future::Future, panic::AssertUnwindSafe, rc::Rc,
    sync::Arc, time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures_util::{FutureExt, StreamExt};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    live::runner::{replace_data_event_sender, replace_exec_event_sender},
    messages::{
        DataEvent, ExecutionEvent,
        execution::{
            CancelOrder, ExecutionReport, GenerateFillReports, GenerateOrderStatusReport,
            GenerateOrderStatusReports, GeneratePositionStatusReports, SubmitOrder,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos, string::secret::SecretString};
use nautilus_execution::client::core::ExecutionClientCore;
use nautilus_model::{
    enums::{AccountType, OmsType, OrderSide, OrderStatus, OrderType, TimeInForce, TriggerType},
    events::{AccountState, OrderEventAny},
    identifiers::{
        ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId, Venue, VenueOrderId,
    },
    orders::OrderTestBuilder,
    reports::{FillReport, OrderStatusReport},
    types::{Price, Quantity},
};
use prost_types::Timestamp;
use rust_decimal::Decimal;
#[cfg(feature = "sandbox-futures-tests")]
use tbank_nt_community::grpc::generated::{InstrumentStatus, InstrumentsRequest};
use tbank_nt_community::{
    common::{
        consts::{
            DEFAULT_REQUEST_TIMEOUT, MOEX, RUB_CURRENCY, SANDBOX_ENDPOINT, SANDBOX_TOKEN_ENV,
            SPBFUT_CLASS_CODE, TQBR_CLASS_CODE,
        },
        decimal::{
            decimal_to_money_value, decimal_to_quotation, money_value_to_decimal,
            quotation_to_decimal,
        },
    },
    config::{TbankEnvironment, TbankExecutionClientConfig},
    execution::{
        TbankExecutionClient, TbankPendingSubmitStage, TbankUnresolvedSubmit, tbank_account_id,
    },
    grpc::{
        clients::TbankGrpcClients,
        connect_channel,
        generated::{
            self, CandleInterval, GetAccountsRequest, GetCandlesRequest, GetFuturesMarginRequest,
            GetLastPricesRequest, GetOrderBookRequest, GetOrdersRequest, GetStopOrdersRequest,
            GetTradingStatusRequest, InstrumentIdType, InstrumentRequest, LastPriceType,
            OrderDirection, PortfolioRequest, PositionsRequest, SandboxPayInRequest,
            SecurityTradingStatus, StopOrderStatusOption, SubscribeLastPriceRequest,
            SubscriptionAction, SubscriptionStatus,
            market_data_response::Payload as MarketDataPayload,
        },
        metadata::TbankAuthInterceptor,
        with_timeout,
    },
    instruments::TbankInstrumentMetadata,
};
use tokio::sync::OnceCell;
use tokio::time::timeout;
use tonic::transport::Channel;
use tonic::{Response, Status};
use uuid::Uuid;

#[cfg(feature = "sandbox-futures-tests")]
use tbank_nt_community::common::decimal::futures_currency_to_points_without_tick_validation;

const SANDBOX_ACCOUNT_ID_ENV: &str = "TBANK_SANDBOX_ACCOUNT_ID";
const SANDBOX_PAY_IN_RUB_ENV: &str = "TBANK_SANDBOX_PAY_IN_RUB";
const SANDBOX_TEST_INSTRUMENT_ENV: &str = "TBANK_SANDBOX_TEST_INSTRUMENT";
#[cfg(all(
    feature = "sandbox-repair-tests",
    not(feature = "sandbox-futures-tests")
))]
const SANDBOX_REPAIR_EXPECTED_RESIDUAL_ENV: &str = "TBANK_SANDBOX_REPAIR_EXPECTED_RESIDUAL";
#[cfg(feature = "sandbox-futures-tests")]
const SANDBOX_FUTURES_INSTRUMENT_ENV: &str = "TBANK_SANDBOX_FUTURES_INSTRUMENT";
const DEFAULT_TEST_INSTRUMENT: &str = "SBER_TQBR.MOEX";
const EXPECTED_SANDBOX_ENDPOINT: &str = "https://sandbox-invest-public-api.tbank.ru:443";
const SECONDS_PER_DAY: i64 = 24 * 60 * 60;
const SANDBOX_RPC_POLL_INTERVAL: Duration = Duration::from_millis(500);
const SANDBOX_RPC_SETTLE_TIMEOUT: Duration = Duration::from_secs(30);

type Clients = TbankGrpcClients<TbankAuthInterceptor>;

static SANDBOX_PREFLIGHT: OnceCell<std::result::Result<(), String>> = OnceCell::const_new();

fn execution_core(account_id: &str, cache: Rc<RefCell<Cache>>) -> ExecutionClientCore {
    ExecutionClientCore::new(
        TraderId::from("TRADER-001"),
        ClientId::from("TBANK"),
        Venue::from("TBANK"),
        OmsType::Netting,
        tbank_account_id(account_id),
        AccountType::Margin,
        None,
        cache,
    )
}

#[derive(Clone)]
struct SandboxEnv {
    token: Arc<SecretString>,
    account_id: Option<String>,
    pay_in_rub: Option<Decimal>,
    instrument: InstrumentSpec,
}

#[derive(Debug, Clone)]
struct InstrumentSpec {
    env_value: String,
    ticker: String,
    class_code: String,
}

#[derive(Debug, Clone)]
struct InstrumentMeta {
    ticker: String,
    class_code: String,
    instrument_uid: String,
    figi: String,
    position_uid: String,
    lot: i32,
    min_price_increment: Decimal,
    price_in_points: bool,
    min_price_increment_amount: Option<Decimal>,
    #[cfg(feature = "sandbox-futures-tests")]
    initial_margin_on_buy: Option<Decimal>,
    #[cfg(feature = "sandbox-futures-tests")]
    initial_margin_on_sell: Option<Decimal>,
    is_futures: bool,
}

impl SandboxEnv {
    fn from_env() -> Result<Self> {
        Self::from_instrument(InstrumentSpec::from_env()?)
    }

    #[cfg(feature = "sandbox-futures-tests")]
    fn from_futures_env() -> Result<Self> {
        Self::from_instrument(InstrumentSpec::from_futures_env()?)
    }

    fn from_instrument(instrument: InstrumentSpec) -> Result<Self> {
        assert_sandbox_endpoint()?;

        let token = SecretString::from(env::var(SANDBOX_TOKEN_ENV).map_err(|_| {
            anyhow!(
                "missing required sandbox token env: token_present=false account_id_present={} endpoint_host=sandbox-invest-public-api.tbank.ru",
                env::var_os(SANDBOX_ACCOUNT_ID_ENV).is_some()
            )
        })?);
        ensure!(
            !token.expose_secret().trim().is_empty(),
            "sandbox token env is empty: token_present=false"
        );

        let account_id = env::var(SANDBOX_ACCOUNT_ID_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty());
        Ok(Self {
            token: Arc::new(token),
            account_id,
            pay_in_rub: env_decimal(SANDBOX_PAY_IN_RUB_ENV)?,
            instrument,
        })
    }
}

impl InstrumentSpec {
    fn from_env() -> Result<Self> {
        let env_value = env::var(SANDBOX_TEST_INSTRUMENT_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_TEST_INSTRUMENT.to_string());
        let (ticker, class_code) = parse_ticker_class(&env_value)?;
        Ok(Self {
            env_value,
            ticker,
            class_code,
        })
    }

    #[cfg(feature = "sandbox-futures-tests")]
    fn from_futures_env() -> Result<Self> {
        let Some(env_value) = env::var(SANDBOX_FUTURES_INSTRUMENT_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .map(|value| value.trim().to_string())
        else {
            bail!(
                "{SANDBOX_FUTURES_INSTRUMENT_ENV} is required as the futures search instrument (for example: Si)"
            );
        };
        ensure!(
            env_value
                .chars()
                .next()
                .is_some_and(|character| character.is_ascii_alphabetic())
                && env_value
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric()),
            "{SANDBOX_FUTURES_INSTRUMENT_ENV} must be a base ticker such as Si, got {env_value}"
        );
        let ticker = env_value.clone();
        Ok(Self {
            env_value,
            ticker,
            class_code: SPBFUT_CLASS_CODE.to_string(),
        })
    }
}

fn assert_sandbox_endpoint() -> Result<()> {
    ensure!(
        SANDBOX_ENDPOINT == EXPECTED_SANDBOX_ENDPOINT,
        "resolved endpoint differs from sandbox endpoint: endpoint_host={}",
        endpoint_host(SANDBOX_ENDPOINT)
    );
    Ok(())
}

fn endpoint_host(endpoint: &str) -> &str {
    endpoint
        .strip_prefix("https://")
        .unwrap_or(endpoint)
        .trim_end_matches(":443")
}

fn env_decimal(name: &str) -> Result<Option<Decimal>> {
    let Some(raw) = env::var(name).ok().filter(|value| !value.trim().is_empty()) else {
        return Ok(None);
    };
    Decimal::from_str_exact(&raw)
        .with_context(|| format!("invalid decimal env {name}={raw}"))
        .map(Some)
}

fn parse_ticker_class(value: &str) -> Result<(String, String)> {
    let (ticker, class_code) = split_ticker_class(value)?;
    ensure!(
        class_code.eq_ignore_ascii_case(TQBR_CLASS_CODE),
        "sandbox acceptance currently supports only {MOEX}/{TQBR_CLASS_CODE} RUB shares; got {value}"
    );
    Ok((ticker, class_code))
}

fn split_ticker_class(value: &str) -> Result<(String, String)> {
    let without_suffix = value.strip_suffix(".MOEX").unwrap_or(value);
    let mut parts = without_suffix.split('_');
    let ticker = parts.next().unwrap_or_default();
    let class_code = parts.next().unwrap_or_default();
    ensure!(
        !ticker.is_empty() && !class_code.is_empty() && parts.next().is_none(),
        "instrument must be TICKER_CLASS or TICKER_CLASS.MOEX, got {value}"
    );
    Ok((ticker.to_string(), class_code.to_string()))
}

async fn sandbox_clients(env: &SandboxEnv) -> Result<Clients> {
    let interceptor = TbankAuthInterceptor::new(Arc::clone(&env.token))?;
    let channel = connect_sandbox_channel().await?;
    Ok(TbankGrpcClients::new(channel, interceptor))
}

async fn connect_sandbox_channel() -> Result<Channel> {
    connect_channel(SANDBOX_ENDPOINT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .context("connect to T-Bank sandbox gRPC endpoint")
}

async fn sandbox_context() -> Result<(SandboxEnv, Clients)> {
    init_sandbox_tracing();
    let env = SandboxEnv::from_env()?;
    let clients = sandbox_clients(&env).await?;
    Ok((env, clients))
}

#[cfg(feature = "sandbox-futures-tests")]
async fn sandbox_futures_context() -> Result<(SandboxEnv, Clients)> {
    init_sandbox_tracing();
    let mut env = SandboxEnv::from_futures_env()?;
    let mut clients = sandbox_clients(&env).await?;
    let search_ticker = env.instrument.ticker.clone();
    let instrument = discover_active_future(&env, &mut clients, &search_ticker).await?;
    eprintln!(
        "selected futures sandbox instrument: query={search_ticker} instrument={}",
        instrument.env_value
    );
    env.instrument = instrument;
    Ok((env, clients))
}

#[cfg(feature = "sandbox-futures-tests")]
fn select_active_future<'a>(
    futures: &'a [generated::Future],
    search_ticker: &str,
    now_unix_seconds: i64,
) -> Option<&'a generated::Future> {
    futures
        .iter()
        .filter(|future| {
            matches_futures_search_ticker(search_ticker, &future.ticker)
                && future.class_code.eq_ignore_ascii_case(SPBFUT_CLASS_CODE)
                && future.currency.eq_ignore_ascii_case(RUB_CURRENCY)
                && future
                    .last_trade_date
                    .as_ref()
                    .is_some_and(|date| date.seconds > now_unix_seconds)
        })
        .min_by_key(|future| {
            future
                .last_trade_date
                .as_ref()
                .map(|date| (date.seconds, date.nanos))
        })
}

#[cfg(feature = "sandbox-futures-tests")]
fn matches_futures_search_ticker(search_ticker: &str, ticker: &str) -> bool {
    let ticker = ticker.to_ascii_uppercase();
    let search_ticker = search_ticker.to_ascii_uppercase();
    if ticker == search_ticker {
        return true;
    }

    let Some(suffix) = ticker.strip_prefix(&search_ticker) else {
        return false;
    };

    let mut short_suffix = suffix.chars();
    let is_short_contract = matches!(
        short_suffix.next(),
        Some('F' | 'G' | 'H' | 'J' | 'K' | 'M' | 'N' | 'Q' | 'U' | 'V' | 'X' | 'Z')
    ) && short_suffix
        .next()
        .is_some_and(|character| character.is_ascii_digit())
        && short_suffix.all(|character| character.is_ascii_digit());

    let is_dated_contract = suffix
        .strip_prefix('-')
        .and_then(|expiry| expiry.split_once('.'))
        .is_some_and(|(month, year)| {
            month
                .parse::<u8>()
                .is_ok_and(|month| (1..=12).contains(&month))
                && (year.len() == 2 || year.len() == 4)
                && year.chars().all(|character| character.is_ascii_digit())
        });

    is_short_contract || is_dated_contract
}

#[cfg(feature = "sandbox-futures-tests")]
async fn discover_active_future(
    env: &SandboxEnv,
    clients: &mut Clients,
    search_ticker: &str,
) -> Result<InstrumentSpec> {
    let now_unix_seconds = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .context("system clock is before Unix epoch")?
        .as_secs()
        .try_into()
        .context("current Unix timestamp does not fit in i64")?;
    let response = call(
        "InstrumentsService.Futures",
        env,
        clients.instruments.futures(with_timeout(
            InstrumentsRequest {
                instrument_status: Some(InstrumentStatus::All as i32),
                ..InstrumentsRequest::default()
            },
            DEFAULT_REQUEST_TIMEOUT,
        )),
    )
    .await?;
    let matching_count = response
        .instruments
        .iter()
        .filter(|future| {
            matches_futures_search_ticker(search_ticker, &future.ticker)
                && future.class_code.eq_ignore_ascii_case(SPBFUT_CLASS_CODE)
                && future.currency.eq_ignore_ascii_case(RUB_CURRENCY)
        })
        .count();
    let future = select_active_future(&response.instruments, search_ticker, now_unix_seconds)
        .with_context(|| {
            format!(
                "T-Bank returned no unexpired RUB futures matching {search_ticker} in SPBFUT: catalogue_size={} matching_contracts={matching_count}",
                response.instruments.len()
            )
        })?;
    let ticker = future.ticker.clone();
    let class_code = future.class_code.clone();
    Ok(InstrumentSpec {
        env_value: format!("{ticker}_{class_code}.MOEX (auto-selected)"),
        ticker,
        class_code,
    })
}

/// Installs one test-wide subscriber so a failing case shows the real adapter diagnostics.
///
/// Without it the adapter's RPC failures and reconciliation warnings are dropped, leaving only
/// the harness's own assertion message. `RUST_LOG` overrides the default filter.
fn init_sandbox_tracing() {
    static INIT: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    INIT.get_or_init(|| {
        let _ = tracing_subscriber::fmt()
            .with_test_writer()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                    tracing_subscriber::EnvFilter::new("tbank_nt_community=warn,tbank.rpc=warn")
                }),
            )
            .try_init();
    });
}

fn sanitize_status(status: &Status, request_type: &str, env: &SandboxEnv) -> String {
    // Preserve numeric broker codes and a known local classification without echoing messages
    // or metadata that may contain credentials/account identity.
    let broker_code = status.message().parse::<u32>().ok();
    let quota_unknown = status
        .message()
        .starts_with("broker quota is unknown for RPC ");
    format!(
        "sandbox request failed: request_type={request_type} grpc_code={:?} broker_code={broker_code:?} quota_unknown={quota_unknown} token_present=true account_id_present={} endpoint_host=sandbox-invest-public-api.tbank.ru",
        status.code(),
        env.account_id.is_some()
    )
}

async fn call<T, F>(request_type: &str, env: &SandboxEnv, future: F) -> Result<T>
where
    F: Future<Output = std::result::Result<Response<T>, Status>>,
{
    future
        .await
        .map(Response::into_inner)
        .map_err(|status| anyhow!(sanitize_status(&status, request_type, env)))
}

async fn load_instrument(env: &SandboxEnv, clients: &mut Clients) -> Result<InstrumentMeta> {
    if env
        .instrument
        .class_code
        .eq_ignore_ascii_case(SPBFUT_CLASS_CODE)
    {
        let response = call(
            "InstrumentsService.FutureBy",
            env,
            clients.instruments.future_by(InstrumentRequest {
                id_type: InstrumentIdType::Ticker as i32,
                class_code: Some(env.instrument.class_code.clone()),
                id: env.instrument.ticker.clone(),
            }),
        )
        .await?;
        let future = response
            .instrument
            .context("FutureBy returned empty instrument")?;
        ensure!(
            !future.uid.is_empty(),
            "futures instrument_uid is empty for {}",
            env.instrument.env_value
        );
        ensure!(
            future.lot > 0,
            "futures lot must be positive for {}",
            env.instrument.env_value
        );
        ensure!(
            future.currency.eq_ignore_ascii_case(RUB_CURRENCY),
            "expected RUB futures, got currency={}",
            future.currency
        );
        let mut metadata = TbankInstrumentMetadata::from_future(&future)?;
        ensure!(
            metadata
                .initial_margin_rate_on_buy
                .is_some_and(|rate| rate > Decimal::ZERO)
                && metadata
                    .initial_margin_rate_on_sell
                    .is_some_and(|rate| rate > Decimal::ZERO),
            "FutureBy returned no positive initial-margin risk rates for {}",
            metadata.instrument_id
        );
        let margin = call(
            "InstrumentsService.GetFuturesMargin",
            env,
            clients.instruments.get_futures_margin(with_timeout(
                GetFuturesMarginRequest {
                    #[allow(deprecated)]
                    figi: String::new(),
                    instrument_id: future.uid.clone(),
                },
                DEFAULT_REQUEST_TIMEOUT,
            )),
        )
        .await?;
        metadata.update_futures_margin_contract(&margin)?;
        return sandbox_instrument_from_metadata(metadata);
    }

    let response = call(
        "InstrumentsService.ShareBy",
        env,
        clients.instruments.share_by(InstrumentRequest {
            id_type: InstrumentIdType::Ticker as i32,
            class_code: Some(env.instrument.class_code.clone()),
            id: env.instrument.ticker.clone(),
        }),
    )
    .await?;
    let share = response
        .instrument
        .context("ShareBy returned empty instrument")?;

    ensure!(
        !share.uid.is_empty(),
        "instrument_uid is empty for {}",
        env.instrument.env_value
    );
    ensure!(
        !share.figi.is_empty(),
        "figi is empty for {}",
        env.instrument.env_value
    );
    ensure!(
        share.lot > 0,
        "lot must be positive for {}",
        env.instrument.env_value
    );
    ensure!(
        share.currency.eq_ignore_ascii_case(RUB_CURRENCY),
        "expected RUB instrument, got currency={}",
        share.currency
    );
    let min_price_increment = quotation_to_decimal(
        share
            .min_price_increment
            .as_ref()
            .context("min_price_increment is missing")?,
    );
    ensure!(
        min_price_increment > Decimal::ZERO,
        "min_price_increment must be positive for {}",
        env.instrument.env_value
    );

    sandbox_instrument_from_metadata(TbankInstrumentMetadata::from_share(&share)?)
}

fn sandbox_instrument_from_metadata(metadata: TbankInstrumentMetadata) -> Result<InstrumentMeta> {
    ensure!(
        !metadata.instrument_uid.is_empty(),
        "instrument_uid is empty"
    );
    ensure!(metadata.lot > 0, "instrument lot must be positive");
    ensure!(
        metadata.min_price_increment > Decimal::ZERO,
        "instrument min_price_increment must be positive"
    );
    Ok(InstrumentMeta {
        ticker: metadata.ticker.clone(),
        class_code: metadata.class_code.clone(),
        instrument_uid: metadata.instrument_uid.clone(),
        figi: metadata.figi.clone(),
        position_uid: metadata.position_uid.clone(),
        lot: i32::try_from(metadata.lot)
            .with_context(|| format!("invalid instrument lot {}", metadata.lot))?,
        min_price_increment: metadata.min_price_increment,
        price_in_points: metadata.price_in_points,
        min_price_increment_amount: metadata.min_price_increment_amount,
        #[cfg(feature = "sandbox-futures-tests")]
        initial_margin_on_buy: metadata.initial_margin_on_buy,
        #[cfg(feature = "sandbox-futures-tests")]
        initial_margin_on_sell: metadata.initial_margin_on_sell,
        is_futures: metadata.price_in_points,
    })
}

fn adapter_instrument(instrument: &InstrumentMeta) -> Result<TbankInstrumentMetadata> {
    Ok(TbankInstrumentMetadata {
        instrument_id: format!("{}_{}.MOEX", instrument.ticker, instrument.class_code),
        ticker: instrument.ticker.clone(),
        class_code: instrument.class_code.clone(),
        figi: instrument.figi.clone(),
        instrument_uid: instrument.instrument_uid.clone(),
        position_uid: instrument.position_uid.clone(),
        lot: u32::try_from(instrument.lot)
            .with_context(|| format!("invalid lot {}", instrument.lot))?,
        min_price_increment: instrument.min_price_increment,
        currency: RUB_CURRENCY.to_string(),
        exchange: "MOEX".to_string(),
        price_precision: instrument.min_price_increment.normalize().scale(),
        quantity_precision: 0,
        price_in_points: instrument.price_in_points,
        min_price_increment_amount: instrument.min_price_increment_amount,
        ..Default::default()
    })
}

async fn sandbox_execution_client_with_trading(
    env: &SandboxEnv,
    account_id: &str,
    enable_trading: bool,
) -> Result<SandboxExecutionHarness> {
    init_sandbox_tracing();
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(sender);
    let (data_sender, data_events) = tokio::sync::mpsc::unbounded_channel();
    replace_data_event_sender(data_sender);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let mut client = TbankExecutionClient::new(
        execution_core(account_id, cache.clone()),
        TbankExecutionClientConfig {
            environment: TbankEnvironment::Sandbox,
            token: Some(env.token.as_ref().clone()),
            account_id: Some(account_id.to_string()),
            endpoint: Some(SANDBOX_ENDPOINT.to_string()),
            enable_trading,
            ..TbankExecutionClientConfig::default()
        },
    );
    let setup = AssertUnwindSafe(async {
        ExecutionClient::start(&mut client)?;
        let mut receiver = receiver;
        let initial_account_state = {
            // The production ExecutionEngine applies this event to the shared cache while connect
            // waits for readiness. This direct-client harness must perform the same boundary step.
            let connect = ExecutionClient::connect(&mut client);
            tokio::pin!(connect);
            // The stream can publish before the startup RPC. Keep applying account
            // events until the client has seen its own snapshot in the cache.
            let mut latest = None;
            loop {
                tokio::select! {
                    result = &mut connect => {
                        result?;
                        break latest.context("execution client connected before publishing initial AccountState")?;
                    }
                    event = receiver.recv() => {
                        let event = event.context("execution event channel closed during connect")?;
                        if let ExecutionEvent::Account(state) = event {
                            cache.borrow_mut().update_account_state(&state)?;
                            latest = Some(state);
                        }
                    }
                }
            }
        };
        Ok::<_, anyhow::Error>((receiver, initial_account_state))
    })
    .catch_unwind()
    .await;
    let (receiver, initial_account_state) = match setup {
        Ok(Ok(setup)) => setup,
        Ok(Err(setup_error)) => {
            let cleanup = disconnect_execution_client(&mut client).await;
            return finish_with_cleanup(Ok(Err(setup_error)), cleanup).await;
        }
        Err(panic) => {
            if let Err(cleanup_error) = disconnect_execution_client(&mut client).await {
                eprintln!("execution client setup drain after panic failed: {cleanup_error:#}");
            }
            std::panic::resume_unwind(panic);
        }
    };
    Ok(SandboxExecutionHarness {
        client,
        events: receiver,
        _data_events: data_events,
        initial_account_state,
    })
}

struct SandboxExecutionHarness {
    client: TbankExecutionClient,
    events: tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    _data_events: tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
    initial_account_state: AccountState,
}

#[derive(Default)]
struct SandboxExecutionClients {
    clients: Vec<SandboxExecutionHarness>,
}

impl SandboxExecutionClients {
    async fn connect(
        &mut self,
        env: &SandboxEnv,
        account_id: &str,
        enable_trading: bool,
    ) -> Result<&mut SandboxExecutionHarness> {
        self.clients
            .push(sandbox_execution_client_with_trading(env, account_id, enable_trading).await?);
        Ok(self
            .clients
            .last_mut()
            .expect("execution client was just added"))
    }

    async fn disconnect_all(&mut self) -> Result<()> {
        let mut errors = Vec::new();
        for (index, client) in self.clients.iter_mut().enumerate().rev() {
            if let Err(error) = client.disconnect().await {
                errors.push(format!("client {index}: {error:#}"));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(anyhow!(
                "failed to drain sandbox execution clients: {}",
                errors.join("; ")
            ))
        }
    }
}

async fn disconnect_execution_client(client: &mut TbankExecutionClient) -> Result<()> {
    let cleanup = AssertUnwindSafe(async {
        ExecutionClient::disconnect(client).await?;
        client.drain_mutating_operations().await.context(
            "refusing sandbox mutation cleanup before admitted broker operations resolve",
        )?;
        ExecutionClient::dispose(client)
            .context("refusing sandbox mutation cleanup before broker operations are resolved")?;
        Ok::<(), anyhow::Error>(())
    })
    .catch_unwind()
    .await;
    match cleanup {
        Ok(result) => result,
        Err(_) => Err(anyhow!("execution client drain or dispose panicked")),
    }
}

impl SandboxExecutionHarness {
    async fn submit(&mut self, command: SubmitOrder) -> Result<NautilusSubmitOutcome> {
        submit_through_nautilus(&self.client, &mut self.events, command).await
    }

    async fn disconnect(&mut self) -> Result<()> {
        disconnect_execution_client(&mut self.client).await
    }
}

fn submit_command(
    instrument: &TbankInstrumentMetadata,
    side: OrderSide,
    order_type: OrderType,
    time_in_force: TimeInForce,
    price: Option<Decimal>,
    trigger_price: Option<Decimal>,
    lots: i64,
) -> Result<SubmitOrder> {
    let ts_init = UnixNanos::from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos() as u64,
    );
    let trader_id = TraderId::from("SANDBOX-TESTER");
    let strategy_id = StrategyId::from("SANDBOX-ACCEPTANCE");
    let instrument_id = InstrumentId::from(instrument.instrument_id.as_str());
    let client_order_id = ClientOrderId::from(order_request_id().as_str());
    let mut builder = OrderTestBuilder::new(order_type);
    builder
        .trader_id(trader_id)
        .strategy_id(strategy_id)
        .instrument_id(instrument_id)
        .client_order_id(client_order_id)
        .side(side)
        .quantity(Quantity::from_decimal(
            Decimal::from(instrument.lot) * Decimal::from(lots),
        )?)
        .time_in_force(time_in_force)
        .ts_init(ts_init);
    if let Some(price) = price {
        builder.price(Price::from_decimal(price)?);
    }
    if let Some(trigger_price) = trigger_price {
        builder
            .trigger_price(Price::from_decimal(trigger_price)?)
            .trigger_type(TriggerType::LastPrice);
    }
    let order = builder.build();
    Ok(SubmitOrder::from_order(
        &order,
        trader_id,
        None,
        None,
        UUID4::new(),
        ts_init,
    ))
}

fn execution_event_kind(event: &ExecutionEvent) -> &'static str {
    match event {
        ExecutionEvent::Order(_) => "order",
        ExecutionEvent::OrderSubmittedBatch(_) => "order_submitted_batch",
        ExecutionEvent::OrderAcceptedBatch(_) => "order_accepted_batch",
        ExecutionEvent::OrderCanceledBatch(_) => "order_canceled_batch",
        ExecutionEvent::Report(ExecutionReport::Order(_)) => "order_report",
        ExecutionEvent::Report(ExecutionReport::Fill(_)) => "fill_report",
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _)) => "order_with_fills_report",
        ExecutionEvent::Report(ExecutionReport::Position(_)) => "position_report",
        ExecutionEvent::Report(ExecutionReport::MassStatus(_)) => "mass_status_report",
        ExecutionEvent::Account(_) => "account",
        ExecutionEvent::Data(_) => "data",
    }
}

async fn recv_execution_event_matching<F>(
    receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    description: &str,
    predicate: F,
) -> Result<ExecutionEvent>
where
    F: Fn(&ExecutionEvent) -> bool,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut seen = Vec::new();
    loop {
        tokio::select! {
            event = receiver.recv() => {
                let event = event.context("Nautilus execution event channel closed")?;
                if predicate(&event) {
                    return Ok(event);
                }
                seen.push(execution_event_kind(&event));
            }
            () = tokio::time::sleep_until(deadline) => {
                bail!("timed out waiting for {description}; seen_event_kinds={seen:?}");
            }
        }
    }
}

/// Contract-correct result of submitting an order through the Nautilus client.
///
/// An ambiguous submit must never emit a terminal event, so the adapter settles it as unresolved
/// or definitively absent and keeps the request identity for reconciliation. The harness treats
/// that as a legitimate outcome instead of waiting for an event the contract forbids. A transient
/// stage is not an outcome: it only means the adapter is still reconciling. A venue rejection is a
/// definitive answer and is surfaced with the venue's own reason.
enum NautilusSubmitOutcome {
    Report(Box<OrderStatusReport>),
    Settled(TbankUnresolvedSubmit),
    Rejected(String),
}

impl NautilusSubmitOutcome {
    fn expect_report(self, context: &str) -> Result<OrderStatusReport> {
        match self {
            Self::Report(report) => Ok(*report),
            Self::Settled(pending) => bail!(
                "{context}: T-Bank submit settled without a broker report (stage={:?}, \
                 attempts={}) and the adapter keeps the request identity for reconciliation",
                pending.stage,
                pending.attempts
            ),
            Self::Rejected(reason) => bail!("{context}: Nautilus submit was rejected: {reason}"),
        }
    }
}

/// Fails a mutating sandbox case if the submit has no broker-confirmed outcome.
fn settled_submit_error(context: &str, pending: &TbankUnresolvedSubmit) -> anyhow::Error {
    let outcome_detail = match pending.stage {
        TbankPendingSubmitStage::Unresolved => "the broker may still have an active order",
        TbankPendingSubmitStage::DefinitivelyAbsent => {
            "the broker guarantees this request cannot later resolve to an accepted order"
        }
        _ => "the submit has no terminal broker report",
    };
    anyhow!(
        "{context}: T-Bank submit settled without a broker report (client_order_id={}, \
         instrument_id={}, stage={:?}, attempts={}); {outcome_detail}",
        pending.client_order_id,
        pending.instrument_id,
        pending.stage,
        pending.attempts
    )
}

/// Classifies an execution event for `client_order_id` as a terminal submit outcome.
///
/// A venue rejection can arrive after `Submitted`, so the wait must keep watching for it: it is a
/// real outcome, and reporting it as a timeout would hide the venue's reason.
fn submit_outcome_from_event(
    event: ExecutionEvent,
    client_order_id: ClientOrderId,
) -> Option<NautilusSubmitOutcome> {
    match event {
        ExecutionEvent::Report(ExecutionReport::Order(report))
        | ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, _))
            if report.client_order_id == Some(client_order_id) =>
        {
            Some(NautilusSubmitOutcome::Report(report))
        }
        ExecutionEvent::Order(OrderEventAny::Rejected(rejected))
            if rejected.client_order_id == client_order_id =>
        {
            Some(NautilusSubmitOutcome::Rejected(rejected.reason.to_string()))
        }
        _ => None,
    }
}

async fn submit_through_nautilus(
    client: &TbankExecutionClient,
    receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    command: SubmitOrder,
) -> Result<NautilusSubmitOutcome> {
    let client_order_id = command.client_order_id;
    ExecutionClient::submit_order(client, command)?;
    let submitted = recv_execution_event_matching(receiver, "Nautilus submit outcome", |event| {
        matches!(
            event,
            ExecutionEvent::Order(OrderEventAny::Submitted(submitted))
                if submitted.client_order_id == client_order_id
        ) || matches!(
            event,
            ExecutionEvent::Order(OrderEventAny::Rejected(rejected))
                if rejected.client_order_id == client_order_id
        )
    })
    .await?;
    if let ExecutionEvent::Order(OrderEventAny::Rejected(event)) = submitted {
        bail!("Nautilus submit was rejected: {}", event.reason);
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        // A queued broker report wins over the snapshot: it resolves the same submit and clears the
        // adapter's unresolved stage.
        while let Ok(event) = receiver.try_recv() {
            if let Some(outcome) = submit_outcome_from_event(event, client_order_id) {
                return Ok(outcome);
            }
        }
        // Only a settled stage is an outcome: `Submitted`/`Unknown` still mean the adapter is
        // reconciling, so keep waiting for the broker report or the terminal transition.
        if let Some(pending) = client.unresolved_submits().into_iter().find(|pending| {
            pending.client_order_id == client_order_id.as_str()
                && matches!(
                    pending.stage,
                    TbankPendingSubmitStage::Unresolved
                        | TbankPendingSubmitStage::DefinitivelyAbsent
                )
        }) {
            return Ok(NautilusSubmitOutcome::Settled(pending));
        }
        tokio::select! {
            event = receiver.recv() => {
                let event = event.context("Nautilus execution event channel closed")?;
                if let Some(outcome) = submit_outcome_from_event(event, client_order_id) {
                    return Ok(outcome);
                }
            }
            () = tokio::time::sleep_until(deadline) => {
                bail!(
                    "timed out waiting for a Nautilus order report, a venue rejection, or an \
                     unresolved submit transition for {client_order_id}"
                );
            }
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
}

async fn cancel_through_nautilus(
    client: &TbankExecutionClient,
    report: &OrderStatusReport,
) -> Result<OrderStatusReport> {
    let client_order_id = report
        .client_order_id
        .context("order report has no client_order_id")?;
    ExecutionClient::cancel_order(
        client,
        CancelOrder::new(
            TraderId::from("SANDBOX-TESTER"),
            None,
            StrategyId::from("SANDBOX-ACCEPTANCE"),
            report.instrument_id,
            client_order_id,
            Some(report.venue_order_id),
            UUID4::new(),
            UnixNanos::from(1),
            None,
            None,
        ),
    )?;

    timeout(Duration::from_secs(30), async {
        loop {
            let current = ExecutionClient::generate_order_status_report(
                client,
                &GenerateOrderStatusReport::new(
                    UUID4::new(),
                    UnixNanos::from(1),
                    Some(report.instrument_id),
                    Some(client_order_id),
                    Some(report.venue_order_id),
                    None,
                    None,
                ),
            )
            .await?
            .context("cancelled order disappeared from Nautilus status report")?;
            if current.order_status == OrderStatus::Canceled {
                return Ok(current);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .context("timed out waiting for Nautilus canceled status")?
}

async fn last_price(
    env: &SandboxEnv,
    clients: &mut Clients,
    instrument_id: &str,
) -> Result<Decimal> {
    let response = call(
        "MarketDataService.GetLastPrices",
        env,
        clients.market_data.get_last_prices(GetLastPricesRequest {
            figi: Vec::new(),
            instrument_id: vec![instrument_id.to_string()],
            last_price_type: LastPriceType::LastPriceUnspecified as i32,
            instrument_status: None,
        }),
    )
    .await?;
    let price = response
        .last_prices
        .first()
        .and_then(|price| price.price.as_ref())
        .context("GetLastPrices returned no price")?;
    Ok(quotation_to_decimal(price))
}

async fn trading_status(
    env: &SandboxEnv,
    clients: &mut Clients,
    instrument_uid: &str,
) -> Result<generated::GetTradingStatusResponse> {
    call(
        "MarketDataService.GetTradingStatus",
        env,
        clients
            .market_data
            .get_trading_status(GetTradingStatusRequest {
                figi: None,
                instrument_id: Some(instrument_uid.to_string()),
            }),
    )
    .await
}

async fn require_sandbox_order_availability(
    env: &SandboxEnv,
    clients: &mut Clients,
    instrument: &InstrumentMeta,
    require_market: bool,
    test_name: &str,
) -> Result<bool> {
    let status = trading_status(env, clients, &instrument.instrument_uid).await?;
    let trading_status = SecurityTradingStatus::try_from(status.trading_status)
        .unwrap_or(SecurityTradingStatus::Unspecified);
    let order_flag = if require_market {
        status.market_order_available_flag
    } else {
        status.limit_order_available_flag
    };
    let trading_session_open = matches!(
        trading_status,
        SecurityTradingStatus::NormalTrading | SecurityTradingStatus::DealerNormalTrading
    );
    if status.api_trade_available_flag && order_flag && trading_session_open {
        return Ok(true);
    }
    eprintln!(
        "skipping {test_name}: sandbox instrument {} is not currently orderable; trading_status={trading_status:?} api_trade_available={} limit_available={} market_available={}",
        env.instrument.env_value,
        status.api_trade_available_flag,
        status.limit_order_available_flag,
        status.market_order_available_flag
    );
    Ok(false)
}

async fn rub_balance(env: &SandboxEnv, clients: &mut Clients, account_id: &str) -> Result<Decimal> {
    let response = call(
        "SandboxService.GetSandboxPositions",
        env,
        clients.sandbox.get_sandbox_positions(PositionsRequest {
            account_id: account_id.to_string(),
        }),
    )
    .await?;
    Ok(response
        .money
        .iter()
        .filter(|money| money.currency.eq_ignore_ascii_case(RUB_CURRENCY))
        .map(money_value_to_decimal)
        .sum())
}

async fn ensure_rub_balance(
    env: &SandboxEnv,
    clients: &mut Clients,
    account_id: &str,
    required: Decimal,
) -> Result<()> {
    let mut balance = rub_balance(env, clients, account_id).await?;
    if balance >= required {
        return Ok(());
    }

    let Some(pay_in) = env.pay_in_rub else {
        bail!(
            "insufficient RUB balance for sandbox order: required={} balance={} token_present=true account_id_present=true endpoint_host=sandbox-invest-public-api.tbank.ru; set {} to top up",
            required,
            balance,
            SANDBOX_PAY_IN_RUB_ENV
        );
    };

    ensure!(
        pay_in > Decimal::ZERO,
        "{} must be positive when set",
        SANDBOX_PAY_IN_RUB_ENV
    );
    call(
        "SandboxService.SandboxPayIn",
        env,
        clients.sandbox.sandbox_pay_in(SandboxPayInRequest {
            account_id: account_id.to_string(),
            amount: Some(decimal_to_money_value(RUB_CURRENCY, pay_in)?),
        }),
    )
    .await?;
    balance = rub_balance(env, clients, account_id).await?;
    ensure!(
        balance >= required,
        "RUB balance is still insufficient after pay-in: required={} balance={}",
        required,
        balance
    );
    Ok(())
}

#[cfg(feature = "sandbox-futures-tests")]
fn futures_initial_margin(instrument: &InstrumentMeta, side: OrderSide) -> Result<Decimal> {
    ensure!(instrument.is_futures, "expected a futures instrument");
    let margin = match side {
        OrderSide::Buy => instrument.initial_margin_on_buy,
        OrderSide::Sell => instrument.initial_margin_on_sell,
    }
    .with_context(|| {
        format!(
            "FutureBy returned no initial margin for {} {:?}",
            instrument.ticker, side
        )
    })?;
    ensure!(
        margin > Decimal::ZERO,
        "initial margin must be positive for {} {:?}",
        instrument.ticker,
        side
    );
    Ok(margin)
}

#[cfg(feature = "sandbox-futures-tests")]
fn sandbox_operations_futures_trade_price_to_points(
    value: &generated::MoneyValue,
    instrument: &InstrumentMeta,
) -> Result<Decimal> {
    let tick_amount = instrument
        .min_price_increment_amount
        .context("futures metadata has no min price increment amount")?;
    futures_currency_to_points_without_tick_validation(
        money_value_to_decimal(value),
        instrument.min_price_increment,
        tick_amount,
    )
    .map_err(Into::into)
}

#[cfg(feature = "sandbox-futures-tests")]
fn ensure_futures_stop_wire_price(stop: &generated::StopOrder, expected: Decimal) -> Result<()> {
    let stop_price = stop
        .stop_price
        .as_ref()
        .context("sandbox futures stop order has no broker stop price")?;
    // GetSandboxStopOrders returns futures stop prices in points. Keep this
    // separate from GetSandboxOperations, whose legacy trade prices are
    // currency-valued and are normalized by the helper below.
    let actual = money_value_to_decimal(stop_price);
    ensure!(
        actual == expected,
        "sandbox futures stop wire price did not normalize to points: expected={expected} actual={actual}"
    );
    Ok(())
}

#[cfg(feature = "sandbox-futures-tests")]
fn sandbox_operations_trade_prices_in_points(
    operations: &generated::OperationsResponse,
    instrument: &InstrumentMeta,
) -> Result<Vec<Decimal>> {
    let mut prices = Vec::new();
    for operation in &operations.operations {
        for trade in &operation.trades {
            let price = trade
                .price
                .as_ref()
                .context("sandbox futures operation trade has no price")?;
            prices.push(sandbox_operations_futures_trade_price_to_points(
                price, instrument,
            )?);
        }
    }
    Ok(prices)
}

fn floor_to_tick(value: Decimal, tick: Decimal) -> Result<Decimal> {
    ensure!(tick > Decimal::ZERO, "tick must be positive");
    let units = (value / tick).floor();
    Ok((units * tick).max(tick).normalize())
}

fn ceil_to_tick(value: Decimal, tick: Decimal) -> Result<Decimal> {
    ensure!(tick > Decimal::ZERO, "tick must be positive");
    let units = (value / tick).ceil();
    Ok((units * tick).max(tick).normalize())
}

fn order_request_id() -> String {
    Uuid::new_v4().to_string()
}

fn current_test_unix_nanos() -> UnixNanos {
    UnixNanos::from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system time before unix epoch")
            .as_nanos() as u64,
    )
}

fn recent_history_start() -> UnixNanos {
    UnixNanos::from(
        current_test_unix_nanos()
            .as_u64()
            .saturating_sub(60 * 60 * 1_000_000_000),
    )
}

fn sandbox_fill_history_start() -> UnixNanos {
    // Keep unrelated older sandbox operations without query-local order identity out of this
    // round-trip report assertion.
    UnixNanos::from(
        current_test_unix_nanos()
            .as_u64()
            .saturating_sub(30 * 1_000_000_000),
    )
}

async fn wait_for_order_reports(
    client: &TbankExecutionClient,
    instrument_id: InstrumentId,
    start: UnixNanos,
    predicate: impl Fn(&[OrderStatusReport]) -> bool,
) -> Result<Vec<OrderStatusReport>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut seen = Vec::new();
    loop {
        let reports = ExecutionClient::generate_order_status_reports(
            client,
            &GenerateOrderStatusReports::new(
                UUID4::new(),
                current_test_unix_nanos(),
                false,
                Some(instrument_id),
                Some(start),
                None,
                None,
                None,
            ),
        )
        .await?;
        for report in reports {
            if !seen
                .iter()
                .any(|seen: &OrderStatusReport| seen.venue_order_id == report.venue_order_id)
            {
                seen.push(report);
            }
        }
        if predicate(&seen) {
            return Ok(seen);
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for expected Nautilus order reports; seen_semantics={:?}",
            seen.iter()
                .map(|report| (report.order_type, report.order_side, report.order_status))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn wait_for_position_report(
    client: &TbankExecutionClient,
    instrument_id: InstrumentId,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let reports = ExecutionClient::generate_position_status_reports(
            client,
            &GeneratePositionStatusReports::new(
                UUID4::new(),
                current_test_unix_nanos(),
                Some(instrument_id),
                None,
                None,
                None,
                None,
            ),
        )
        .await?;
        if reports
            .iter()
            .any(|report| report.instrument_id == instrument_id)
        {
            return Ok(());
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Nautilus position report"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn wait_for_fill_reports(
    client: &TbankExecutionClient,
    instrument_id: InstrumentId,
    venue_order_ids: &[VenueOrderId],
    start: UnixNanos,
    predicate: impl Fn(&[FillReport]) -> bool,
) -> Result<Vec<FillReport>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut seen = Vec::new();
    loop {
        for venue_order_id in venue_order_ids {
            let reports = ExecutionClient::generate_fill_reports(
                client,
                GenerateFillReports::new(
                    UUID4::new(),
                    current_test_unix_nanos(),
                    Some(instrument_id),
                    Some(*venue_order_id),
                    Some(start),
                    None,
                    None,
                    None,
                ),
            )
            .await?;
            for report in reports {
                if !seen.iter().any(|seen: &FillReport| {
                    seen.venue_order_id == report.venue_order_id && seen.trade_id == report.trade_id
                }) {
                    seen.push(report);
                }
            }
        }
        if predicate(&seen) {
            return Ok(seen);
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for expected Nautilus fill reports; seen_sides={:?}",
            seen.iter()
                .map(|report| report.order_side)
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn wait_for_mass_order_report(
    client: &TbankExecutionClient,
    predicate: impl Fn(&[OrderStatusReport]) -> bool,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut seen = Vec::new();
    loop {
        let status = ExecutionClient::generate_mass_status(client, Some(60))
            .await?
            .context("Nautilus mass status was not generated")?;
        for report in status.order_reports().into_values() {
            if !seen
                .iter()
                .any(|seen: &OrderStatusReport| seen.venue_order_id == report.venue_order_id)
            {
                seen.push(report);
            }
        }
        if predicate(&seen) {
            return Ok(());
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for expected Nautilus mass-status order report"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn timestamp_now_minus(seconds: i64) -> Timestamp {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system time before unix epoch");
    Timestamp {
        seconds: now.as_secs() as i64 - seconds,
        nanos: now.subsec_nanos() as i32,
    }
}

fn timestamp_now() -> Timestamp {
    timestamp_now_minus(0)
}

fn timestamp_plus_seconds(timestamp: &Timestamp, seconds: i64) -> Timestamp {
    Timestamp {
        seconds: timestamp.seconds + seconds,
        nanos: timestamp.nanos,
    }
}

/// Never retries a mutation. A failed/ambiguous submission keeps its request ID for diagnosis.
struct SandboxTestAccount {
    env: SandboxEnv,
    clients: Clients,
    id: String,
    name: String,
    unresolved: HashSet<String>,
}

impl SandboxTestAccount {
    fn submission_result<T>(
        &mut self,
        result: std::result::Result<Response<T>, Status>,
        request_id: &str,
        operation: &str,
    ) -> Result<T> {
        if result.as_ref().is_err_and(|s| {
            matches!(
                s.code(),
                tonic::Code::InvalidArgument
                    | tonic::Code::Unauthenticated
                    | tonic::Code::PermissionDenied
                    | tonic::Code::Unimplemented
            )
        }) {
            // These authoritative rejections cannot create an order. Transport/timeouts and
            // other statuses stay unresolved; cleanup must preserve the account for inspection.
            self.unresolved.remove(request_id);
        }
        result
            .map(Response::into_inner)
            .map_err(|status| anyhow!(sanitize_status(&status, operation, &self.env)))
            .with_context(|| format!("submit_request_id={request_id}"))
    }
    async fn open(label: &str) -> Result<Self> {
        // Credentials AND the configured account must work before provisioning a test account.
        require_sandbox_preflight().await?;
        let (mut env, mut clients) = sandbox_context().await?;
        let name = format!("sandbox-{label}-{}", Uuid::new_v4());
        let response = call(
            "SandboxService.OpenSandboxAccount",
            &env,
            clients.sandbox.open_sandbox_account(with_timeout(
                generated::OpenSandboxAccountRequest {
                    name: Some(name.clone()),
                },
                DEFAULT_REQUEST_TIMEOUT,
            )),
        )
        .await?;
        ensure!(
            !response.account_id.is_empty(),
            "OpenSandboxAccount returned no account identity"
        );
        let id = response.account_id;
        env.account_id = Some(id.clone());
        Ok(Self {
            env,
            clients,
            id,
            name,
            unresolved: HashSet::new(),
        })
    }

    async fn fund(&mut self, amount: Decimal) -> Result<()> {
        call(
            "SandboxService.SandboxPayIn",
            &self.env,
            self.clients.sandbox.sandbox_pay_in(with_timeout(
                generated::SandboxPayInRequest {
                    account_id: self.id.clone(),
                    amount: Some(decimal_to_money_value(RUB_CURRENCY, amount)?),
                },
                DEFAULT_REQUEST_TIMEOUT,
            )),
        )
        .await?;
        Ok(())
    }

    async fn orders(&mut self) -> Result<Vec<generated::OrderState>> {
        Ok(call(
            "SandboxService.GetSandboxOrders",
            &self.env,
            self.clients.sandbox.get_sandbox_orders(with_timeout(
                generated::GetOrdersRequest {
                    account_id: self.id.clone(),
                    advanced_filters: None,
                },
                DEFAULT_REQUEST_TIMEOUT,
            )),
        )
        .await?
        .orders)
    }

    async fn state(
        &mut self,
        id: &str,
        kind: generated::OrderIdType,
        date: Option<Timestamp>,
    ) -> Result<generated::OrderState> {
        let deadline = tokio::time::Instant::now() + SANDBOX_RPC_SETTLE_TIMEOUT;
        loop {
            let result = self
                .clients
                .sandbox
                .get_sandbox_order_state(with_timeout(
                    generated::GetOrderStateRequest {
                        account_id: self.id.clone(),
                        order_id: id.to_string(),
                        order_id_type: Some(kind as i32),
                        price_type: generated::PriceType::Currency as i32,
                        order_date: date,
                    },
                    DEFAULT_REQUEST_TIMEOUT,
                ))
                .await;
            match result {
                Ok(response) => return Ok(response.into_inner()),
                Err(status)
                    if status.code() == tonic::Code::NotFound
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(SANDBOX_RPC_POLL_INTERVAL).await;
                }
                Err(status) => {
                    return Err(anyhow!(sanitize_status(
                        &status,
                        "SandboxService.GetSandboxOrderState",
                        &self.env
                    )))
                    .with_context(|| format!("order_lookup_id={id} id_type={kind:?}"));
                }
            }
        }
    }

    async fn submit(
        &mut self,
        instrument: &str,
        direction: generated::OrderDirection,
        price: Option<Decimal>,
        asynchronous: bool,
        info: &str,
    ) -> Result<generated::OrderState> {
        let request_id = order_request_id();
        self.unresolved.insert(request_id.clone());
        let request = generated::PostOrderRequest {
            account_id: self.id.clone(),
            instrument_id: instrument.to_string(),
            quantity: 1,
            direction: direction as i32,
            order_type: if price.is_some() {
                generated::OrderType::Limit
            } else {
                generated::OrderType::Market
            } as i32,
            price: price.map(decimal_to_quotation).transpose()?,
            order_id: request_id.clone(),
            // Explicit DAY is rejected for DFA (30254). The unspecified value defaults to DAY
            // for ordinary shares, so the same fixture can leave this optional parameter unset.
            time_in_force: generated::TimeInForceType::TimeInForceUnspecified as i32,
            price_type: generated::PriceType::Currency as i32,
            client_info: Some(info.to_string()),
            ..Default::default()
        };
        if asynchronous {
            let result = self
                .clients
                .sandbox
                .post_sandbox_order_async(with_timeout(
                    generated::PostOrderAsyncRequest {
                        account_id: request.account_id,
                        instrument_id: request.instrument_id,
                        quantity: request.quantity,
                        direction: request.direction,
                        order_type: request.order_type,
                        price: request.price,
                        order_id: request.order_id,
                        time_in_force: None,
                        price_type: Some(request.price_type),
                        client_info: request.client_info,
                        ..Default::default()
                    },
                    DEFAULT_REQUEST_TIMEOUT,
                ))
                .await;
            let response = self.submission_result(
                result,
                &request_id,
                "SandboxService.PostSandboxOrderAsync",
            )?;
            ensure!(
                response.order_request_id == request_id,
                "async response lost request ID {request_id}"
            );
        } else {
            let result = self
                .clients
                .sandbox
                .post_sandbox_order(with_timeout(request, DEFAULT_REQUEST_TIMEOUT))
                .await;
            let response =
                self.submission_result(result, &request_id, "SandboxService.PostSandboxOrder")?;
            ensure!(
                !response.order_id.is_empty(),
                "submit returned no order ID: request_id={request_id}"
            );
        }
        let deadline = tokio::time::Instant::now() + SANDBOX_RPC_SETTLE_TIMEOUT;
        loop {
            let state = self
                .state(&request_id, generated::OrderIdType::Request, None)
                .await?;
            self.unresolved.remove(&request_id);
            let status =
                generated::OrderExecutionReportStatus::try_from(state.execution_report_status)?;
            ensure!(
                status != generated::OrderExecutionReportStatus::ExecutionReportStatusRejected,
                "broker rejected request_id={request_id} order_id={}",
                state.order_id
            );
            if price.is_some() {
                ensure!(
                    state.lots_executed == 0
                        && status
                            == generated::OrderExecutionReportStatus::ExecutionReportStatusNew,
                    "limit fixture did not rest: request_id={request_id} order_id={} status={status:?} executed={}",
                    state.order_id,
                    state.lots_executed
                );
                return Ok(state);
            }
            if status == generated::OrderExecutionReportStatus::ExecutionReportStatusFill {
                ensure!(
                    state.lots_executed == 1,
                    "market order did not fill one lot: request_id={request_id}"
                );
                return Ok(state);
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "market fill timeout: request_id={request_id} order_id={}",
                state.order_id
            );
            tokio::time::sleep(SANDBOX_RPC_POLL_INTERVAL).await;
        }
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        call(
            "SandboxService.CancelSandboxOrder",
            &self.env,
            self.clients.sandbox.cancel_sandbox_order(with_timeout(
                generated::CancelOrderRequest {
                    account_id: self.id.clone(),
                    order_id: order_id.to_string(),
                    order_id_type: Some(generated::OrderIdType::Exchange as i32),
                },
                DEFAULT_REQUEST_TIMEOUT,
            )),
        )
        .await?;
        Ok(())
    }

    async fn cancel_orders(&mut self, mut request: generated::CancelOrdersRequest) -> Result<()> {
        ensure!(
            request.account_id.is_empty() || request.account_id == self.id,
            "cancellation request targets a different sandbox account"
        );
        request.account_id = self.id.clone();
        if request.idempotency_key.is_empty() {
            request.idempotency_key = order_request_id();
        }
        let key = request.idempotency_key.clone();
        let response = call(
            "SandboxService.CancelSandboxOrders",
            &self.env,
            self.clients
                .sandbox
                .cancel_sandbox_orders(with_timeout(request, DEFAULT_REQUEST_TIMEOUT)),
        )
        .await
        .with_context(|| format!("cancel_request_id={key}"))?;
        ensure!(
            response.order_request_id == key,
            "CancelSandboxOrders lost idempotency key {key}"
        );
        Ok(())
    }

    async fn expect_active(&mut self, expected: &[&str]) -> Result<()> {
        let expected: HashSet<_> = expected.iter().copied().collect();
        let deadline = tokio::time::Instant::now() + SANDBOX_RPC_SETTLE_TIMEOUT;
        loop {
            let orders = self.orders().await?;
            let actual: HashSet<_> = orders.iter().map(|o| o.order_id.as_str()).collect();
            if actual == expected {
                return Ok(());
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "active order set mismatch: expected={expected:?} actual={actual:?}"
            );
            tokio::time::sleep(SANDBOX_RPC_POLL_INTERVAL).await;
        }
    }

    async fn stops(&mut self) -> Result<Vec<generated::StopOrder>> {
        Ok(call(
            "SandboxService.GetSandboxStopOrders",
            &self.env,
            self.clients.sandbox.get_sandbox_stop_orders(with_timeout(
                generated::GetStopOrdersRequest {
                    account_id: self.id.clone(),
                    status: StopOrderStatusOption::StopOrderStatusActive as i32,
                    ..Default::default()
                },
                DEFAULT_REQUEST_TIMEOUT,
            )),
        )
        .await?
        .stop_orders)
    }

    async fn assert_flat(&mut self) -> Result<()> {
        let positions = call(
            "SandboxService.GetSandboxPositions",
            &self.env,
            self.clients.sandbox.get_sandbox_positions(with_timeout(
                PositionsRequest {
                    account_id: self.id.clone(),
                },
                DEFAULT_REQUEST_TIMEOUT,
            )),
        )
        .await?;
        ensure!(
            !positions.limits_loading_in_progress,
            "sandbox position limits still loading"
        );
        ensure!(
            positions
                .securities
                .iter()
                .all(|p| p.balance == 0 && p.blocked == 0)
                && positions
                    .futures
                    .iter()
                    .all(|p| p.balance == 0 && p.blocked == 0)
                && positions
                    .options
                    .iter()
                    .all(|p| p.balance == 0 && p.blocked == 0),
            "test account has a residual position; preserved for reconciliation"
        );
        Ok(())
    }

    async fn finish(
        mut self,
        body: std::result::Result<Result<()>, Box<dyn std::any::Any + Send>>,
    ) -> Result<()> {
        let cleanup = async {
            // This account belongs entirely to the test. Avoid requiring bulk cancellation when
            // the scenario has already canceled every ordinary order individually.
            if !self.orders().await?.is_empty() {
                self.cancel_orders(generated::CancelOrdersRequest::default())
                    .await?;
            }
            self.expect_active(&[]).await?;
            ensure!(
                self.unresolved.is_empty(),
                "unresolved submit request IDs: {:?}",
                self.unresolved
            );
            ensure!(
                self.stops().await?.is_empty(),
                "test account has residual active stops"
            );
            self.assert_flat().await?;
            call(
                "SandboxService.CloseSandboxAccount",
                &self.env,
                self.clients.sandbox.close_sandbox_account(with_timeout(
                    generated::CloseSandboxAccountRequest {
                        account_id: self.id.clone(),
                    },
                    DEFAULT_REQUEST_TIMEOUT,
                )),
            )
            .await?;
            Ok(())
        }
        .await;
        if cleanup.is_err() {
            // A name is a generated test label, never a broker account identifier.
            eprintln!(
                "SANDBOX_ACCOUNT_PRESERVED name={} unresolved_request_ids={:?}",
                self.name, self.unresolved
            );
        }
        finish_with_cleanup(body, cleanup).await
    }
}

async fn funded_share_fixture(
    account: &mut SandboxTestAccount,
) -> Result<(InstrumentMeta, Decimal)> {
    let instrument = load_instrument(&account.env, &mut account.clients).await?;
    ensure!(
        !instrument.is_futures,
        "Sandbox order fixtures require a RUB share"
    );
    let status = trading_status(
        &account.env,
        &mut account.clients,
        &instrument.instrument_uid,
    )
    .await?;
    ensure!(
        status.api_trade_available_flag
            && status.limit_order_available_flag
            && status.market_order_available_flag,
        "configured share is not available for sandbox order acceptance"
    );
    let price = last_price(
        &account.env,
        &mut account.clients,
        &instrument.instrument_uid,
    )
    .await?;
    ensure!(price > Decimal::ZERO, "share last price must be positive");
    account
        .fund(price * Decimal::from(instrument.lot) * Decimal::from(20))
        .await?;
    Ok((instrument, price))
}

struct CleanupGuard {
    env: SandboxEnv,
    clients: Clients,
    account_id: String,
    order_ids: Vec<String>,
    stop_order_ids: Vec<String>,
}

impl CleanupGuard {
    fn new(env: SandboxEnv, clients: Clients, account_id: String) -> Self {
        Self {
            env,
            clients,
            account_id,
            order_ids: Vec::new(),
            stop_order_ids: Vec::new(),
        }
    }

    fn track_order(&mut self, order_id: impl Into<String>) {
        self.order_ids.push(order_id.into());
    }

    fn track_stop_order(&mut self, stop_order_id: impl Into<String>) {
        self.stop_order_ids.push(stop_order_id.into());
    }

    async fn cleanup(&mut self) -> Result<()> {
        let mut errors = Vec::new();
        for order_id in self.order_ids.clone() {
            if let Err(error) = self.cancel_order(&order_id).await {
                eprintln!("best-effort regular-order cancel failed: {error}");
            }
        }
        for stop_order_id in self.stop_order_ids.clone() {
            if let Err(error) = self.cancel_stop_order(&stop_order_id).await {
                eprintln!("best-effort stop-order cancel failed: {error}");
            }
        }

        if !self.order_ids.is_empty()
            && let Err(error) = self.assert_no_active_orders().await
        {
            errors.push(error.to_string());
        }
        if !self.stop_order_ids.is_empty()
            && let Err(error) = self.assert_no_active_stop_orders().await
        {
            errors.push(error.to_string());
        }

        if errors.is_empty() {
            Ok(())
        } else {
            bail!("sandbox cleanup failed: {}", errors.join("; "))
        }
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        let result = self
            .clients
            .sandbox
            .cancel_sandbox_order(generated::CancelOrderRequest {
                account_id: self.account_id.clone(),
                order_id: order_id.to_string(),
                order_id_type: None,
            })
            .await;
        match result {
            Ok(_) => Ok(()),
            Err(status) if status.code() == tonic::Code::NotFound => Ok(()),
            Err(status) => Err(anyhow!(sanitize_status(
                &status,
                "SandboxService.CancelSandboxOrder",
                &self.env
            ))),
        }
    }

    async fn cancel_stop_order(&mut self, stop_order_id: &str) -> Result<()> {
        let result = self
            .clients
            .sandbox
            .cancel_sandbox_stop_order(generated::CancelStopOrderRequest {
                account_id: self.account_id.clone(),
                stop_order_id: stop_order_id.to_string(),
            })
            .await;
        match result {
            Ok(_) => Ok(()),
            Err(status) if status.code() == tonic::Code::NotFound => Ok(()),
            Err(status) => Err(anyhow!(sanitize_status(
                &status,
                "SandboxService.CancelSandboxStopOrder",
                &self.env
            ))),
        }
    }

    async fn assert_no_active_orders(&mut self) -> Result<()> {
        let active = call(
            "SandboxService.GetSandboxOrders",
            &self.env,
            self.clients.sandbox.get_sandbox_orders(GetOrdersRequest {
                account_id: self.account_id.clone(),
                advanced_filters: None,
            }),
        )
        .await?;
        let active_ids: Vec<_> = active
            .orders
            .iter()
            .map(|order| order.order_id.as_str())
            .collect();
        let residual_count = self
            .order_ids
            .iter()
            .filter(|order_id| active_ids.contains(&order_id.as_str()))
            .count();
        ensure!(
            residual_count == 0,
            "cleanup left {residual_count} active sandbox order(s)"
        );
        Ok(())
    }

    async fn assert_no_active_stop_orders(&mut self) -> Result<()> {
        let active = call(
            "SandboxService.GetSandboxStopOrders",
            &self.env,
            self.clients
                .sandbox
                .get_sandbox_stop_orders(GetStopOrdersRequest {
                    account_id: self.account_id.clone(),
                    status: StopOrderStatusOption::StopOrderStatusActive as i32,
                    from: None,
                    to: None,
                }),
        )
        .await?;
        let active_ids: Vec<_> = active
            .stop_orders
            .iter()
            .map(|order| order.stop_order_id.as_str())
            .collect();
        let residual_count = self
            .stop_order_ids
            .iter()
            .filter(|stop_order_id| active_ids.contains(&stop_order_id.as_str()))
            .count();
        ensure!(
            residual_count == 0,
            "cleanup left {residual_count} active sandbox stop order(s)"
        );
        Ok(())
    }
}

/// How long the market-fill cleanup waits for an armed submit to show up as a position.
///
/// Matches the harness submit deadline: the adapter settles an ambiguous submit inside the node's
/// in-flight window, so a position it caused is expected to appear within the same order of time.
/// The loop only spins when the position did not move, which is the case the wait exists for; a
/// full window costs up to 60 position reads against the venue quota.
const MARKET_FILL_CLEANUP_SETTLE_WINDOW: Duration = Duration::from_secs(30);

const MARKET_FILL_CLEANUP_POLL_INTERVAL: Duration = Duration::from_millis(500);

struct MarketFillCleanupGuard {
    env: SandboxEnv,
    clients: Clients,
    account_id: String,
    position: Option<MarketFillPositionCleanup>,
}

struct MarketFillPositionCleanup {
    instrument: InstrumentMeta,
    baseline_quantity: i64,
    armed: bool,
}

impl MarketFillCleanupGuard {
    fn new(env: SandboxEnv, clients: Clients, account_id: String) -> Self {
        Self {
            env,
            clients,
            account_id,
            position: None,
        }
    }

    fn track_position(&mut self, instrument: InstrumentMeta, baseline_quantity: i64) {
        self.position = Some(MarketFillPositionCleanup {
            instrument,
            baseline_quantity,
            armed: false,
        });
    }

    fn arm(&mut self) {
        if let Some(position) = &mut self.position {
            position.armed = true;
        }
    }

    fn disarm(&mut self) {
        if let Some(position) = &mut self.position {
            position.armed = false;
        }
    }

    async fn cleanup(&mut self) -> Result<()> {
        let Some(position) = &self.position else {
            return Ok(());
        };
        if !position.armed {
            return Ok(());
        }
        let instrument = position.instrument.clone();
        let instrument_uid = instrument.instrument_uid.clone();
        let lot = i64::from(instrument.lot);
        let baseline_quantity = position.baseline_quantity;
        // A submit left ambiguous can be applied by the venue after the client gave up on it, so a
        // single immediate read would conclude "nothing to clean" and leave the position behind.
        let deadline = tokio::time::Instant::now() + MARKET_FILL_CLEANUP_SETTLE_WINDOW;
        let mut current =
            sandbox_position_quantity(&self.env, &mut self.clients, &self.account_id, &instrument)
                .await?;
        while current <= baseline_quantity && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(MARKET_FILL_CLEANUP_POLL_INTERVAL).await;
            current = sandbox_position_quantity(
                &self.env,
                &mut self.clients,
                &self.account_id,
                &instrument,
            )
            .await?;
        }
        if current <= baseline_quantity {
            return Ok(());
        }

        // Sell the observed delta, not one lot: a partial venue application would otherwise leave
        // an oversold position behind.
        let delta = current - baseline_quantity;
        ensure!(
            lot > 0 && delta % lot == 0,
            "market-fill cleanup cannot sell {delta} share(s) in lots of {lot}: baseline={baseline_quantity} current={current} instrument_uid={instrument_uid}"
        );
        let sell = post_market_order(
            &self.env,
            &self.account_id,
            &instrument,
            OrderDirection::Sell,
            delta / lot,
        )
        .await?;
        ensure!(
            sell.order_status == OrderStatus::Filled,
            "market-fill cleanup sell did not fill: status={} residual_position={} lot={}",
            sell.order_status,
            current,
            lot
        );

        let after =
            sandbox_position_quantity(&self.env, &mut self.clients, &self.account_id, &instrument)
                .await?;
        ensure!(
            after <= baseline_quantity,
            "market-fill cleanup left residual position: baseline={} after={} instrument_uid={}",
            baseline_quantity,
            after,
            instrument_uid
        );
        Ok(())
    }
}

async fn finish_with_cleanup<T>(
    body: std::result::Result<Result<T>, Box<dyn std::any::Any + Send>>,
    cleanup: Result<()>,
) -> Result<T> {
    match (body, cleanup) {
        (Ok(Ok(value)), Ok(())) => Ok(value),
        (Ok(Err(body_error)), Ok(())) => Err(body_error),
        (Ok(Ok(_)), Err(cleanup_error)) => Err(cleanup_error),
        (Ok(Err(body_error)), Err(cleanup_error)) => {
            Err(body_error.context(format!("cleanup also failed: {cleanup_error}")))
        }
        (Err(panic), Ok(())) => std::panic::resume_unwind(panic),
        (Err(panic), Err(cleanup_error)) => {
            eprintln!("cleanup after panic failed: {cleanup_error}");
            std::panic::resume_unwind(panic)
        }
    }
}

async fn cleanup_after_execution_drain<F>(execution_cleanup: Result<()>, cleanup: F) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    match execution_cleanup {
        Ok(()) => cleanup.await,
        Err(error) => Err(error.context(
            "skipped follow-up sandbox mutations because execution-client mutations did not drain",
        )),
    }
}

fn subscription_status_name(status: i32) -> &'static str {
    match SubscriptionStatus::try_from(status) {
        Ok(value) => value.as_str_name(),
        Err(_) => "SUBSCRIPTION_STATUS_UNKNOWN",
    }
}

fn stock_quantity_from_positions(
    response: &generated::PositionsResponse,
    instrument_uid: &str,
) -> i64 {
    response
        .securities
        .iter()
        .find(|position| position.instrument_uid == instrument_uid)
        .map(|position| position.balance)
        .unwrap_or_default()
}

fn futures_quantity_from_positions(
    response: &generated::PositionsResponse,
    instrument_uid: &str,
) -> i64 {
    response
        .futures
        .iter()
        .find(|position| position.instrument_uid == instrument_uid)
        .map(|position| position.balance)
        .unwrap_or_default()
}

fn instrument_quantity_from_positions(
    response: &generated::PositionsResponse,
    instrument: &InstrumentMeta,
) -> i64 {
    if instrument.is_futures {
        futures_quantity_from_positions(response, &instrument.instrument_uid)
    } else {
        stock_quantity_from_positions(response, &instrument.instrument_uid)
    }
}

fn one_order_position_delta(instrument: &InstrumentMeta) -> i64 {
    if instrument.is_futures {
        1
    } else {
        i64::from(instrument.lot)
    }
}

async fn sandbox_position_quantity(
    env: &SandboxEnv,
    clients: &mut Clients,
    account_id: &str,
    instrument: &InstrumentMeta,
) -> Result<i64> {
    for attempt in 0..3_u64 {
        match clients
            .sandbox
            .get_sandbox_positions(with_timeout(
                PositionsRequest {
                    account_id: account_id.to_string(),
                },
                DEFAULT_REQUEST_TIMEOUT,
            ))
            .await
        {
            Ok(response) => {
                return Ok(instrument_quantity_from_positions(
                    &response.into_inner(),
                    instrument,
                ));
            }
            Err(status)
                if matches!(
                    status.code(),
                    tonic::Code::Unknown | tonic::Code::Unavailable | tonic::Code::Internal
                ) && attempt < 2 =>
            {
                tokio::time::sleep(Duration::from_millis(250 * (attempt + 1))).await;
            }
            Err(status) => {
                return Err(anyhow!(sanitize_status(
                    &status,
                    "SandboxService.GetSandboxPositions",
                    env,
                )));
            }
        }
    }
    unreachable!("sandbox position retry loop always returns")
}

async fn require_existing_sandbox_account(
    env: &SandboxEnv,
    clients: &mut Clients,
    account_id: &str,
) -> Result<()> {
    let accounts = call(
        "SandboxService.GetSandboxAccounts",
        env,
        clients
            .sandbox
            .get_sandbox_accounts(GetAccountsRequest { status: None }),
    )
    .await?;
    ensure!(
        accounts
            .accounts
            .iter()
            .any(|account| account.id == account_id),
        "configured sandbox account id was not returned by GetSandboxAccounts: token_present=true account_id_present=true endpoint_host=sandbox-invest-public-api.tbank.ru"
    );
    Ok(())
}

async fn run_sandbox_preflight() -> Result<()> {
    let (env, mut clients) = sandbox_context().await?;
    let account_id = env
        .account_id
        .as_deref()
        .context("account id required for sandbox preflight")?;

    require_existing_sandbox_account(&env, &mut clients, account_id).await?;
    let portfolio = call(
        "SandboxService.GetSandboxPortfolio",
        &env,
        clients.sandbox.get_sandbox_portfolio(PortfolioRequest {
            account_id: account_id.to_string(),
            currency: None,
        }),
    )
    .await?;
    ensure!(
        portfolio.account_id == account_id,
        "sandbox preflight portfolio account id mismatch"
    );
    Ok(())
}

async fn require_sandbox_preflight() -> Result<()> {
    SANDBOX_PREFLIGHT
        .get_or_init(|| async {
            run_sandbox_preflight().await.map_err(|error| {
                format!(
                    "sandbox preflight failed before mutation; no order was submitted: {error:#}"
                )
            })
        })
        .await
        .clone()
        .map_err(anyhow::Error::msg)
}

#[cfg(feature = "sandbox-futures-tests")]
async fn require_futures_sandbox_preflight(
    env: &SandboxEnv,
    clients: &mut Clients,
    account_id: &str,
) -> Result<()> {
    require_existing_sandbox_account(env, clients, account_id).await?;
    let portfolio = call(
        "SandboxService.GetSandboxPortfolio",
        env,
        clients.sandbox.get_sandbox_portfolio(PortfolioRequest {
            account_id: account_id.to_string(),
            currency: None,
        }),
    )
    .await?;
    ensure!(
        portfolio.account_id == account_id,
        "futures sandbox preflight portfolio account id mismatch"
    );
    Ok(())
}

async fn post_market_order(
    env: &SandboxEnv,
    account_id: &str,
    instrument: &InstrumentMeta,
    direction: OrderDirection,
    lots: i64,
) -> Result<OrderStatusReport> {
    let metadata = adapter_instrument(instrument)?;
    let mut execution_clients = SandboxExecutionClients::default();
    let body = AssertUnwindSafe(async {
        let execution = execution_clients
            .connect(env, account_id, true)
            .await
            .context("connect execution client for sandbox market order")?;
        submit_market_order_with_client(execution, &metadata, direction, lots).await
    })
    .catch_unwind()
    .await;
    let cleanup = execution_clients.disconnect_all().await;
    finish_with_cleanup(body, cleanup).await
}

async fn submit_market_order_with_client(
    execution: &mut SandboxExecutionHarness,
    instrument: &TbankInstrumentMetadata,
    direction: OrderDirection,
    lots: i64,
) -> Result<OrderStatusReport> {
    submit_market_order_with_method(
        execution,
        instrument,
        direction,
        lots,
        tbank_nt_community::TbankSubmitMethod::PostOrder,
    )
    .await
}

async fn submit_market_order_with_method(
    execution: &mut SandboxExecutionHarness,
    instrument: &TbankInstrumentMetadata,
    direction: OrderDirection,
    lots: i64,
    method: tbank_nt_community::TbankSubmitMethod,
) -> Result<OrderStatusReport> {
    let side = match direction {
        OrderDirection::Buy => OrderSide::Buy,
        OrderDirection::Sell => OrderSide::Sell,
        _ => bail!("unsupported market test direction {direction:?}"),
    };
    let mut command = submit_command(
        instrument,
        side,
        OrderType::Market,
        TimeInForce::Ioc,
        None,
        None,
        lots,
    )?;
    method.apply(command.params.get_or_insert_with(Default::default));
    let mut report = execution
        .submit(command)
        .await?
        .expect_report("submit sandbox market order through Nautilus")?;
    if method == tbank_nt_community::TbankSubmitMethod::PostOrderAsync
        && !report.order_status.is_closed()
    {
        report = timeout(Duration::from_secs(30), async {
            loop {
                let current = ExecutionClient::generate_order_status_report(
                    &execution.client,
                    &GenerateOrderStatusReport::new(
                        UUID4::new(),
                        current_test_unix_nanos(),
                        Some(report.instrument_id),
                        report.client_order_id,
                        Some(report.venue_order_id),
                        None,
                        None,
                    ),
                )
                .await?
                .context("async market order state is missing")?;
                if current.order_status.is_closed() {
                    return Ok::<OrderStatusReport, anyhow::Error>(current);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .context("async market order did not reach a terminal state")??;
    }
    Ok(report)
}

#[cfg(all(feature = "sandbox-tests", not(feature = "sandbox-futures-tests")))]
#[tokio::test]
#[ignore]
async fn sandbox_00_preflight() -> Result<()> {
    require_sandbox_preflight().await
}

#[cfg(feature = "sandbox-tests")]
#[tokio::test]
#[ignore]
async fn sandbox_bond_metadata() -> Result<()> {
    require_sandbox_preflight().await?;
    let (env, mut clients) = sandbox_context().await?;
    let bonds = call(
        "InstrumentsService.Bonds",
        &env,
        clients.instruments.bonds(with_timeout(
            generated::InstrumentsRequest {
                instrument_status: Some(generated::InstrumentStatus::Base as i32),
                ..Default::default()
            },
            DEFAULT_REQUEST_TIMEOUT,
        )),
    )
    .await?
    .instruments;
    ensure!(!bonds.is_empty(), "Bonds returned no instruments");
    // A populated example is required to claim field coverage; default values prove nothing.
    let examples = [
        (
            "indexed_nominal_flag",
            bonds.iter().find(|b| b.indexed_nominal_flag),
        ),
        (
            "base_type_name",
            bonds.iter().find(|b| !b.base_type_name.is_empty()),
        ),
        (
            "rate_spread_pct",
            bonds.iter().find(|b| b.rate_spread_pct.is_some()),
        ),
        (
            "press_release_link",
            bonds
                .iter()
                .find(|b| b.ratings.iter().any(|r| !r.press_release_link.is_empty())),
        ),
    ];
    for (field, example) in examples {
        let Some(listed) = example else {
            eprintln!(
                "SANDBOX_CAPABILITY_SKIP feature=bond_{field} reason=no_populated_example_in_catalog"
            );
            continue;
        };
        let detail = call(
            "InstrumentsService.BondBy",
            &env,
            clients.instruments.bond_by(with_timeout(
                generated::InstrumentRequest {
                    id_type: InstrumentIdType::Uid as i32,
                    id: listed.uid.clone(),
                    class_code: None,
                },
                DEFAULT_REQUEST_TIMEOUT,
            )),
        )
        .await?
        .instrument
        .context("BondBy returned no instrument")?;
        ensure!(
            detail.uid == listed.uid
                && detail.indexed_nominal_flag == listed.indexed_nominal_flag
                && detail.base_type_name == listed.base_type_name
                && detail.rate_spread_pct == listed.rate_spread_pct
                && detail.ratings == listed.ratings,
            "Bonds/BondBy metadata differs: field={field} instrument_uid={}",
            listed.uid
        );
        eprintln!(
            "SANDBOX_BOND field={field} instrument_uid={} list_and_detail=ok",
            listed.uid
        );
    }
    Ok(())
}

#[cfg(feature = "sandbox-tests")]
#[tokio::test]
#[ignore]
async fn sandbox_dfa_candles() -> Result<()> {
    require_sandbox_preflight().await?;
    let (env, mut clients) = sandbox_context().await?;
    let instruments = call(
        "InstrumentsService.Dfas(ALL)",
        &env,
        clients.instruments.dfas(with_timeout(
            generated::DfasRequest {
                instrument_status: Some(generated::InstrumentStatus::All as i32),
            },
            DEFAULT_REQUEST_TIMEOUT,
        )),
    )
    .await?
    .instruments;
    let to = timestamp_now();
    let from = Timestamp {
        seconds: (to.seconds / SECONDS_PER_DAY - 30) * SECONDS_PER_DAY,
        nanos: 0,
    };
    let mut checked = 0;
    // History does not require current trade availability. Prefer instruments whose lifetime
    // overlaps this window; catalog order does not indicate which instruments have candle data.
    for instrument in instruments.iter().filter(|dfa| {
        !dfa.uid.is_empty()
            && dfa
                .maturity_date
                .is_none_or(|date| date.seconds == 0 || date.seconds >= from.seconds)
    }) {
        checked += 1;
        let candles = call(
            "MarketDataService.GetCandles(DFA)",
            &env,
            clients.market_data.get_candles(with_timeout(
                GetCandlesRequest {
                    instrument_id: Some(instrument.uid.clone()),
                    from: Some(from),
                    to: Some(to),
                    interval: CandleInterval::Day as i32,
                    ..Default::default()
                },
                DEFAULT_REQUEST_TIMEOUT,
            )),
        )
        .await?
        .candles;
        if candles.is_empty() {
            continue;
        }
        let mut previous_time = None;
        for candle in &candles {
            let time = candle.time.context("DFA candle timestamp missing")?;
            ensure!(
                time.seconds >= from.seconds
                    && time.seconds <= to.seconds
                    && (0..1_000_000_000).contains(&time.nanos),
                "DFA candle timestamp outside requested window"
            );
            ensure!(
                previous_time.is_none_or(|previous| previous <= time.seconds),
                "DFA candles are out of order"
            );
            previous_time = Some(time.seconds);
            let open =
                quotation_to_decimal(candle.open.as_ref().context("DFA candle open missing")?);
            let high =
                quotation_to_decimal(candle.high.as_ref().context("DFA candle high missing")?);
            let low = quotation_to_decimal(candle.low.as_ref().context("DFA candle low missing")?);
            let close =
                quotation_to_decimal(candle.close.as_ref().context("DFA candle close missing")?);
            ensure!(
                low > Decimal::ZERO && low <= open && open <= high && low <= close && close <= high,
                "DFA candle OHLC values are inconsistent"
            );
            ensure!(candle.volume >= 0, "DFA candle volume is negative");
        }
        eprintln!(
            "SANDBOX_DFA_CANDLES instrument_uid={} ticker={} checked={checked} candles={} timestamps=ok ohlc=ok volume=ok",
            instrument.uid,
            instrument.ticker,
            candles.len()
        );
        return Ok(());
    }
    bail!(
        "no populated DFA candle history among {checked} eligible instruments; candle validation was not completed"
    )
}

#[cfg(feature = "sandbox-tests")]
#[tokio::test]
#[ignore]
async fn sandbox_dfa_market_data_and_order() -> Result<()> {
    let mut account = SandboxTestAccount::open("dfa").await?;
    let body = AssertUnwindSafe(dfa_market_data_and_order(&mut account))
        .catch_unwind()
        .await;
    account.finish(body).await
}

#[cfg(feature = "sandbox-tests")]
async fn dfa_market_data_and_order(account: &mut SandboxTestAccount) -> Result<()> {
    let all = call(
        "InstrumentsService.Dfas(ALL)",
        &account.env,
        account.clients.instruments.dfas(with_timeout(
            generated::DfasRequest {
                instrument_status: Some(generated::InstrumentStatus::All as i32),
            },
            DEFAULT_REQUEST_TIMEOUT,
        )),
    )
    .await?
    .instruments;
    let base = call(
        "InstrumentsService.Dfas(BASE)",
        &account.env,
        account.clients.instruments.dfas(with_timeout(
            generated::DfasRequest {
                instrument_status: Some(generated::InstrumentStatus::Base as i32),
            },
            DEFAULT_REQUEST_TIMEOUT,
        )),
    )
    .await?
    .instruments;
    ensure!(
        base.iter().all(|d| all.iter().any(|a| a.uid == d.uid)),
        "Dfas(BASE) is not a subset of ALL"
    );
    ensure!(
        base.iter()
            .all(|d| !d.uid.is_empty() && !d.class_code.is_empty()),
        "Dfas(BASE) returned missing UID/class_code"
    );
    let Some(dfa) = base.iter().find(|d| {
        d.api_trade_available_flag
            && d.buy_available_flag
            && d.limit_order_available_flag
            && d.currency.eq_ignore_ascii_case(RUB_CURRENCY)
            && d.lot > 0
            && !d.class_code.is_empty()
            && matches!(
                SecurityTradingStatus::try_from(d.trading_status),
                Ok(SecurityTradingStatus::NormalTrading
                    | SecurityTradingStatus::DealerNormalTrading)
            )
    }) else {
        eprintln!(
            "SANDBOX_CAPABILITY_SKIP feature=dfa_market_data_and_order reason=no_available_RUB_limit_DFA all={} base={}",
            all.len(),
            base.len()
        );
        return Ok(());
    };
    let detail = call(
        "InstrumentsService.DfaBy",
        &account.env,
        account.clients.instruments.dfa_by(with_timeout(
            generated::InstrumentRequest {
                id_type: InstrumentIdType::Uid as i32,
                id: dfa.uid.clone(),
                class_code: None,
            },
            DEFAULT_REQUEST_TIMEOUT,
        )),
    )
    .await?;
    ensure!(
        detail.uid == dfa.uid
            && detail.class_code == dfa.class_code
            && detail.trading_status == dfa.trading_status,
        "DfaBy identity/class/status mismatch"
    );
    let last = last_price(&account.env, &mut account.clients, &dfa.uid).await?;
    let book = call(
        "MarketDataService.GetOrderBook(DFA)",
        &account.env,
        account.clients.market_data.get_order_book(with_timeout(
            GetOrderBookRequest {
                instrument_id: Some(dfa.uid.clone()),
                depth: 1,
                ..Default::default()
            },
            DEFAULT_REQUEST_TIMEOUT,
        )),
    )
    .await?;
    ensure!(
        book.instrument_uid == dfa.uid,
        "DFA order book identity mismatch"
    );
    ensure!(last > Decimal::ZERO, "DFA price must be positive");
    let tick = quotation_to_decimal(
        dfa.min_price_increment
            .as_ref()
            .context("DFA tick missing")?,
    );
    let price = floor_to_tick(last * Decimal::new(99, 2), tick)?;
    account
        .fund(last * Decimal::from(dfa.lot) * Decimal::from(10))
        .await?;
    let order = account
        .submit(
            &dfa.uid,
            generated::OrderDirection::Buy,
            Some(price),
            false,
            "sandbox-dfa",
        )
        .await?;
    ensure!(
        order.instrument_uid == dfa.uid,
        "DFA order identity mismatch"
    );
    account.expect_active(&[&order.order_id]).await?;
    // DFA terminal state is deliberately not queried: the API supports only active DFA orders.
    // Keep DFA acceptance independent of the separately tested bulk-cancel RPC/tariff.
    account.cancel_order(&order.order_id).await?;
    account.expect_active(&[]).await?;
    eprintln!(
        "SANDBOX_DFA instrument_uid={} catalog_filter=ok dfa_by=ok last_price=ok book=ok limit_order=ok cancel=ok",
        dfa.uid
    );
    Ok(())
}

#[cfg(all(feature = "sandbox-tests", not(feature = "sandbox-futures-tests")))]
#[tokio::test]
#[ignore]
async fn sandbox_readonly() -> Result<()> {
    let (env, mut clients) = sandbox_context().await?;

    let accounts = call(
        "SandboxService.GetSandboxAccounts",
        &env,
        clients
            .sandbox
            .get_sandbox_accounts(GetAccountsRequest { status: None }),
    )
    .await?;
    let account_ids: Vec<_> = accounts
        .accounts
        .iter()
        .map(|account| account.id.as_str())
        .collect();
    eprintln!("sandbox accounts returned: {}", account_ids.len());
    let readonly_account_id = env
        .account_id
        .as_ref()
        .filter(|account_id| account_ids.contains(&account_id.as_str()));
    if env.account_id.is_some() && readonly_account_id.is_none() {
        eprintln!(
            "skipping sandbox portfolio/positions: configured account_id was not returned by GetSandboxAccounts"
        );
    }

    let instrument = load_instrument(&env, &mut clients).await?;
    ensure!(instrument.lot > 0, "instrument lot must be positive");
    ensure!(
        !instrument.figi.is_empty(),
        "instrument figi must be present"
    );
    ensure!(
        !instrument.instrument_uid.is_empty(),
        "instrument uid must be present"
    );

    let last_prices = call(
        "MarketDataService.GetLastPrices",
        &env,
        clients.market_data.get_last_prices(GetLastPricesRequest {
            figi: Vec::new(),
            instrument_id: vec![instrument.instrument_uid.clone()],
            last_price_type: LastPriceType::LastPriceUnspecified as i32,
            instrument_status: None,
        }),
    )
    .await?;
    ensure!(
        !last_prices.last_prices.is_empty(),
        "GetLastPrices returned no data"
    );

    let daily_candles = call(
        "MarketDataService.GetCandles",
        &env,
        clients.market_data.get_candles(GetCandlesRequest {
            figi: Some(instrument.figi.clone()),
            from: Some(timestamp_now_minus(21 * SECONDS_PER_DAY)),
            to: Some(timestamp_now()),
            interval: CandleInterval::Day as i32,
            instrument_id: None,
            candle_source_type: None,
            limit: None,
        }),
    )
    .await?;
    let latest_daily_time = daily_candles
        .candles
        .iter()
        .filter_map(|candle| candle.time.as_ref())
        .max_by_key(|timestamp| (timestamp.seconds, timestamp.nanos))
        .cloned()
        .context("GetCandles returned no daily candles in the last 21 days")?;

    let candles = call(
        "MarketDataService.GetCandles",
        &env,
        clients.market_data.get_candles(GetCandlesRequest {
            figi: Some(instrument.figi.clone()),
            from: Some(latest_daily_time),
            to: Some(timestamp_plus_seconds(
                &latest_daily_time,
                SECONDS_PER_DAY - 1,
            )),
            interval: CandleInterval::CandleInterval1Min as i32,
            instrument_id: None,
            candle_source_type: None,
            limit: None,
        }),
    )
    .await?;
    ensure!(
        !candles.candles.is_empty(),
        "GetCandles returned no 1-minute candles for the latest daily candle window"
    );

    let order_book = call(
        "MarketDataService.GetOrderBook",
        &env,
        clients.market_data.get_order_book(GetOrderBookRequest {
            figi: None,
            depth: 10,
            instrument_id: Some(instrument.instrument_uid.clone()),
        }),
    )
    .await?;
    ensure!(
        order_book.depth == 10,
        "GetOrderBook returned unexpected depth"
    );

    let status = call(
        "MarketDataService.GetTradingStatus",
        &env,
        clients
            .market_data
            .get_trading_status(GetTradingStatusRequest {
                figi: None,
                instrument_id: Some(instrument.instrument_uid.clone()),
            }),
    )
    .await?;
    ensure!(
        status.instrument_uid == instrument.instrument_uid || !status.figi.is_empty(),
        "GetTradingStatus returned no instrument identity"
    );

    let stream = call(
        "MarketDataStreamService.MarketDataServerSideStream",
        &env,
        clients.market_data_stream.market_data_server_side_stream(
            generated::MarketDataServerSideStreamRequest {
                subscribe_candles_request: None,
                subscribe_order_book_request: None,
                subscribe_trades_request: None,
                subscribe_info_request: None,
                subscribe_last_price_request: Some(SubscribeLastPriceRequest {
                    subscription_action: SubscriptionAction::Subscribe as i32,
                    instruments: vec![generated::LastPriceInstrument {
                        figi: String::new(),
                        instrument_id: instrument.instrument_uid.clone(),
                    }],
                }),
                ping_settings: Some(generated::PingDelaySettings {
                    ping_delay_ms: Some(5_000),
                }),
            },
        ),
    )
    .await?;
    let mut stream = stream;
    let event = timeout(Duration::from_secs(20), stream.next())
        .await
        .context("market data stream timeout")?
        .context("market data stream ended without events")?
        .map_err(|status| {
            anyhow!(sanitize_status(
                &status,
                "MarketDataStreamService.MarketDataServerSideStream",
                &env
            ))
        })?;
    match event
        .payload
        .context("market data stream event had empty payload")?
    {
        MarketDataPayload::SubscribeLastPriceResponse(response) => {
            let subscription = response
                .last_price_subscriptions
                .first()
                .context("last price subscription response is empty")?;
            ensure!(
                subscription.subscription_status == SubscriptionStatus::Success as i32,
                "last price subscription failed: {}",
                subscription_status_name(subscription.subscription_status)
            );
        }
        MarketDataPayload::LastPrice(_)
        | MarketDataPayload::TradingStatus(_)
        | MarketDataPayload::Ping(_) => {}
        other => bail!("unexpected stream payload: {other:?}"),
    }

    if let Some(account_id) = readonly_account_id {
        let portfolio = call(
            "SandboxService.GetSandboxPortfolio",
            &env,
            clients.sandbox.get_sandbox_portfolio(PortfolioRequest {
                account_id: account_id.clone(),
                currency: None,
            }),
        )
        .await?;
        ensure!(
            portfolio.account_id == *account_id,
            "portfolio account id mismatch"
        );

        let positions = call(
            "SandboxService.GetSandboxPositions",
            &env,
            clients.sandbox.get_sandbox_positions(PositionsRequest {
                account_id: account_id.clone(),
            }),
        )
        .await?;
        let shares_quantity = stock_quantity_from_positions(&positions, &instrument.instrument_uid);
        let orders = call(
            "SandboxService.GetSandboxOrders",
            &env,
            clients.sandbox.get_sandbox_orders(GetOrdersRequest {
                account_id: account_id.clone(),
                advanced_filters: None,
            }),
        )
        .await?;
        let stop_orders = call(
            "SandboxService.GetSandboxStopOrders",
            &env,
            clients
                .sandbox
                .get_sandbox_stop_orders(GetStopOrdersRequest {
                    account_id: account_id.clone(),
                    status: StopOrderStatusOption::StopOrderStatusActive as i32,
                    from: None,
                    to: None,
                }),
        )
        .await?;
        eprintln!(
            "sandbox residual state: instrument_shares={} active_orders={} active_stop_orders={}",
            shares_quantity,
            orders.orders.len(),
            stop_orders.stop_orders.len()
        );

        let mut execution_clients = SandboxExecutionClients::default();
        let body = AssertUnwindSafe(async {
            let execution = execution_clients
                .connect(&env, account_id, false)
                .await
                .context("connect read-only execution client")?;
            ensure!(
                execution.initial_account_state.account_id
                    == ExecutionClient::account_id(&execution.client)
            );
            Ok(())
        })
        .catch_unwind()
        .await;
        let cleanup = execution_clients.disconnect_all().await;
        finish_with_cleanup(body, cleanup).await?;
    }

    Ok(())
}

#[cfg(feature = "sandbox-tests")]
#[tokio::test]
#[ignore]
async fn sandbox_order_metadata() -> Result<()> {
    let mut account = SandboxTestAccount::open("client-info").await?;
    let body = AssertUnwindSafe(order_metadata(&mut account))
        .catch_unwind()
        .await;
    account.finish(body).await
}

#[cfg(feature = "sandbox-tests")]
async fn order_metadata(account: &mut SandboxTestAccount) -> Result<()> {
    let (instrument, price) = funded_share_fixture(account).await?;
    for asynchronous in [false, true] {
        let info = format!(
            "sandbox-{}-{}",
            if asynchronous { "async" } else { "sync" },
            Uuid::new_v4()
        );
        let order = account
            .submit(
                &instrument.instrument_uid,
                generated::OrderDirection::Buy,
                Some(floor_to_tick(
                    price * Decimal::new(99, 2),
                    instrument.min_price_increment,
                )?),
                asynchronous,
                &info,
            )
            .await?;
        ensure!(
            order.client_info.as_deref() == Some(&info),
            "GetSandboxOrderState lost client_info"
        );
        let date = order
            .order_date
            .context("order_date missing from broker state")?;
        let dated = account
            .state(
                &order.order_id,
                generated::OrderIdType::Exchange,
                Some(date),
            )
            .await?;
        ensure!(
            dated.order_id == order.order_id
                && dated.order_date == Some(date)
                && dated.client_info.as_deref() == Some(&info),
            "dated lookup returned a different order or metadata"
        );
        let listed = account.orders().await?;
        ensure!(
            listed
                .iter()
                .any(|o| o.order_id == order.order_id && o.client_info.as_deref() == Some(&info)),
            "GetSandboxOrders lost client_info for {}",
            order.order_id
        );
        account.cancel_order(&order.order_id).await?;
        account.expect_active(&[]).await?;

        let fill_info = format!("{info}-filled");
        let buy = account
            .submit(
                &instrument.instrument_uid,
                generated::OrderDirection::Buy,
                None,
                asynchronous,
                &fill_info,
            )
            .await?;
        ensure!(
            buy.client_info.as_deref() == Some(&fill_info),
            "filled order lost client_info"
        );
        account
            .submit(
                &instrument.instrument_uid,
                generated::OrderDirection::Sell,
                None,
                asynchronous,
                "sandbox-flat",
            )
            .await?;
        let deadline = tokio::time::Instant::now() + SANDBOX_RPC_SETTLE_TIMEOUT;
        loop {
            let operations = call(
                "SandboxService.GetSandboxOperationsByCursor",
                &account.env,
                account
                    .clients
                    .sandbox
                    .get_sandbox_operations_by_cursor(with_timeout(
                        generated::GetOperationsByCursorRequest {
                            account_id: account.id.clone(),
                            instrument_id: Some(instrument.instrument_uid.clone()),
                            from: Some(timestamp_now_minus(3600)),
                            to: Some(timestamp_now()),
                            limit: Some(1000),
                            ..Default::default()
                        },
                        DEFAULT_REQUEST_TIMEOUT,
                    )),
            )
            .await?;
            ensure!(
                !operations.has_next,
                "isolated operation fixture unexpectedly exceeded one page"
            );
            if operations.items.iter().any(|o| {
                o.client_info.as_deref() == Some(&fill_info)
                    && o.instrument_uid == instrument.instrument_uid
                    && o.state == generated::OperationState::Executed as i32
                    && o.quantity_done == i64::from(instrument.lot)
            }) {
                break;
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "GetSandboxOperationsByCursor lost client_info"
            );
            tokio::time::sleep(SANDBOX_RPC_POLL_INTERVAL).await;
        }
        eprintln!(
            "SANDBOX_ORDER_METADATA async={asynchronous} state=ok dated_lookup=ok orders=ok operations=ok"
        );
    }
    account.assert_flat().await
}

#[cfg(feature = "sandbox-tests")]
#[tokio::test]
#[ignore]
async fn sandbox_bulk_cancel_quota_admission() -> Result<()> {
    // Isolated empty account: verifies the real adapter admission path even outside trading hours.
    let mut account = SandboxTestAccount::open("bulk-quota").await?;
    let body = AssertUnwindSafe(async {
        account
            .cancel_orders(generated::CancelOrdersRequest::default())
            .await?;
        account.expect_active(&[]).await?;
        eprintln!("SANDBOX_BULK_CANCEL quota_admission=ok empty_account_ack=ok");
        Ok(())
    })
    .catch_unwind()
    .await;
    account.finish(body).await
}

#[cfg(feature = "sandbox-tests")]
#[tokio::test]
#[ignore]
async fn sandbox_bulk_cancel_filters() -> Result<()> {
    let mut account = SandboxTestAccount::open("bulk-cancel").await?;
    let body = AssertUnwindSafe(bulk_cancel_filters(&mut account))
        .catch_unwind()
        .await;
    account.finish(body).await
}

#[cfg(feature = "sandbox-tests")]
async fn bulk_cancel_filters(account: &mut SandboxTestAccount) -> Result<()> {
    let (instrument, price) = funded_share_fixture(account).await?;
    let secondary = call(
        "InstrumentsService.ShareBy",
        &account.env,
        account.clients.instruments.share_by(with_timeout(
            generated::InstrumentRequest {
                id_type: InstrumentIdType::Ticker as i32,
                class_code: Some(TQBR_CLASS_CODE.to_string()),
                id: if instrument.ticker == "GAZP" {
                    "SBER"
                } else {
                    "GAZP"
                }
                .to_string(),
            },
            DEFAULT_REQUEST_TIMEOUT,
        )),
    )
    .await?
    .instrument
    .context("secondary share not found")?;
    let secondary_price = last_price(&account.env, &mut account.clients, &secondary.uid).await?;
    account
        .fund(secondary_price * Decimal::from(secondary.lot) * Decimal::from(10))
        .await?;
    account
        .submit(
            &instrument.instrument_uid,
            generated::OrderDirection::Buy,
            None,
            false,
            "bulk-sell-inventory",
        )
        .await?;
    let low = floor_to_tick(price * Decimal::new(99, 2), instrument.min_price_increment)?;
    let high = ceil_to_tick(price * Decimal::new(101, 2), instrument.min_price_increment)?;
    let buy1 = account
        .submit(
            &instrument.instrument_uid,
            generated::OrderDirection::Buy,
            Some(low),
            false,
            "bulk-buy-1",
        )
        .await?;
    let buy2 = account
        .submit(
            &instrument.instrument_uid,
            generated::OrderDirection::Buy,
            Some(low),
            true,
            "bulk-buy-2",
        )
        .await?;
    let sell = account
        .submit(
            &instrument.instrument_uid,
            generated::OrderDirection::Sell,
            Some(high),
            false,
            "bulk-sell",
        )
        .await?;
    let other = account
        .submit(
            &secondary.uid,
            generated::OrderDirection::Buy,
            Some(floor_to_tick(
                secondary_price * Decimal::new(99, 2),
                quotation_to_decimal(
                    secondary
                        .min_price_increment
                        .as_ref()
                        .context("secondary tick missing")?,
                ),
            )?),
            false,
            "bulk-other-instrument",
        )
        .await?;
    account
        .expect_active(&[
            &buy1.order_id,
            &buy2.order_id,
            &sell.order_id,
            &other.order_id,
        ])
        .await?;
    account
        .cancel_orders(generated::CancelOrdersRequest {
            instrument_ids: vec![instrument.instrument_uid.clone()],
            direction: Some(generated::OrderDirection::Buy as i32),
            ..Default::default()
        })
        .await?;
    account
        .expect_active(&[&sell.order_id, &other.order_id])
        .await?;
    for order in [&buy1, &buy2] {
        ensure!(
            account
                .state(
                    &order.order_id,
                    generated::OrderIdType::Exchange,
                    order.order_date
                )
                .await?
                .execution_report_status
                == generated::OrderExecutionReportStatus::ExecutionReportStatusCancelled as i32,
            "bulk-cancel did not cancel target {}",
            order.order_id
        );
    }
    account
        .cancel_orders(generated::CancelOrdersRequest {
            order_id: vec![sell.order_id.clone()],
            order_id_type: Some(generated::OrderIdType::Exchange as i32),
            ..Default::default()
        })
        .await?;
    account.expect_active(&[&other.order_id]).await?;
    account
        .cancel_orders(generated::CancelOrdersRequest {
            order_id: vec![other.order_request_id.clone()],
            order_id_type: Some(generated::OrderIdType::Request as i32),
            ..Default::default()
        })
        .await?;
    account.expect_active(&[]).await?;
    let final_order = account
        .submit(
            &instrument.instrument_uid,
            generated::OrderDirection::Buy,
            Some(low),
            false,
            "bulk-all",
        )
        .await?;
    let request = generated::CancelOrdersRequest {
        idempotency_key: order_request_id(),
        ..Default::default()
    };
    account.cancel_orders(request.clone()).await?;
    account.expect_active(&[]).await?;
    account.cancel_orders(request).await?;
    account.expect_active(&[]).await?;
    ensure!(
        account
            .state(
                &final_order.order_id,
                generated::OrderIdType::Exchange,
                final_order.order_date
            )
            .await?
            .execution_report_status
            == generated::OrderExecutionReportStatus::ExecutionReportStatusCancelled as i32,
        "account-wide bulk cancel left its target open"
    );
    account
        .submit(
            &instrument.instrument_uid,
            generated::OrderDirection::Sell,
            None,
            false,
            "bulk-flat",
        )
        .await?;
    eprintln!(
        "SANDBOX_BULK_CANCEL instrument_and_direction=ok exchange_ids=ok request_ids=ok cancel_all=ok replay=ok negative_controls=ok"
    );
    account.assert_flat().await?;
    // Leave a resting order for finish(): cleanup must cancel it before closing this account.
    let cleanup_order = account
        .submit(
            &instrument.instrument_uid,
            generated::OrderDirection::Buy,
            Some(low),
            false,
            "bulk-cleanup",
        )
        .await?;
    account.expect_active(&[&cleanup_order.order_id]).await
}

#[cfg(all(feature = "sandbox-tests", not(feature = "sandbox-futures-tests")))]
#[tokio::test]
#[ignore]
async fn sandbox_order_lifecycle() -> Result<()> {
    require_sandbox_preflight().await?;
    let (env, mut clients) = sandbox_context().await?;
    let account_id = env
        .account_id
        .clone()
        .context("account id required for sandbox order-lifecycle test")?;
    require_existing_sandbox_account(&env, &mut clients, &account_id).await?;
    let mut cleanup = CleanupGuard::new(env.clone(), clients.clone(), account_id.clone());
    let mut execution_clients = SandboxExecutionClients::default();

    let body = AssertUnwindSafe(async {
        let instrument = load_instrument(&env, &mut clients).await?;
        if !require_sandbox_order_availability(
            &env,
            &mut clients,
            &instrument,
            false,
            "sandbox order-lifecycle test",
        )
        .await?
        {
            return Ok(());
        }
        let adapter_instrument = adapter_instrument(&instrument)?;
        let execution = execution_clients
            .connect(&env, &account_id, true)
            .await
            .context("connect initial execution client for limit order")?;
        let last_price = last_price(&env, &mut clients, &instrument.instrument_uid).await?;
        // Just below the market: a buy far below it is refused with broker code 30099 (price
        // outside the instrument's limits), while a buy at or above it would trade instead of
        // resting in the book.
        let buy_limit_price = floor_to_tick(
            last_price * Decimal::new(99, 2),
            instrument.min_price_increment,
        )?;
        let required_cash = buy_limit_price * Decimal::from(instrument.lot);
        ensure_rub_balance(&env, &mut clients, &account_id, required_cash).await?;
        let history_start = recent_history_start();

        let order = match execution
            .submit(submit_command(
                &adapter_instrument,
                OrderSide::Buy,
                OrderType::Limit,
                TimeInForce::Day,
                Some(buy_limit_price),
                None,
                1,
            )?)
            .await?
        {
            NautilusSubmitOutcome::Report(report) => *report,
            NautilusSubmitOutcome::Settled(pending) => {
                return Err(settled_submit_error(
                    "sandbox order-lifecycle limit order",
                    &pending,
                ));
            }
            NautilusSubmitOutcome::Rejected(reason) => {
                bail!("sandbox order-lifecycle limit order was rejected by the venue: {reason}")
            }
        };
        cleanup.track_order(order.venue_order_id.to_string());
        ensure!(
            matches!(
                order.order_status,
                OrderStatus::Accepted | OrderStatus::PartiallyFilled
            ),
            "unexpected limit order status before cancel: {}",
            order.order_status
        );

        execution.disconnect().await?;
        let execution = execution_clients
            .connect(&env, &account_id, true)
            .await
            .context("reconnect execution client for limit-order recovery")?;
        let recovered = ExecutionClient::generate_order_status_report(
            &execution.client,
            &GenerateOrderStatusReport::new(
                UUID4::new(),
                UnixNanos::from(1),
                Some(order.instrument_id),
                order.client_order_id,
                Some(order.venue_order_id),
                None,
                None,
            ),
        )
        .await?
        .context(
            "restarted client did not recover the resting order through Nautilus report API",
        )?;
        ensure!(recovered.client_order_id == order.client_order_id);
        ensure!(recovered.venue_order_id == order.venue_order_id);

        let state = cancel_through_nautilus(&execution.client, &recovered).await?;
        ensure!(
            state.order_status == OrderStatus::Canceled,
            "cancelled limit order has unexpected state: {}",
            state.order_status
        );
        execution.disconnect().await?;

        let execution = execution_clients
            .connect(&env, &account_id, true)
            .await
            .context("connect execution client for stop order")?;

        let stop_price = ceil_to_tick(
            last_price * Decimal::from(2),
            instrument.min_price_increment,
        )?;
        let stop_order = match execution
            .submit(submit_command(
                &adapter_instrument,
                OrderSide::Buy,
                OrderType::StopMarket,
                TimeInForce::Gtc,
                None,
                Some(stop_price),
                1,
            )?)
            .await?
        {
            NautilusSubmitOutcome::Report(report) => *report,
            NautilusSubmitOutcome::Settled(pending) => {
                return Err(settled_submit_error(
                    "sandbox order-lifecycle stop order",
                    &pending,
                ));
            }
            NautilusSubmitOutcome::Rejected(reason) => {
                bail!("sandbox order-lifecycle stop order was rejected by the venue: {reason}")
            }
        };
        cleanup.track_stop_order(stop_order.venue_order_id.to_string());
        let stopped = cancel_through_nautilus(&execution.client, &stop_order).await?;
        ensure!(stopped.order_status == OrderStatus::Canceled);
        wait_for_order_reports(
            &execution.client,
            order.instrument_id,
            history_start,
            |reports| {
                reports.iter().any(|report| {
                    report.order_type == OrderType::StopMarket
                        && report.order_side == Some(OrderSide::Buy)
                        && report.order_status == OrderStatus::Canceled
                })
            },
        )
        .await?;
        execution.disconnect().await?;

        let mass_execution = execution_clients
            .connect(&env, &account_id, true)
            .await
            .context("connect execution client for mass-status recovery")?;
        wait_for_mass_order_report(&mass_execution.client, |reports| {
            reports.iter().any(|report| {
                report.order_type == OrderType::StopMarket
                    && report.order_side == Some(OrderSide::Buy)
                    && report.order_status == OrderStatus::Canceled
            })
        })
        .await?;
        mass_execution.disconnect().await?;

        Ok(())
    })
    .catch_unwind()
    .await;
    let execution_cleanup = execution_clients.disconnect_all().await;
    let cleanup_result = cleanup_after_execution_drain(execution_cleanup, cleanup.cleanup()).await;
    finish_with_cleanup(body, cleanup_result).await
}

#[cfg(all(feature = "sandbox-tests", not(feature = "sandbox-futures-tests")))]
#[tokio::test]
#[ignore]
async fn sandbox_market_fill() -> Result<()> {
    require_sandbox_preflight().await?;
    let (env, mut clients) = sandbox_context().await?;
    let account_id = env
        .account_id
        .clone()
        .context("account id required for market-fill sandbox test")?;
    require_existing_sandbox_account(&env, &mut clients, &account_id).await?;

    let instrument = load_instrument(&env, &mut clients).await?;
    if !require_sandbox_order_availability(
        &env,
        &mut clients,
        &instrument,
        true,
        "market-fill sandbox test",
    )
    .await?
    {
        return Ok(());
    }
    let price = last_price(&env, &mut clients, &instrument.instrument_uid).await?;
    let required_cash = price * Decimal::from(instrument.lot);
    ensure_rub_balance(&env, &mut clients, &account_id, required_cash).await?;

    let before = sandbox_position_quantity(&env, &mut clients, &account_id, &instrument).await?;
    let mut cleanup = MarketFillCleanupGuard::new(env.clone(), clients.clone(), account_id.clone());
    cleanup.track_position(instrument.clone(), before);
    let mut execution_clients = SandboxExecutionClients::default();

    let body = AssertUnwindSafe(async {
        let adapter_instrument = adapter_instrument(&instrument)?;
        let execution = execution_clients
            .connect(&env, &account_id, true)
            .await
            .context("connect execution client for market-fill buy")?;
        let history_start = sandbox_fill_history_start();
        // Both methods share one Nautilus identity history. Sandbox cannot reconstruct terminal
        // orders for a fresh independent client from a broad operation-history window.
        for method in [tbank_nt_community::TbankSubmitMethod::PostOrder, tbank_nt_community::TbankSubmitMethod::PostOrderAsync] {
        cleanup.arm();
        let buy = submit_market_order_with_method(
            execution,
            &adapter_instrument,
            OrderDirection::Buy,
            1,
        method,
        )
        .await?;
        ensure!(
            buy.order_status == OrderStatus::Filled,
            "market buy did not fill: status={}",
            buy.order_status
        );

        wait_for_position_report(&execution.client, buy.instrument_id).await?;

    let after_buy = sandbox_position_quantity(&env, &mut clients, &account_id, &instrument).await?;
    ensure!(
        after_buy >= before + one_order_position_delta(&instrument),
        "position did not increase by one lot after buy: before={before} after_buy={after_buy} lot={}",
        instrument.lot
    );

    // Explicit venue IDs scope each snapshot to its broker-confirmed order state. Sandbox
    // operation IDs do not establish account-wide fill identities.
    let sell = submit_market_order_with_method(
        execution,
        &adapter_instrument,
        OrderDirection::Sell,
        1,
        method,
    )
    .await?;
    ensure!(
        sell.order_status == OrderStatus::Filled,
        "market sell did not fill: status={} residual_position={}",
        sell.order_status,
        after_buy
    );

    let after_sell = sandbox_position_quantity(&env, &mut clients, &account_id, &instrument).await?;
    ensure!(
        after_sell == before,
        "market-fill test left residual position: before={before} after_sell={after_sell} instrument_uid={}",
        instrument.instrument_uid
    );
    cleanup.disarm();

    wait_for_fill_reports(
        &execution.client,
        buy.instrument_id,
        &[buy.venue_order_id, sell.venue_order_id],
        history_start,
        |reports| {
            reports
                .iter()
                .any(|report| report.order_side == OrderSide::Buy && report.venue_order_id == buy.venue_order_id)
                && reports
                    .iter()
                    .any(|report| report.order_side == OrderSide::Sell && report.venue_order_id == sell.venue_order_id)
        },
    )
    .await?;

    let operations = call(
        "SandboxService.GetSandboxOperations",
        &env,
        clients
            .sandbox
            .get_sandbox_operations(generated::OperationsRequest {
                account_id: account_id.clone(),
                from: Some(timestamp_now_minus(60 * 60)),
                to: Some(timestamp_now()),
                state: None,
                figi: Some(instrument.figi.clone()),
            }),
    )
    .await?;
    ensure!(
        operations
            .operations
            .iter()
            .any(|operation| !operation.trades.is_empty()),
        "sandbox operations did not expose fills for recent market round trip"
    );

    eprintln!("SANDBOX_SUBMIT_METHOD method={method:?} buy=filled sell=filled position_restored=true fill_snapshot=per_order_broker_state_verified");
        }
    Ok(())
    })
    .catch_unwind()
    .await;
    let execution_cleanup = execution_clients.disconnect_all().await;
    let cleanup_result = cleanup_after_execution_drain(execution_cleanup, cleanup.cleanup()).await;
    finish_with_cleanup(body, cleanup_result).await
}

/// Reconciles an explicitly confirmed position left behind by an interrupted market-fill run.
///
/// The venue can apply an ambiguous submit after the client gave up on it, so an aborted run can
/// leave a residual no cleanup guard ever saw. This sells the observed residual back to flat and
/// reports both quantities. Run it only through the separate `sandbox-repair` target and provide
/// `TBANK_SANDBOX_REPAIR_EXPECTED_RESIDUAL` with the exact positive quantity expected from the
/// interrupted test. The observed account position must match before any order is submitted.
#[cfg(all(
    feature = "sandbox-repair-tests",
    not(feature = "sandbox-futures-tests")
))]
#[tokio::test]
#[ignore]
async fn sandbox_reconcile_residual_position() -> Result<()> {
    require_sandbox_preflight().await?;
    let (env, mut clients) = sandbox_context().await?;
    let account_id = env
        .account_id
        .clone()
        .context("account id required for residual reconciliation")?;
    require_existing_sandbox_account(&env, &mut clients, &account_id).await?;

    let instrument = load_instrument(&env, &mut clients).await?;
    let residual = sandbox_position_quantity(&env, &mut clients, &account_id, &instrument).await?;
    if residual == 0 {
        println!("no residual position for {}", instrument.instrument_uid);
        return Ok(());
    }
    let expected_residual = env::var(SANDBOX_REPAIR_EXPECTED_RESIDUAL_ENV)
        .context("expected residual quantity is required for the explicit sandbox repair target")?
        .parse::<i64>()
        .context("expected residual quantity must be an integer")?;
    ensure!(
        expected_residual > 0 && residual == expected_residual,
        "refusing to repair an unexpected position: expected={expected_residual} actual={residual} instrument_uid={}",
        instrument.instrument_uid
    );
    let lot = i64::from(instrument.lot);
    ensure!(
        residual > 0 && residual % lot == 0,
        "residual position is not a whole number of lots to sell: residual={residual} lot={lot} instrument_uid={}",
        instrument.instrument_uid
    );

    let mut execution_clients = SandboxExecutionClients::default();
    let body = AssertUnwindSafe(async {
        let execution = execution_clients
            .connect(&env, &account_id, true)
            .await
            .context("connect execution client for residual reconciliation")?;
        let current_residual =
            sandbox_position_quantity(&env, &mut clients, &account_id, &instrument).await?;
        ensure!(
            current_residual == expected_residual,
            "refusing to repair a position that changed during preflight: expected={expected_residual} actual={current_residual} instrument_uid={}",
            instrument.instrument_uid
        );
        let sell = submit_market_order_with_client(
            execution,
            &adapter_instrument(&instrument)?,
            OrderDirection::Sell,
            residual / lot,
        )
        .await?;
        ensure!(
            sell.order_status == OrderStatus::Filled,
            "residual reconciliation sell did not fill: status={} residual={residual} instrument_uid={}",
            sell.order_status,
            instrument.instrument_uid
        );

        let after = sandbox_position_quantity(&env, &mut clients, &account_id, &instrument).await?;
        println!(
            "reconciled {}: residual {residual} -> {after}",
            instrument.instrument_uid
        );
        ensure!(
            after == 0,
            "residual reconciliation left a position behind: before={residual} after={after} instrument_uid={}",
            instrument.instrument_uid
        );
        Ok(())
    })
    .catch_unwind()
    .await;
    let cleanup = execution_clients.disconnect_all().await;
    finish_with_cleanup(body, cleanup).await
}

#[cfg(all(feature = "sandbox-futures-tests", not(feature = "sandbox-tests")))]
#[tokio::test]
#[ignore]
async fn sandbox_futures_readonly() -> Result<()> {
    let (env, mut clients) = sandbox_futures_context().await?;
    let account_id = env
        .account_id
        .clone()
        .context("account id required for futures read-only sandbox test")?;
    require_futures_sandbox_preflight(&env, &mut clients, &account_id).await?;

    let instrument = load_instrument(&env, &mut clients).await?;
    ensure!(
        instrument.is_futures,
        "futures sandbox resolved a non-futures instrument"
    );
    let position_quantity =
        sandbox_position_quantity(&env, &mut clients, &account_id, &instrument).await?;
    let active_orders = call(
        "SandboxService.GetSandboxOrders",
        &env,
        clients.sandbox.get_sandbox_orders(GetOrdersRequest {
            account_id: account_id.clone(),
            advanced_filters: None,
        }),
    )
    .await?;
    let instrument_order_count = active_orders
        .orders
        .iter()
        .filter(|order| order.instrument_uid == instrument.instrument_uid)
        .count();
    let active_stops = call(
        "SandboxService.GetSandboxStopOrders",
        &env,
        clients
            .sandbox
            .get_sandbox_stop_orders(GetStopOrdersRequest {
                account_id: account_id.clone(),
                status: StopOrderStatusOption::StopOrderStatusActive as i32,
                from: None,
                to: None,
            }),
    )
    .await?;
    let instrument_stop_count = active_stops
        .stop_orders
        .iter()
        .filter(|stop| stop.instrument_uid == instrument.instrument_uid)
        .count();

    eprintln!(
        "sandbox futures residual state: instrument={} position={position_quantity} active_orders={instrument_order_count} active_stop_orders={instrument_stop_count}",
        instrument.ticker
    );
    ensure!(
        position_quantity == 0,
        "futures read-only probe found residual instrument position: quantity={position_quantity}"
    );
    ensure!(
        instrument_order_count == 0,
        "futures read-only probe found active instrument orders: count={instrument_order_count}"
    );
    ensure!(
        instrument_stop_count == 0,
        "futures read-only probe found active instrument stop orders: count={instrument_stop_count}"
    );
    let mut execution_clients = SandboxExecutionClients::default();
    let body = AssertUnwindSafe(async {
        let execution = execution_clients
            .connect(&env, &account_id, false)
            .await
            .context("connect read-only futures execution client")?;
        ensure!(
            execution.initial_account_state.account_id
                == ExecutionClient::account_id(&execution.client),
            "futures read-only execution client account id mismatch"
        );
        Ok(())
    })
    .catch_unwind()
    .await;
    let cleanup = execution_clients.disconnect_all().await;
    finish_with_cleanup(body, cleanup).await?;
    Ok(())
}

#[cfg(all(feature = "sandbox-futures-tests", not(feature = "sandbox-tests")))]
#[tokio::test]
#[ignore]
async fn sandbox_futures_market_fill() -> Result<()> {
    let (env, mut clients) = sandbox_futures_context().await?;
    let account_id = env
        .account_id
        .clone()
        .context("account id required for futures market-fill sandbox test")?;
    require_futures_sandbox_preflight(&env, &mut clients, &account_id).await?;

    let instrument = load_instrument(&env, &mut clients).await?;
    ensure!(
        instrument.is_futures,
        "futures sandbox resolved a non-futures instrument"
    );
    ensure!(
        !instrument.figi.is_empty(),
        "FutureBy returned no FIGI required for operations acceptance"
    );
    if !require_sandbox_order_availability(
        &env,
        &mut clients,
        &instrument,
        true,
        "futures market-fill sandbox test",
    )
    .await?
    {
        return Ok(());
    }

    let price = last_price(&env, &mut clients, &instrument.instrument_uid).await?;
    ensure!(price > Decimal::ZERO, "futures last price must be positive");
    ensure_rub_balance(
        &env,
        &mut clients,
        &account_id,
        futures_initial_margin(&instrument, OrderSide::Buy)?,
    )
    .await?;

    let before = sandbox_position_quantity(&env, &mut clients, &account_id, &instrument).await?;
    let mut cleanup = MarketFillCleanupGuard::new(env.clone(), clients.clone(), account_id.clone());
    cleanup.track_position(instrument.clone(), before);
    let mut execution_clients = SandboxExecutionClients::default();

    let body = AssertUnwindSafe(async {
        let adapter_instrument = adapter_instrument(&instrument)?;
        let execution = execution_clients
            .connect(&env, &account_id, true)
            .await
            .context("connect execution client for futures market-fill buy")?;
        let history_start = sandbox_fill_history_start();
        cleanup.arm();
        let buy = submit_market_order_with_client(
            execution,
            &adapter_instrument,
            OrderDirection::Buy,
            1,
        )
        .await?;
        ensure!(
            buy.order_status == OrderStatus::Filled,
            "futures market buy did not fill: status={}",
            buy.order_status
        );
        wait_for_position_report(&execution.client, buy.instrument_id).await?;

        let after_buy =
            sandbox_position_quantity(&env, &mut clients, &account_id, &instrument).await?;
        ensure!(
            after_buy >= before + one_order_position_delta(&instrument),
            "futures position did not increase by one lot after buy: before={before} after_buy={after_buy} lot={}",
            instrument.lot
        );

        // Keep buy, sell, and history reconciliation on one client. If the local index has no
        // mapping, the adapter tries GetOrderState and keeps the snapshot incomplete if unresolved.
        let sell = submit_market_order_with_client(
            execution,
            &adapter_instrument,
            OrderDirection::Sell,
            1,
        )
        .await?;
        ensure!(
            sell.order_status == OrderStatus::Filled,
            "futures market sell did not fill: status={} residual_position={}",
            sell.order_status,
            after_buy
        );

        let after_sell =
            sandbox_position_quantity(&env, &mut clients, &account_id, &instrument).await?;
        ensure!(
            after_sell == before,
            "futures market-fill left residual position: before={before} after_sell={after_sell}"
        );
        cleanup.disarm();

        let reports = wait_for_fill_reports(
            &execution.client,
            buy.instrument_id,
            &[buy.venue_order_id, sell.venue_order_id],
            history_start,
            |reports| {
                reports
                    .iter()
                    .any(|report| report.order_side == OrderSide::Buy)
                    && reports
                        .iter()
                        .any(|report| report.order_side == OrderSide::Sell)
            },
        )
        .await?;

        let operations = call(
            "SandboxService.GetSandboxOperations",
            &env,
            clients
                .sandbox
                .get_sandbox_operations(generated::OperationsRequest {
                    account_id: account_id.clone(),
                    from: Some(timestamp_now_minus(60 * 60)),
                    to: Some(timestamp_now()),
                    state: None,
                    figi: Some(instrument.figi.clone()),
                }),
        )
        .await?;
        let expected_prices = sandbox_operations_trade_prices_in_points(&operations, &instrument)?;
        ensure!(
            !expected_prices.is_empty(),
            "sandbox futures operations did not expose fill prices"
        );

        for report in reports.iter() {
            ensure!(
                expected_prices
                    .iter()
                    .any(|expected| *expected == report.last_px.as_decimal()),
                "futures fill report price is not in Nautilus points: last_px={}",
                report.last_px
            );
        }
        for (label, report) in [("buy", &buy), ("sell", &sell)] {
            let avg_px = report
                .avg_px
                .with_context(|| format!("futures {label} report has no average price"))?;
            ensure!(
                expected_prices.contains(&avg_px),
                "futures {label} order report average price is not in Nautilus points: avg_px={avg_px}"
            );
        }

        Ok(())
    })
    .catch_unwind()
    .await;
    let execution_cleanup = execution_clients.disconnect_all().await;
    let cleanup_result = cleanup_after_execution_drain(execution_cleanup, cleanup.cleanup()).await;
    finish_with_cleanup(body, cleanup_result).await
}

#[cfg(all(feature = "sandbox-futures-tests", not(feature = "sandbox-tests")))]
#[tokio::test]
#[ignore]
async fn sandbox_futures_stop_lifecycle() -> Result<()> {
    let (env, mut clients) = sandbox_futures_context().await?;
    let account_id = env
        .account_id
        .clone()
        .context("account id required for futures stop-order sandbox test")?;
    require_futures_sandbox_preflight(&env, &mut clients, &account_id)
        .await
        .context("futures stop-order sandbox preflight")?;

    let instrument = load_instrument(&env, &mut clients)
        .await
        .context("load futures instrument for stop-order sandbox test")?;
    ensure!(
        instrument.is_futures,
        "futures sandbox resolved a non-futures instrument"
    );
    if !require_sandbox_order_availability(
        &env,
        &mut clients,
        &instrument,
        true,
        "futures stop-order sandbox test",
    )
    .await
    .context("check futures stop-order sandbox availability")?
    {
        return Ok(());
    }
    ensure_rub_balance(
        &env,
        &mut clients,
        &account_id,
        futures_initial_margin(&instrument, OrderSide::Buy)?,
    )
    .await
    .context("ensure futures stop-order sandbox margin balance")?;
    let last_price = last_price(&env, &mut clients, &instrument.instrument_uid)
        .await
        .context("read futures stop-order sandbox last price")?;
    ensure!(
        last_price > Decimal::ZERO,
        "futures last price must be positive"
    );
    let stop_price = ceil_to_tick(
        last_price * Decimal::from(2),
        instrument.min_price_increment,
    )?;
    let history_start = recent_history_start();
    let mut cleanup = CleanupGuard::new(env.clone(), clients.clone(), account_id.clone());
    let mut execution_clients = SandboxExecutionClients::default();

    let body = AssertUnwindSafe(async {
        let adapter_instrument = adapter_instrument(&instrument)?;
        let execution = execution_clients
            .connect(&env, &account_id, true)
            .await
            .context("connect execution client for futures stop order")?;
        let submitted = execution
            .submit(submit_command(
                &adapter_instrument,
                OrderSide::Buy,
                OrderType::StopMarket,
                TimeInForce::Gtc,
                None,
                Some(stop_price),
                1,
            )?)
            .await
            .context("submit futures stop order through Nautilus")?
            .expect_report("submit futures stop order through Nautilus")?;
        cleanup.track_stop_order(submitted.venue_order_id.to_string());
        ensure!(
            submitted.order_status == OrderStatus::Accepted,
            "futures stop order was not accepted: {}",
            submitted.order_status
        );
        ensure!(submitted.order_type == OrderType::StopMarket);
        ensure_eq_decimal_price(
            submitted.trigger_price.as_ref(),
            stop_price,
            "futures stop submit trigger price",
        )?;
        let broker_stops = call(
            "SandboxService.GetSandboxStopOrders",
            &env,
            clients
                .sandbox
                .get_sandbox_stop_orders(GetStopOrdersRequest {
                    account_id: account_id.clone(),
                    status: StopOrderStatusOption::StopOrderStatusActive as i32,
                    from: None,
                    to: None,
                }),
        )
        .await?;
        let broker_stop = broker_stops
            .stop_orders
            .iter()
            .find(|stop| stop.stop_order_id == submitted.venue_order_id.to_string())
            .context("sandbox futures stop order was not returned by the broker")?;
        ensure_futures_stop_wire_price(broker_stop, stop_price)?;

        let client_order_id = submitted
            .client_order_id
            .context("futures stop submit report has no client_order_id")?;
        let venue_order_id = submitted.venue_order_id;
        execution.disconnect().await?;

        let execution = execution_clients
            .connect(&env, &account_id, true)
            .await
            .context("reconnect execution client for futures stop recovery")?;
        let recovered = ExecutionClient::generate_order_status_report(
            &execution.client,
            &GenerateOrderStatusReport::new(
                UUID4::new(),
                UnixNanos::from(1),
                Some(submitted.instrument_id),
                Some(client_order_id),
                Some(venue_order_id),
                None,
                None,
            ),
        )
        .await?
        .context("restarted client did not recover the futures stop order")?;
        ensure!(recovered.order_type == OrderType::StopMarket);
        ensure!(recovered.order_status == OrderStatus::Accepted);
        ensure_eq_decimal_price(
            recovered.trigger_price.as_ref(),
            stop_price,
            "futures stop recovery trigger price",
        )?;

        let canceled = cancel_through_nautilus(&execution.client, &recovered).await?;
        ensure!(canceled.order_status == OrderStatus::Canceled);
        let reports = wait_for_order_reports(
            &execution.client,
            submitted.instrument_id,
            history_start,
            |reports| {
                reports.iter().any(|report| {
                    report.venue_order_id == venue_order_id
                        && report.order_type == OrderType::StopMarket
                        && report.order_status == OrderStatus::Canceled
                        && report
                            .trigger_price
                            .is_some_and(|price| price.as_decimal() == stop_price)
                })
            },
        )
        .await?;
        ensure!(!reports.is_empty());
        execution.disconnect().await?;

        let mass_execution = execution_clients
            .connect(&env, &account_id, true)
            .await
            .context("connect execution client for futures stop mass-status recovery")?;
        wait_for_mass_order_report(&mass_execution.client, |reports| {
            reports.iter().any(|report| {
                report.venue_order_id == venue_order_id
                    && report.order_type == OrderType::StopMarket
                    && report.order_status == OrderStatus::Canceled
                    && report
                        .trigger_price
                        .is_some_and(|price| price.as_decimal() == stop_price)
            })
        })
        .await?;
        mass_execution.disconnect().await?;

        Ok(())
    })
    .catch_unwind()
    .await;
    let execution_cleanup = execution_clients.disconnect_all().await;
    let cleanup_result = cleanup_after_execution_drain(execution_cleanup, cleanup.cleanup()).await;
    finish_with_cleanup(body, cleanup_result).await
}

#[cfg(feature = "sandbox-futures-tests")]
fn ensure_eq_decimal_price(
    actual: Option<&Price>,
    expected: Decimal,
    description: &str,
) -> Result<()> {
    ensure!(
        actual.is_some_and(|price| price.as_decimal() == expected),
        "{description} mismatch: expected={expected}"
    );
    Ok(())
}

#[cfg(feature = "sandbox-tests")]
#[test]
fn sandbox_redaction_diagnostics_do_not_leak_token_or_metadata() -> Result<()> {
    let token_value = "secret-sandbox-token";
    let token = SecretString::from(token_value);
    let interceptor = TbankAuthInterceptor::new(Arc::new(token.clone()))?;
    let debug = format!("{interceptor:?}");
    ensure!(
        !debug.contains(token_value),
        "interceptor Debug leaked token"
    );
    ensure!(
        !debug.contains("Bearer"),
        "interceptor Debug leaked bearer prefix"
    );
    ensure!(
        !debug.contains("Authorization"),
        "interceptor Debug leaked authorization metadata"
    );

    let env = SandboxEnv {
        token: Arc::new(token),
        account_id: Some("sandbox-account".to_string()),
        pay_in_rub: None,
        instrument: InstrumentSpec::from_env()?,
    };
    let mut status = Status::unauthenticated(
        "Bearer secret-sandbox-token Authorization metadata sandbox-account",
    );
    status
        .metadata_mut()
        .insert("authorization", "secret-sandbox-token".parse().unwrap());
    let message = sanitize_status(&status, "UnitTest.Request", &env);
    ensure!(
        !message.contains(token_value),
        "sanitized status leaked token"
    );
    ensure!(
        !message.contains("Bearer"),
        "sanitized status leaked bearer prefix"
    );
    ensure!(
        !message.contains("Authorization"),
        "sanitized status leaked authorization metadata"
    );
    ensure!(message.contains("token_present=true"));
    ensure!(message.contains("account_id_present=true"));
    ensure!(message.contains("endpoint_host=sandbox-invest-public-api.tbank.ru"));
    ensure!(
        !message.contains("sandbox-account"),
        "sanitized status leaked account identity"
    );
    ensure!(
        sanitize_status(&Status::invalid_argument("30099"), "UnitTest.Request", &env)
            .contains("broker_code=Some(30099)")
    );
    ensure!(
        sanitize_status(
            &Status::resource_exhausted("broker quota is unknown for RPC CancelSandboxOrders"),
            "UnitTest.Request",
            &env
        )
        .contains("quota_unknown=true")
    );
    Ok(())
}

#[cfg(feature = "sandbox-futures-tests")]
#[test]
fn futures_search_uses_nearest_unexpired_contract_matching_base_ticker() {
    fn future(ticker: &str, class_code: &str, last_trade_seconds: i64) -> generated::Future {
        generated::Future {
            ticker: ticker.to_string(),
            class_code: class_code.to_string(),
            currency: RUB_CURRENCY.to_string(),
            last_trade_date: Some(Timestamp {
                seconds: last_trade_seconds,
                nanos: 0,
            }),
            ..generated::Future::default()
        }
    }

    let now = 1_000;
    let futures = vec![
        future("SiU6", "SPBFUT", 999),
        future("SiZ6", "SPBFUT", 2_000),
        future("Si-3.27", "SPBFUT", 3_000),
        future("USDRUBF", "SPBFUT", 1_500),
        future("SiH7", "TQBR", 5_000),
    ];

    let selected = select_active_future(&futures, "Si", now).expect("active Si should be found");
    assert_eq!(selected.ticker, "SiZ6");
    assert!(select_active_future(&futures[..1], "Si", now).is_none());
    assert!(matches_futures_search_ticker("Si", "Si-12.26"));
    assert!(!matches_futures_search_ticker("Si", "USDRUBF"));
}

#[cfg(all(feature = "sandbox-tests", not(feature = "sandbox-futures-tests")))]
async fn acknowledged_book_stream(
    env: &SandboxEnv,
    clients: &mut Clients,
    instrument: &InstrumentMeta,
    source: generated::OrderBookType,
) -> Result<Option<tonic::Streaming<generated::MarketDataResponse>>> {
    let mut stream = call(
        "MarketDataStreamService.MarketDataServerSideStream",
        env,
        clients.market_data_stream.market_data_server_side_stream(
            generated::MarketDataServerSideStreamRequest {
                subscribe_order_book_request: Some(generated::SubscribeOrderBookRequest {
                    subscription_action: SubscriptionAction::Subscribe as i32,
                    instruments: vec![generated::OrderBookInstrument {
                        instrument_id: instrument.instrument_uid.clone(),
                        depth: 10,
                        order_book_type: source as i32,
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
        ),
    )
    .await?;
    let acknowledged = timeout(Duration::from_secs(20), async {
        loop {
            let message = stream
                .next()
                .await
                .context("book stream closed before acknowledgement")?
                .map_err(|status| {
                    anyhow!(sanitize_status(
                        &status,
                        "MarketDataStreamService.MarketDataServerSideStream",
                        env
                    ))
                })?;
            if let Some(MarketDataPayload::SubscribeOrderBookResponse(response)) = message.payload {
                let subscription = response
                    .order_book_subscriptions
                    .iter()
                    .find(|s| s.instrument_uid == instrument.instrument_uid && s.depth == 10)
                    .context("book acknowledgement omitted requested instrument/depth")?;
                let status = SubscriptionStatus::try_from(subscription.subscription_status)
                    .context("unknown book subscription status")?;
                if status == SubscriptionStatus::SourceIsInvalid
                    || (source == generated::OrderBookType::OrderbookTypeDealer
                        && status == SubscriptionStatus::InstrumentNotFound)
                {
                    eprintln!(
                        "CAPABILITY_SKIP source={source:?} depth=10 status={}",
                        subscription_status_name(subscription.subscription_status)
                    );
                    return Ok::<bool, anyhow::Error>(false);
                }
                ensure!(
                    status == SubscriptionStatus::Success,
                    "book subscription rejected: {}",
                    subscription_status_name(subscription.subscription_status)
                );
                ensure!(
                    subscription.order_book_type == source as i32,
                    "broker acknowledgement changed selected book source"
                );
                return Ok(true);
            }
        }
    })
    .await
    .context("book acknowledgement deadline expired")??;
    Ok(acknowledged.then_some(stream))
}

#[cfg(all(feature = "sandbox-tests", not(feature = "sandbox-futures-tests")))]
#[tokio::test]
#[ignore]
async fn sandbox_dual_book_acknowledgements() -> Result<()> {
    require_sandbox_preflight().await?;
    let (env, mut clients) = sandbox_context().await?;
    let instrument = load_instrument(&env, &mut clients).await?;
    let Some(exchange) = acknowledged_book_stream(
        &env,
        &mut clients,
        &instrument,
        generated::OrderBookType::OrderbookTypeExchange,
    )
    .await?
    else {
        return Ok(());
    };
    let Some(dealer) = acknowledged_book_stream(
        &env,
        &mut clients,
        &instrument,
        generated::OrderBookType::OrderbookTypeDealer,
    )
    .await?
    else {
        return Ok(());
    };
    // Keep dealer connected while exchange is closed and opened again. No freshness threshold or
    // first-payload requirement is imposed: availability is the broker's acknowledgement.
    drop(exchange);
    let exchange = acknowledged_book_stream(
        &env,
        &mut clients,
        &instrument,
        generated::OrderBookType::OrderbookTypeExchange,
    )
    .await?;
    ensure!(
        exchange.is_some(),
        "exchange availability changed during independent resubscribe"
    );
    eprintln!(
        "BROKER_DUAL_BOOK_ACK exchange=ok dealer=ok exchange_resubscribe=ok; payload delivery and adapter network-recovery not asserted"
    );
    drop(dealer);
    Ok(())
}
