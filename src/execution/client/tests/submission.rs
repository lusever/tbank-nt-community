use super::TbankCommandError;

#[test]
fn confirm_margin_trade_param_overrides_global_default() {
    let params = Params::new([(TBANK_CONFIRM_MARGIN_TRADE_PARAM.to_string(), json!(false))].into());
    assert!(!confirm_margin_trade_for_submit(true, Some(&params)));

    let params = Params::new([(TBANK_CONFIRM_MARGIN_TRADE_PARAM.to_string(), json!(true))].into());
    assert!(confirm_margin_trade_for_submit(false, Some(&params)));

    assert!(confirm_margin_trade_for_submit(true, None));
    assert!(!confirm_margin_trade_for_submit(false, None));
}

#[tokio::test]
async fn unsupported_submit_flags_are_rejected_before_order_preparation() {
    for (flag, expected_message) in [
        ("reduce_only", "does not support reduce-only orders"),
        ("post_only", "does not support post-only orders"),
        ("quote_quantity", "quantity in instrument units"),
    ] {
        let mut client = test_client(TbankExecutionClientConfig {
            environment: TbankEnvironment::Live,
            enable_trading: true,
            allow_live_trading: true,
            account_id: Some("account-1".to_string()),
            ..TbankExecutionClientConfig::default()
        });
        let mut cmd = submit_order_cmd_for("SBER_TQBR.MOEX", OrderType::Limit, None);
        match flag {
            "reduce_only" => cmd.order_init.reduce_only = true,
            "post_only" => cmd.order_init.post_only = true,
            "quote_quantity" => cmd.order_init.quote_quantity = true,
            _ => unreachable!(),
        }

        let error = super::submit::prepare_nautilus_order(&mut client.runtime, cmd)
            .await
            .err()
            .expect("unsupported order semantics must fail closed");

        assert!(error.to_string().contains(expected_message));
        assert!(client.runtime.pending_submits.lock().unwrap().is_empty());
    }
}
#[test]
fn nautilus_trailing_order_maps_to_native_submit_params() {
    let mut cmd = submit_order_cmd_for("SBER_TQBR.MOEX", OrderType::TrailingStopLimit, None);
    cmd.order_init.activation_price = Some(Price::from("275.00"));
    cmd.order_init.trailing_offset = Some(Decimal::from(125));
    cmd.order_init.trailing_offset_type = Some(TrailingOffsetType::BasisPoints);
    cmd.order_init.limit_offset = Some(Decimal::from(50));
    cmd.order_init.trigger_type = Some(TriggerType::LastPrice);

    let params = trailing_stop_params(&cmd.order_init).unwrap().unwrap();
    assert_eq!(params.activation_price, Some(Decimal::from(275)));
    assert_eq!(params.trailing_offset, Decimal::from(125));
    assert_eq!(params.trailing_offset_type, TrailingOffsetType::BasisPoints);
    assert_eq!(params.limit_offset, Some(Decimal::from(50)));
    assert_eq!(params.trigger_type, Some(TriggerType::LastPrice));
}

#[test]
fn reconciliation_report_filters_match_upstream_command_contracts() {
    let account_id = AccountId::from("TBANK-account-1");
    let instrument_id = InstrumentId::from("SBER_TQBR.MOEX");
    let other_instrument_id = InstrumentId::from("GAZP_TQBR.MOEX");
    let ts = UnixNanos::from(200);
    let order = OrderStatusReport::new(
        account_id,
        instrument_id,
        Some(ClientOrderId::from("order-1")),
        VenueOrderId::from("venue-1"),
        Some(OrderSide::Buy),
        OrderType::Limit,
        TimeInForce::Gtc,
        OrderStatus::Accepted,
        Quantity::from(1),
        Quantity::from(0),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    );
    let order_cmd = GenerateOrderStatusReports::new(
        UUID4::new(),
        ts,
        true,
        Some(instrument_id),
        Some(UnixNanos::from(100)),
        Some(UnixNanos::from(300)),
        None,
        None,
    );
    assert!(super::nautilus::order_report_matches_command(
        &order, &order_cmd
    ));
    let wrong_order_cmd = GenerateOrderStatusReports::new(
        UUID4::new(),
        ts,
        false,
        Some(other_instrument_id),
        None,
        None,
        None,
        None,
    );
    assert!(!super::nautilus::order_report_matches_command(
        &order,
        &wrong_order_cmd
    ));
    let mut terminal_order = order.clone();
    terminal_order.order_status = OrderStatus::Filled;
    assert!(!super::nautilus::order_report_matches_command(
        &terminal_order,
        &order_cmd
    ));
    let mut early_order = order.clone();
    early_order.ts_last = UnixNanos::from(50);
    assert!(super::nautilus::order_report_matches_command(
        &early_order,
        &order_cmd
    ));
    let mut late_order = order.clone();
    late_order.ts_last = UnixNanos::from(350);
    assert!(super::nautilus::order_report_matches_command(
        &late_order,
        &order_cmd
    ));

    let history_cmd = GenerateOrderStatusReports::new(
        UUID4::new(),
        ts,
        false,
        Some(instrument_id),
        Some(UnixNanos::from(100)),
        Some(UnixNanos::from(300)),
        None,
        None,
    );
    let mut terminal_before = terminal_order.clone();
    terminal_before.ts_last = UnixNanos::from(99);
    assert!(!super::nautilus::order_report_matches_command(
        &terminal_before,
        &history_cmd
    ));
    for bound in [100, 300] {
        let mut terminal_at_bound = terminal_order.clone();
        terminal_at_bound.ts_last = UnixNanos::from(bound);
        assert!(super::nautilus::order_report_matches_command(
            &terminal_at_bound,
            &history_cmd
        ));
    }
    let mut terminal_after = terminal_order;
    terminal_after.ts_last = UnixNanos::from(301);
    assert!(!super::nautilus::order_report_matches_command(
        &terminal_after,
        &history_cmd
    ));

    let fill = FillReport::new(
        account_id,
        instrument_id,
        VenueOrderId::from("venue-1"),
        TradeId::from("trade-1"),
        OrderSide::Buy,
        Quantity::from(1),
        Price::from("100.00"),
        Money::from_decimal(Decimal::ZERO, Currency::from("RUB")).unwrap(),
        LiquiditySide::NoLiquiditySide,
        Some(ClientOrderId::from("order-1")),
        None,
        ts,
        ts,
        Some(UUID4::new()),
    );
    let fill_cmd = GenerateFillReports::new(
        UUID4::new(),
        ts,
        Some(instrument_id),
        Some(VenueOrderId::from("venue-1")),
        Some(UnixNanos::from(100)),
        Some(UnixNanos::from(300)),
        None,
        None,
    );
    assert!(super::nautilus::fill_report_matches_command(
        &fill, &fill_cmd
    ));
    let wrong_fill_cmd = GenerateFillReports::new(
        UUID4::new(),
        ts,
        None,
        Some(VenueOrderId::from("venue-2")),
        None,
        None,
        None,
        None,
    );
    assert!(!super::nautilus::fill_report_matches_command(
        &fill,
        &wrong_fill_cmd
    ));
    let mut early_fill = fill.clone();
    early_fill.ts_event = UnixNanos::from(50);
    assert!(!super::nautilus::fill_report_matches_command(
        &early_fill,
        &fill_cmd
    ));

    let position = PositionStatusReport::new(
        account_id,
        instrument_id,
        PositionSide::Long,
        Quantity::from(1),
        ts,
        ts,
        Some(UUID4::new()),
        None,
        None,
    );
    let position_cmd = GeneratePositionStatusReports::new(
        UUID4::new(),
        ts,
        Some(instrument_id),
        Some(UnixNanos::from(100)),
        Some(UnixNanos::from(300)),
        None,
        None,
    );
    assert!(super::nautilus::position_report_matches_command(
        &position,
        &position_cmd
    ));
    let wrong_position_cmd = GeneratePositionStatusReports::new(
        UUID4::new(),
        ts,
        Some(other_instrument_id),
        None,
        None,
        None,
        None,
    );
    assert!(!super::nautilus::position_report_matches_command(
        &position,
        &wrong_position_cmd
    ));
}

#[test]
fn execution_client_lifecycle_is_idempotent() {
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        ..TbankExecutionClientConfig::default()
    });
    let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);

    assert!(
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::start(&mut client)
            .is_ok()
    );
    assert!(
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::start(&mut client)
            .is_ok()
    );
    assert!(
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::stop(&mut client)
            .is_ok()
    );
    assert!(
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::stop(&mut client)
            .is_ok()
    );
    assert!(!client.is_connected());
}

#[tokio::test]
async fn execution_client_connect_and_disconnect_are_idempotent() {
    let service = MockOrdersService::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        ..TbankExecutionClientConfig::default()
    });

    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();
    assert!(client.runtime.is_connected());
    client.disconnect();
    client.disconnect();
    assert!(!client.runtime.is_connected());
}

#[tokio::test]
async fn admitted_submit_remains_owned_across_disconnect_and_reconnect() {
    let service = MockOrdersService::default();
    let calls = Arc::clone(&service.calls);
    let post_started = Arc::new(tokio::sync::Notify::new());
    let post_release = Arc::new(tokio::sync::Notify::new());
    *service.post_gate.lock().unwrap() = Some(MockPostOrderGate {
        started: Arc::clone(&post_started),
        release: Arc::clone(&post_release),
    });
    let operations = MockOperationsService::default();
    *operations.portfolio_response.lock().unwrap() = Some(PortfolioResponse::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .add_service(OperationsServiceServer::new(operations))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert("SBER_TQBR.MOEX".to_string(), sber_metadata());
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    let cmd = submit_order_cmd(None);
    let client_order_id = cmd.client_order_id;
    let expected_request_id = tbank_broker_request_id_for_client_order_id(client_order_id.as_str());
    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order(
        &client, cmd,
    )
    .unwrap();
    assert!(matches!(
        tokio::time::timeout(std::time::Duration::from_secs(2), receiver.recv())
            .await
            .unwrap(),
        Some(ExecutionEvent::Order(OrderEventAny::Submitted(_)))
    ));
    tokio::time::timeout(std::time::Duration::from_secs(2), post_started.notified())
        .await
        .expect("submit RPC did not reach the controlled server");
    assert_eq!(client.task_owner.operation_tasks.len(), 1);

    {
        let disconnect = client.disconnect_async();
        tokio::pin!(disconnect);
        let early_result = tokio::select! {
            result = &mut disconnect => Some(result),
            _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => None,
        };
        assert!(
            early_result.is_none(),
            "disconnect returned before the admitted submit reached an outcome"
        );
        post_release.notify_one();
        disconnect.await.unwrap();
    }
    assert!(!client.runtime.is_connected());
    assert!(client.task_owner.operation_tasks.is_empty());

    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();
    assert!(client.runtime.is_connected());
    assert!(client.task_owner.operation_tasks.is_empty());
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].order_id, expected_request_id);
    }

    let accepted = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Some(ExecutionEvent::Report(ExecutionReport::Order(report))) =
                receiver.recv().await
                && report.order_status == OrderStatus::Accepted
            {
                break report;
            }
        }
    })
    .await
    .expect("admitted submit did not publish its accepted broker outcome");
    assert_eq!(accepted.client_order_id, Some(client_order_id));
    assert_eq!(
        client.runtime.known_broker_order_identity(Some(&client_order_id), None),
        Some(TbankBrokerOrderIdentity {
            route: TbankBrokerOrderRoute::RegularOrder,
            broker_order_id: "exchange-order-1".to_string(),
        })
    );
    assert_eq!(calls.lock().unwrap().len(), 1);

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::disconnect(&mut client)
        .await
        .unwrap();
}

#[test]
fn generate_account_state_emits_without_duplicating_core_cache() {
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        ..TbankExecutionClientConfig::default()
    });
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    let balance = AccountBalance::from_total_and_free(
        Decimal::from(100),
        Decimal::from(75),
        Currency::from("RUB"),
    )
    .unwrap();

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_account_state(
        &client,
        vec![balance],
        Vec::new(),
        true,
        UnixNanos::from(100),
        None,
    )
    .unwrap();

    let event = receiver.try_recv().unwrap();
    let ExecutionEvent::Account(state) = event else {
        panic!("expected AccountState");
    };
    assert!(state.is_reported);
    assert_eq!(state.ts_event, UnixNanos::from(100));
    assert!(
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::get_account(&client)
            .is_none()
    );
}

#[tokio::test]
async fn query_account_returns_immediately_and_emits_account_state() {
    let service = MockOperationsService::default();
    let portfolio_calls = Arc::clone(&service.portfolio_calls);
    *service.portfolio_response.lock().unwrap() = Some(PortfolioResponse {
        account_id: "account-1".to_string(),
        total_amount_portfolio: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 100,
            nano: 0,
        }),
        total_amount_currencies: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 75,
            nano: 0,
        }),
        ..PortfolioResponse::default()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OperationsServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        ..TbankExecutionClientConfig::default()
    });
    client.connect_for_queries().await.unwrap();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    let cmd = QueryAccount::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("TBANK")),
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::account_id(&client),
        UUID4::new(),
        UnixNanos::from(1),
        None,
        None,
    );

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::query_account(
        &client, cmd,
    )
    .unwrap();

    let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(event, ExecutionEvent::Account(_)));
    assert_eq!(
        portfolio_calls.load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn connect_rolls_back_after_account_registration_timeout() {
    let service = MockOperationsService::default();
    *service.portfolio_response.lock().unwrap() = Some(PortfolioResponse {
        account_id: "account-1".to_string(),
        total_amount_portfolio: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 100,
            nano: 0,
        }),
        total_amount_currencies: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 75,
            nano: 0,
        }),
        ..PortfolioResponse::default()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OperationsServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        account_registration_timeout: std::time::Duration::from_millis(20),
        ..TbankExecutionClientConfig::default()
    });
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);

    let error = client.connect().await.unwrap_err();

    let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(event, ExecutionEvent::Account(_)));
    assert!(
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::get_account(&client)
            .is_none()
    );
    assert!(error.to_string().contains("account registration"));
    assert!(!error.to_string().contains("account-1"));
    assert!(!client.runtime.is_connected());
}

#[tokio::test]
async fn account_registration_gate_observes_nautilus_cache() {
    let account_id = AccountId::from("TBANK-account-1");
    let cache = Rc::new(RefCell::new(Cache::default()));
    let core = ExecutionClientCore::new(
        TraderId::from("TRADER-001"),
        ClientId::from("TBANK"),
        Venue::from("MOEX"),
        OmsType::Netting,
        account_id,
        AccountType::Margin,
        None,
        cache.clone(),
    );
    let client = TbankExecutionClient::new(
        core,
        TbankExecutionClientConfig {
            account_id: Some("account-1".to_string()),
            account_registration_timeout: std::time::Duration::from_secs(1),
            ..TbankExecutionClientConfig::default()
        },
    );
    let state = |ts: u64| AccountState::new(
        account_id, AccountType::Margin, Vec::new(), Vec::new(), true, UUID4::new(),
        UnixNanos::from(ts), UnixNanos::from(ts), None,
    );
    cache.borrow_mut().update_account_state(&state(1)).unwrap();
    let startup = state(2);
    let ready = client.await_account_registered(Some(startup.event_id));
    tokio::pin!(ready);
    assert!(futures_util::poll!(&mut ready).is_pending(), "stale cached balance must not admit submissions");
    cache.borrow_mut().update_account_state(&startup).unwrap();
    cache.borrow_mut().update_account_state(&state(3)).unwrap();
    ready.await.unwrap();
    assert!(client.await_account_registered(None).await.is_err());
}

#[tokio::test]
async fn order_stream_reconnect_reconciles_before_consuming_reopened_events() {
    let client_order_id = ClientOrderId::from("524b1a03-efdd-4cd0-bd56-7cc6570c7156");
    let venue_order_id = VenueOrderId::from("exchange-order-1");
    let orders = MockOrdersService::default();
    let get_orders_calls = Arc::clone(&orders.get_orders_calls);
    *orders.get_orders_response.lock().unwrap() = Some(GetOrdersResponse {
        orders: vec![OrderState {
            order_id: venue_order_id.to_string(),
            order_request_id: client_order_id.to_string(),
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusPartiallyfill
                as i32,
            lots_requested: 2,
            lots_executed: 1,
            direction: OrderDirection::Buy as i32,
            order_type: crate::grpc::generated::OrderType::Market as i32,
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            ..OrderState::default()
        }],
    });

    let order_stream_calls = Arc::new(AtomicU64::new(0));
    let (trades_tx, mut trades_rx) = tokio::sync::mpsc::unbounded_channel();
    let streams = ReconnectingOrdersStreamService {
        trades_requests: Some(trades_tx),
        order_stream_calls: Arc::clone(&order_stream_calls),
        initial_state: None,
        reopened_state: order_state_stream_response::OrderState {
            order_request_id: Some(client_order_id.to_string()),
            order_id: venue_order_id.to_string(),
            trade_order_id: venue_order_id.to_string(),
            account_id: "account-1".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            lot_size: 10,
            direction: OrderDirection::Buy as i32,
            order_type: crate::grpc::generated::OrderType::Market as i32,
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
            lots_requested: 2,
            lots_executed: 2,
            ..order_state_stream_response::OrderState::default()
        },
    };
    let stops = MockStopOrdersService::default();
    let operations = MockOperationsService::default();
    *operations.portfolio_response.lock().unwrap() = Some(PortfolioResponse {
        account_id: "account-1".to_string(),
        total_amount_portfolio: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 100,
            nano: 0,
        }),
        total_amount_currencies: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 100,
            nano: 0,
        }),
        ..PortfolioResponse::default()
    });
    operations
        .pages
        .lock()
        .unwrap()
        .push_back(GetOperationsByCursorResponse::default());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders))
            .add_service(OrdersStreamServiceServer::new(streams))
            .add_service(StopOrdersServiceServer::new(stops))
            .add_service(OperationsServiceServer::new(operations))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(sender);
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        reconnect_policy: crate::config::TbankReconnectPolicy {
            initial_backoff_ms: 10,
            max_backoff_ms: 10,
            jitter: false,
        },
        ..TbankExecutionClientConfig::default()
    });
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    metadata.lot = 10;
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert(metadata.instrument_id.clone(), metadata);
    client.runtime.record_broker_order_mapping(
        TbankBrokerOrderRoute::RegularOrder,
        client_order_id.as_str(),
        venue_order_id.as_str(),
    );
    nautilus_common::clients::ExecutionClient::start(&mut client).unwrap();
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    let reports = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let mut reports = Vec::new();
        while reports.len() < 2 {
            if let Some(ExecutionEvent::Report(ExecutionReport::Order(report))) =
                receiver.recv().await
                && report.client_order_id == Some(client_order_id)
            {
                reports.push(*report);
            }
        }
        reports
    })
    .await
    .expect("timed out waiting for reconciled and reopened-stream reports");

    assert_eq!(reports[0].order_status, OrderStatus::PartiallyFilled);
    assert_eq!(reports[1].order_status, OrderStatus::Filled);
    assert!(get_orders_calls.load(Ordering::SeqCst) >= 1);
    assert!(order_stream_calls.load(Ordering::SeqCst) >= 2);
    let request = tokio::time::timeout(std::time::Duration::from_secs(2), trades_rx.recv())
        .await.expect("TradesStream request timed out").unwrap();
    assert_eq!(request.ping_delay_ms, Some(10_000));
    nautilus_common::clients::ExecutionClient::disconnect(&mut client)
        .await
        .unwrap();
}

#[tokio::test]
async fn malformed_order_stream_event_is_rejected_without_reconnect() {
    let venue_order_id = VenueOrderId::from("late-exchange-order-1");
    let late_instrument_uid = "late-instrument-uid";
    let orders = MockOrdersService::default();
    let get_orders_calls = Arc::clone(&orders.get_orders_calls);
    let state_calls = Arc::clone(&orders.state_calls);
    *orders.get_orders_response.lock().unwrap() = Some(GetOrdersResponse::default());
    *orders.state_response.lock().unwrap() = Some(OrderState {
        order_id: venue_order_id.to_string(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lots_requested: 1,
        lots_executed: 1,
        direction: OrderDirection::Buy as i32,
        order_type: crate::grpc::generated::OrderType::Market as i32,
        instrument_uid: late_instrument_uid.to_string(),
        ..OrderState::default()
    });

    let lookup_started = Arc::new(AtomicBool::new(false));
    let order_stream_calls = Arc::new(AtomicU64::new(0));
    let unresolved_state = order_state_stream_response::OrderState {
        order_id: venue_order_id.to_string(),
        trade_order_id: venue_order_id.to_string(),
        account_id: "account-1".to_string(),
        instrument_uid: late_instrument_uid.to_string(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lot_size: 10,
        lots_requested: 1,
        lots_executed: 1,
        direction: OrderDirection::Buy as i32,
        order_type: crate::grpc::generated::OrderType::Market as i32,
        ..order_state_stream_response::OrderState::default()
    };
    let streams = ReconnectingOrdersStreamService {
        trades_requests: None,
        order_stream_calls: Arc::clone(&order_stream_calls),
        initial_state: Some(unresolved_state.clone()),
        reopened_state: unresolved_state,
    };
    let stops = MockStopOrdersService::default();
    let operations = MockOperationsService::default();
    *operations.portfolio_response.lock().unwrap() = Some(PortfolioResponse {
        account_id: "account-1".to_string(),
        total_amount_portfolio: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 100,
            nano: 0,
        }),
        total_amount_currencies: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 100,
            nano: 0,
        }),
        ..PortfolioResponse::default()
    });
    operations
        .pages
        .lock()
        .unwrap()
        .push_back(GetOperationsByCursorResponse::default());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let lookup_started_for_server = Arc::clone(&lookup_started);
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders))
            .add_service(OrdersStreamServiceServer::new(streams))
            .add_service(StopOrdersServiceServer::new(stops))
            .add_service(OperationsServiceServer::new(operations))
            .add_service(ShareByOnlyInstrumentsService {
                share: None,
                lookup_started: Some(lookup_started_for_server),
            })
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(sender);
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        reconnect_policy: crate::config::TbankReconnectPolicy {
            initial_backoff_ms: 10,
            max_backoff_ms: 10,
            jitter: false,
        },
        ..TbankExecutionClientConfig::default()
    });
    nautilus_common::clients::ExecutionClient::start(&mut client).unwrap();
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !lookup_started.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for unresolved metadata lookup");

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    assert_eq!(get_orders_calls.load(Ordering::SeqCst), 0);
    assert!(state_calls.lock().unwrap().is_empty());
    assert_eq!(order_stream_calls.load(Ordering::SeqCst), 1);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let mut malformed_report = false;
    while let Ok(event) = receiver.try_recv() {
        if matches!(
            event,
            ExecutionEvent::Report(ExecutionReport::Order(report))
                if report.venue_order_id == venue_order_id
        ) {
            malformed_report = true;
            break;
        }
    }
    assert!(!malformed_report);

    nautilus_common::clients::ExecutionClient::disconnect(&mut client)
        .await
        .unwrap();
}

#[tokio::test]
async fn execution_client_emits_upstream_submitted_event_before_broker_work() {
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert("SBER_TQBR.MOEX".to_string(), sber_metadata());
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    activate_test_lifecycle(&client);
    let cmd = submit_order_cmd(None);
    let client_order_id = cmd.client_order_id;

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order(&client, cmd)
        .unwrap();

    let event = receiver.recv().await.unwrap();
    let ExecutionEvent::Order(OrderEventAny::Submitted(event)) = event else {
        panic!("expected OrderSubmitted");
    };
    assert_eq!(event.client_order_id, client_order_id);
    assert_eq!(event.account_id.to_string(), "account-1");
}

#[tokio::test]
async fn pre_submit_validation_failures_emit_upstream_denied_events() {
    for (cmd, expected_reason) in [
        (
            submit_order_cmd_for("BAD.MOEX", OrderType::Market, None),
            "unsupported instrument",
        ),
        (
            submit_order_cmd_for("SBER_TQBR.MOEX", OrderType::StopLimit, None),
            "unsupported T-Bank order type",
        ),
    ] {
        let mut client = test_client(TbankExecutionClientConfig {
            account_id: Some("account-1".to_string()),
            enable_trading: true,
            allow_live_trading: true,
            ..TbankExecutionClientConfig::default()
        });
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        client.runtime.emitter.set_sender(sender);
        activate_test_lifecycle(&client);

        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order(
            &client, cmd,
        )
        .unwrap();

        let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        let ExecutionEvent::Order(OrderEventAny::Denied(event)) = event else {
            panic!("expected OrderDenied");
        };
        assert!(event.reason.as_str().contains(expected_reason));
        assert!(receiver.try_recv().is_err());
    }
}

#[tokio::test]
async fn explicit_broker_submit_rejection_emits_upstream_rejected_event() {
    let service = MockOrdersService::default();
    *service.post_error.lock().unwrap() = Some((
        Code::FailedPrecondition,
        "not enough buying power".to_string(),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert("SBER_TQBR.MOEX".to_string(), sber_metadata());
    client.connect_for_queries().await.unwrap();
    enable_test_command_admission(&client);
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    let submit_cmd = submit_order_cmd(None);
    let client_order_id = submit_cmd.client_order_id;
    // Exercise a legacy/imported route which has no admitted submit/request key yet.
    client.runtime.broker_order_index.lock().unwrap().record_client_order_route(
        TbankBrokerOrderRoute::RegularOrder, client_order_id.as_str());
    let cancel_cmd = CancelOrder::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("TBANK")),
        StrategyId::from("STRATEGY-001"),
        InstrumentId::from("SBER_TQBR.MOEX"),
        client_order_id,
        None,
        UUID4::new(),
        UnixNanos::from(1),
        None,
        None,
    );
    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::cancel_order(
        &client, cancel_cmd,
    )
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !client
            .runtime
            .broker_order_index
            .lock()
            .unwrap()
            .has_pending_cancels()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancel command did not wait for the pending submit identity");

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order(
        &client, submit_cmd,
    )
    .unwrap();

    assert!(matches!(
        receiver.recv().await,
        Some(ExecutionEvent::Order(OrderEventAny::Submitted(_)))
    ));
    let mut rejected_order_id = None;
    let mut cancel_denial_reason = None;
    for _ in 0..2 {
        let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        match event {
            ExecutionEvent::Order(OrderEventAny::Rejected(event)) => {
                assert!(event.reason.as_str().contains("not enough buying power"));
                rejected_order_id = Some(event.client_order_id);
            }
            ExecutionEvent::Order(OrderEventAny::CancelDenied(event)) => {
                cancel_denial_reason = Some(event.reason.to_string());
            }
            event => panic!("unexpected event after rejected submit: {event:?}"),
        }
    }
    let rejected_order_id = rejected_order_id.expect("submit rejection event was not emitted");
    assert!(cancel_denial_reason
        .expect("pending cancel was not denied after submit rejection")
        .contains("submission was rejected"));
    assert_eq!(
        client
            .runtime
            .broker_order_index
            .lock()
            .unwrap()
            .route_for_client_order_id(rejected_order_id.as_str()),
        None
    );
    assert!(matches!(
        client
            .runtime
            .resolve_cancel_target(rejected_order_id.as_str(), None)
            .await,
        Err(TbankAdapterError::BrokerOrderIdentityUnresolved(_))
    ));
    client.disconnect_async().await.unwrap();
}

#[tokio::test]
async fn rate_limited_submit_reconciles_instead_of_emitting_rejection() {
    let service = MockOrdersService::default();
    let state_calls = Arc::clone(&service.state_calls);
    *service.post_error.lock().unwrap() =
        Some((Code::ResourceExhausted, "too many requests".to_string()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert(metadata.instrument_id.clone(), metadata);
    client.connect_for_queries().await.unwrap();
    enable_test_command_admission(&client);
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order(
        &client,
        submit_order_cmd(None),
    )
    .unwrap();

    assert!(matches!(
        receiver.recv().await,
        Some(ExecutionEvent::Order(OrderEventAny::Submitted(_)))
    ));
    let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        event,
        ExecutionEvent::Report(ExecutionReport::Order(report))
            if report.order_status == OrderStatus::Accepted
    ));
    assert!(!state_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn successful_submit_emits_submitted_then_accepted_report() {
    let service = MockOrdersService::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert("SBER_TQBR.MOEX".to_string(), sber_metadata());
    client.connect_for_queries().await.unwrap();
    enable_test_command_admission(&client);
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order(
        &client,
        submit_order_cmd(None),
    )
    .unwrap();

    assert!(matches!(
        receiver.recv().await,
        Some(ExecutionEvent::Order(OrderEventAny::Submitted(_)))
    ));
    let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    let ExecutionEvent::Report(ExecutionReport::Order(report)) = event else {
        panic!("expected accepted OrderStatusReport");
    };
    assert_eq!(report.order_status, OrderStatus::Accepted);
}

#[test]
fn unsupported_modify_emits_correlated_modify_denied_event() {
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        ..TbankExecutionClientConfig::default()
    });
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    let cmd = ModifyOrder::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("TBANK")),
        StrategyId::from("STRATEGY-001"),
        InstrumentId::from("SBER_TQBR.MOEX"),
        ClientOrderId::from("order-1"),
        Some(VenueOrderId::from("venue-1")),
        Some(Quantity::from(2)),
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1),
        None,
        None,
    );

    let command_id = cmd.command_id;
    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::modify_order(&client, cmd)
        .unwrap();

    let event = receiver.try_recv().unwrap();
    let ExecutionEvent::Order(OrderEventAny::ModifyDenied(event)) = event else {
        panic!("expected OrderModifyDenied");
    };
    assert_eq!(event.causation_id, Some(command_id));
    assert!(
        event
            .reason
            .as_str()
            .contains("does not support modify_order")
    );
}

async fn cancel_event_for_broker_error(code: Code) -> Option<ExecutionEvent> {
    let service = MockOrdersService::default();
    *service.cancel_error.lock().unwrap() = Some((code, "cancel failed".to_string()));
    let cancel_calls = Arc::clone(&service.cancel_calls);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        ..TbankExecutionClientConfig::default()
    });
    client.connect_for_queries().await.unwrap();
    enable_test_command_admission(&client);
    client.runtime.record_broker_order_mapping(
        super::TbankBrokerOrderRoute::RegularOrder,
        "order-1",
        "venue-1",
    );
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    let cmd = CancelOrder::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("TBANK")),
        StrategyId::from("STRATEGY-001"),
        InstrumentId::from("SBER_TQBR.MOEX"),
        ClientOrderId::from("order-1"),
        Some(VenueOrderId::from("venue-1")),
        UUID4::new(),
        UnixNanos::from(1),
        None,
        None,
    );
    let original_cmd = cmd.clone();
    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::cancel_order(&client, cmd)
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while cancel_calls.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let event = tokio::time::timeout(std::time::Duration::from_millis(50), receiver.recv())
        .await
        .ok()
        .flatten();
    if let Some(ExecutionEvent::Order(OrderEventAny::CancelRejected(rejected))) = &event {
        use nautilus_model::{
            events::{OrderPendingCancel, OrderSubmitted},
            orders::{Order, OrderAny},
        };

        assert_eq!(rejected.causation_id, Some(original_cmd.command_id));
        let account_id = client.runtime.account_id();
        let mut init = submit_order_cmd(None).order_init;
        init.client_order_id = original_cmd.client_order_id;
        init.strategy_id = original_cmd.strategy_id;
        let mut order: OrderAny = init.try_into().unwrap();
        order.apply(OrderEventAny::Submitted(OrderSubmitted::new(
            original_cmd.trader_id,
            original_cmd.strategy_id,
            original_cmd.instrument_id,
            original_cmd.client_order_id,
            account_id,
            UUID4::new(),
            original_cmd.ts_init,
            original_cmd.ts_init,
        ))).unwrap();
        for command_id in [original_cmd.command_id, UUID4::new()] {
            let mut pending = OrderPendingCancel::new(
                original_cmd.trader_id,
                original_cmd.strategy_id,
                original_cmd.instrument_id,
                original_cmd.client_order_id,
                Some(account_id),
                UUID4::new(),
                original_cmd.ts_init,
                original_cmd.ts_init,
                false,
                original_cmd.venue_order_id,
            );
            pending.causation_id = Some(command_id);
            order.apply(OrderEventAny::PendingCancel(pending)).unwrap();
        }
        order.apply(OrderEventAny::CancelRejected(*rejected)).unwrap();
        assert_eq!(order.status(), OrderStatus::PendingCancel);
    }
    event
}

#[tokio::test]
async fn explicit_broker_cancel_rejection_emits_cancel_rejected() {
    let event = cancel_event_for_broker_error(Code::NotFound)
        .await
        .expect("expected cancel rejection event");
    assert!(matches!(
        event,
        ExecutionEvent::Order(OrderEventAny::CancelRejected(_))
    ));
}

#[tokio::test]
async fn admitted_pending_cancel_survives_disconnect_and_reconnect() {
    let service = MockOrdersService::default();
    let cancel_calls = Arc::clone(&service.cancel_calls);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .connect_for_queries(&mut client.task_owner)
        .await
        .unwrap();
    // The query connection supplies the broker channel; the helper models an already-admitted
    // mutation from an execution generation for this identity-wait regression.
    activate_test_lifecycle(&client);
    let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    let client_order_id = ClientOrderId::from("pending-cancel-order");
    // Exercise a legacy/imported route which has no admitted submit/request key yet.
    client.runtime.broker_order_index.lock().unwrap().record_client_order_route(
        TbankBrokerOrderRoute::RegularOrder, client_order_id.as_str());
    let cmd = CancelOrder::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("TBANK")),
        StrategyId::from("STRATEGY-001"),
        InstrumentId::from("SBER_TQBR.MOEX"),
        client_order_id,
        None,
        UUID4::new(),
        UnixNanos::from(1),
        None,
        None,
    );
    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::cancel_order(&client, cmd)
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !client
            .runtime
            .broker_order_index
            .lock()
            .unwrap()
            .has_pending_cancels()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancel command did not enter its identity wait");

    client.disconnect();
    assert!(!client.task_owner.operation_tasks.is_empty());
    let reconnect_error = client
        .runtime
        .connect_for_queries(&mut client.task_owner)
        .await
        .expect_err("query reconnect must wait for the admitted cancellation");
    assert!(reconnect_error.to_string().contains("previous generation"));
    assert!(client.runtime.record_broker_order_mapping(
        TbankBrokerOrderRoute::RegularOrder,
        "pending-cancel-order",
        "venue-order-1",
    ));

    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while cancel_calls.lock().unwrap().is_empty()
            || !client.task_owner.operation_tasks.is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("admitted cancel did not finish after identity resolution");
    assert_eq!(cancel_calls.lock().unwrap().len(), 1);
    assert!(
        !client
            .runtime
            .cancellation_is_unresolved(&TbankBrokerOrderIdentity {
                route: TbankBrokerOrderRoute::RegularOrder,
                broker_order_id: "venue-order-1".to_string(),
            })
    );
    client.disconnect_async().await.unwrap();
    client
        .runtime
        .connect_for_queries(&mut client.task_owner)
        .await
        .unwrap();
    client.disconnect_async().await.unwrap();
}

#[tokio::test]
async fn pending_cancel_without_broker_identity_is_rejected_and_releases_operation_task() {
    let mut client = test_client(TbankExecutionClientConfig::default());
    activate_test_lifecycle(&client);
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    let client_order_id = ClientOrderId::from("unresolved-pending-cancel-order");
    // Exercise a legacy/imported route which has no admitted submit/request key yet.
    client.runtime.broker_order_index.lock().unwrap().record_client_order_route(
        TbankBrokerOrderRoute::RegularOrder, client_order_id.as_str());
    let cmd = CancelOrder::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("TBANK")),
        StrategyId::from("STRATEGY-001"),
        InstrumentId::from("SBER_TQBR.MOEX"),
        client_order_id,
        None,
        UUID4::new(),
        UnixNanos::from(1),
        None,
        None,
    );
    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::cancel_order(
        &client, cmd,
    )
    .unwrap();

    let event = tokio::time::timeout(std::time::Duration::from_secs(3), receiver.recv())
        .await
        .expect("pending cancel did not reach a terminal outcome")
        .expect("pending cancel emitted no outcome");
    assert!(matches!(
        event,
        ExecutionEvent::Order(OrderEventAny::CancelDenied(event))
            if event.reason.as_str().contains("broker order identity remained unresolved")
    ));
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !client.task_owner.operation_tasks.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("pending cancel retained its operation task after rejection");
    assert!(
        !client
            .runtime
            .broker_order_index
            .lock()
            .unwrap()
            .has_pending_cancels()
    );
    assert!(!client.runtime.has_unresolved_mutation_outcomes());
    client.disconnect_async().await.unwrap();
}

#[tokio::test]
async fn unresolved_broker_identity_emits_cancel_denied() {
    let mut client = test_client(TbankExecutionClientConfig::default());
    activate_test_lifecycle(&client);
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    let cmd = CancelOrder::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("TBANK")),
        StrategyId::from("STRATEGY-001"),
        InstrumentId::from("SBER_TQBR.MOEX"),
        ClientOrderId::from("client-only-order"),
        None,
        UUID4::new(),
        UnixNanos::from(1),
        None,
        None,
    );

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::cancel_order(&client, cmd)
        .unwrap();

    let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
        .await
        .unwrap()
        .expect("expected cancel denial event");
    assert!(matches!(
        event,
        ExecutionEvent::Order(OrderEventAny::CancelDenied(_))
    ));
}

#[tokio::test]
async fn ambiguous_cancel_failure_does_not_emit_cancel_rejected() {
    assert!(
        cancel_event_for_broker_error(Code::Unavailable)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn rate_limited_cancel_failure_does_not_emit_cancel_rejected() {
    assert!(
        cancel_event_for_broker_error(Code::ResourceExhausted)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn exhausted_single_cancel_recovery_blocks_reset_until_known_outcome() {
    let service = MockOrdersService::default();
    *service.cancel_error.lock().unwrap() = Some((Code::Unavailable, "ambiguous".to_string()));
    let cancel_error = Arc::clone(&service.cancel_error);
    let cancel_calls = Arc::clone(&service.cancel_calls);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        reconnect_policy: TbankReconnectPolicy {
            initial_backoff_ms: 0,
            max_backoff_ms: 0,
            jitter: false,
        },
        ..TbankExecutionClientConfig::default()
    });
    client.connect_for_queries().await.unwrap();
    assert!(client
        .connect()
        .await
        .expect_err("query-only connection must not open an execution session")
        .to_string()
        .contains("connected for queries only"));
    assert!(client
        .task_owner
        .spawn_mutating_command_task(&client.runtime, "query_only_mutation", async {})
        .expect_err("query-only connection must reject new execution commands")
        .to_string()
        .contains("connected for queries only"));
    let identity = TbankBrokerOrderIdentity {
        route: TbankBrokerOrderRoute::RegularOrder,
        broker_order_id: "venue-1".to_string(),
    };

    let initial = client
        .runtime
        .cancel_resolved_broker_order_admitted(identity.clone())
        .await
        .unwrap_err();
    assert!(matches!(
        super::classify_command_failure(&initial),
        nautilus_live::execution::failure::CommandFailure::Ambiguous(_)
    ));
    assert!(
        client
            .runtime
            .recover_ambiguous_cancel(identity.clone())
            .await
            .is_err()
    );
    assert_eq!(
        cancel_calls.lock().unwrap().len(),
        1 + CANCEL_OUTCOME_RECOVERY_ATTEMPTS as usize
    );
    assert!(client.runtime.cancellation_is_unresolved(&identity));
    assert!(ExecutionClient::reset(&mut client).is_err());

    *cancel_error.lock().unwrap() = Some((Code::Unauthenticated, "auth failed".to_string()));
    client.connect_for_queries().await.unwrap();
    assert!(
        client
            .runtime
            .cancel_resolved_broker_order_admitted(identity.clone())
            .await
            .is_err()
    );
    assert!(!client.runtime.cancellation_is_unresolved(&identity));
    client.disconnect_async().await.unwrap();
    ExecutionClient::reset(&mut client).unwrap();
}

#[tokio::test]
async fn terminal_cancel_retry_reconciles_cancelled_state_and_clears_unknown_outcome() {
    let service = MockOrdersService::default();
    *service.cancel_error.lock().unwrap() = Some((Code::Unavailable, "ambiguous".to_string()));
    *service.state_response.lock().unwrap() = Some(OrderState {
        order_id: "venue-1".to_string(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusCancelled as i32,
        ..OrderState::default()
    });
    let cancel_error = Arc::clone(&service.cancel_error);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        reconnect_policy: TbankReconnectPolicy {
            initial_backoff_ms: 0,
            max_backoff_ms: 0,
            jitter: false,
        },
        ..TbankExecutionClientConfig::default()
    });
    client.connect_for_queries().await.unwrap();
    let identity = TbankBrokerOrderIdentity {
        route: TbankBrokerOrderRoute::RegularOrder,
        broker_order_id: "venue-1".to_string(),
    };

    let initial = client
        .runtime
        .cancel_resolved_broker_order_admitted(identity.clone())
        .await
        .unwrap_err();
    assert!(matches!(
        super::classify_command_failure(&initial),
        nautilus_live::execution::failure::CommandFailure::Ambiguous(_)
    ));
    *cancel_error.lock().unwrap() = Some((Code::NotFound, "already gone".to_string()));

    client
        .runtime
        .recover_ambiguous_cancel(identity.clone())
        .await
        .unwrap();

    assert!(!client.runtime.cancellation_is_unresolved(&identity));
    client.disconnect_async().await.unwrap();
    ExecutionClient::reset(&mut client).unwrap();
}

fn submit_order_list_cmd(order_inits: Vec<OrderInitialized>) -> SubmitOrderList {
    let strategy_id = StrategyId::from("STRATEGY-001");
    let instrument_id = order_inits[0].instrument_id;
    let order_list = OrderList::new(
        OrderListId::from("ORDER-LIST-001"),
        instrument_id,
        strategy_id,
        order_inits
            .iter()
            .map(|order| order.client_order_id)
            .collect(),
        UnixNanos::from(1),
    );
    let mut cmd = SubmitOrderList::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from("TBANK")),
        strategy_id,
        order_list,
        order_inits,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(2),
        Some(UUID4::new()),
    );
    cmd.causation_id = Some(UUID4::new());
    cmd
}

#[test]
fn submit_order_list_preserves_trace_context_for_every_leg() {
    let first = submit_order_cmd_for("SBER_TQBR.MOEX", OrderType::Market, None).order_init;
    let mut second = first.clone();
    second.client_order_id = ClientOrderId::from("order-2");
    let list = submit_order_list_cmd(vec![first, second]);
    let correlation_id = list.correlation_id;
    let causation_id = list.causation_id;

    let commands = super::nautilus::submit_commands_from_list(list);

    assert_eq!(commands.len(), 2);
    assert!(
        commands
            .iter()
            .all(|command| command.correlation_id == correlation_id)
    );
    assert!(
        commands
            .iter()
            .all(|command| command.causation_id == causation_id)
    );
    assert_ne!(commands[0].command_id, commands[1].command_id);
}

#[test]
fn submit_order_list_rejects_invalid_leg_without_partial_dispatch() {
    let mut invalid = submit_order_cmd_for("SBER_TQBR.MOEX", OrderType::Market, None).order_init;
    invalid.order_type = OrderType::Limit;
    invalid.price = None;
    let mut valid = invalid.clone();
    valid.client_order_id = ClientOrderId::from("order-2");
    valid.order_type = OrderType::Market;
    let list = submit_order_list_cmd(vec![invalid, valid]);
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        ..TbankExecutionClientConfig::default()
    });
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    activate_test_lifecycle(&client);

    let error =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order_list(
            &client, list,
        )
        .unwrap_err();

    assert!(error.to_string().contains("price"));
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn submit_order_list_denies_every_leg_when_preflight_fails() {
    let valid = submit_order_cmd_for("SBER_TQBR.MOEX", OrderType::Market, None).order_init;
    let mut invalid = valid.clone();
    invalid.client_order_id = ClientOrderId::from("order-2");
    invalid.instrument_id = InstrumentId::from("BAD.MOEX");
    let list = submit_order_list_cmd(vec![valid, invalid]);
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert("SBER_TQBR.MOEX".to_string(), sber_metadata());
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    activate_test_lifecycle(&client);

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order_list(
        &client, list,
    )
    .unwrap();

    for _ in 0..2 {
        let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            event,
            ExecutionEvent::Order(OrderEventAny::Denied(_))
        ));
    }
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn submit_order_list_denies_contingent_orders_as_a_whole() {
    let mut first = submit_order_cmd_for("SBER_TQBR.MOEX", OrderType::Market, None).order_init;
    let mut second = first.clone();
    second.client_order_id = ClientOrderId::from("order-2");
    first.contingency_type = Some(ContingencyType::Oco);
    first.linked_order_ids = Some(vec![second.client_order_id]);
    second.contingency_type = Some(ContingencyType::Oco);
    second.linked_order_ids = Some(vec![first.client_order_id]);
    let list = submit_order_list_cmd(vec![first, second]);
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        ..TbankExecutionClientConfig::default()
    });
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    activate_test_lifecycle(&client);

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order_list(
        &client, list,
    )
    .unwrap();

    for _ in 0..2 {
        let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        let ExecutionEvent::Order(OrderEventAny::Denied(event)) = event else {
            panic!("expected OrderDenied");
        };
        assert!(event.reason.as_str().contains("contingent order lists"));
    }
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn submit_order_list_accepts_explicit_no_contingency_orders() {
    let mut first = submit_order_cmd_for("SBER_TQBR.MOEX", OrderType::Market, None).order_init;
    let mut second = first.clone();
    second.client_order_id = ClientOrderId::from("order-2");
    first.contingency_type = None;
    second.contingency_type = None;
    let list = submit_order_list_cmd(vec![first, second]);
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert("SBER_TQBR.MOEX".to_string(), sber_metadata());
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    activate_test_lifecycle(&client);

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order_list(
        &client, list,
    )
    .unwrap();

    let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        event,
        ExecutionEvent::Order(OrderEventAny::Submitted(_))
    ));
}

#[tokio::test]
async fn submit_order_list_denies_every_undispatched_leg_after_shared_deadline() {
    let first = submit_order_cmd_for("SBER_TQBR.MOEX", OrderType::Market, None).order_init;
    let mut second = first.clone();
    second.client_order_id = ClientOrderId::from("order-2");
    let list = submit_order_list_cmd(vec![first, second]);
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert("SBER_TQBR.MOEX".to_string(), sber_metadata());
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    let emitter = client.runtime.emitter.clone();

    let mut prepared_orders = Vec::new();
    let mut orders = Vec::new();
    for command in super::nautilus::submit_commands_from_list(list) {
        let order = command.order_init.clone().try_into().unwrap();
        let client_order_id = command.client_order_id;
        let prepared = super::prepare_nautilus_order(&mut client.runtime, command)
            .await
            .unwrap();
        prepared_orders.push((prepared, client_order_id));
        orders.push(order);
    }

    super::nautilus::submit_prepared_nautilus_order_list(
        &mut client.runtime,
        prepared_orders,
        orders,
        emitter,
        tokio::time::Instant::now() - std::time::Duration::from_millis(1),
    )
    .await;

    for _ in 0..2 {
        let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        let ExecutionEvent::Order(OrderEventAny::Denied(event)) = event else {
            panic!("expired order-list deadline must deny undispatched legs");
        };
        assert!(event.reason.as_str().contains("no dispatch window"));
    }
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn submit_uses_order_initialized_instrument_when_command_instrument_diverges() {
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert("SBER_TQBR.MOEX".to_string(), sber_metadata());

    let mut cmd = submit_order_cmd(None);
    cmd.instrument_id = InstrumentId::from("SBER_TQBR.moex_mrng_evng_e_wknd_dlr");

    let error = submit_nautilus_order_reports(&mut client.runtime, &cmd, current_unix_nanos())
        .await
        .unwrap_err();

    let reason = error.to_string();
    assert!(reason.contains("trading is disabled"));
    assert!(!reason.contains("unsupported instrument"));
}

#[test]
fn execution_scope_is_consistent_before_instrument_discovery() {
    let client = test_client(TbankExecutionClientConfig::default());
    for (id, supported) in [
        ("SBER_TQBR.MOEX", true),
        ("AAPL_SPBXM.SPBE", true),
        ("Si-9.26_SPBFUT.MOEX", true),
        ("Si-9.26_SPBFUT.SPBE", false),
        ("BOND_TQTF.MOEX", false),
        ("CNYRUB_TOM_CETS.MOEX", false),
        ("IMOEX2_INDEX.MOEX", false),
        ("SBER_TQBR.SIM", false),
        ("SBER.MOEX", false),
    ] {
        let instrument = InstrumentId::from(id);
        assert_eq!(client.supports_order_status_query(instrument), supported, "{id}");
        assert_eq!(client.provides_bulk_position_coverage(instrument), supported, "{id}");
    }
}

#[test]
fn submit_prefers_command_instrument_for_supported_multi_venue_ids() {
    let mut cmd = submit_order_cmd_for("AAPL_SPBXM.SPBE", OrderType::Market, None);
    cmd.order_init.instrument_id = "SBER_TQBR.MOEX".parse().unwrap();
    assert_eq!(
        super::order_initialized_instrument_id(&cmd).to_string(),
        "AAPL_SPBXM.SPBE"
    );

    let mut cmd = submit_order_cmd_for("Si-9.26_SPBFUT.MOEX", OrderType::Market, None);
    cmd.order_init.instrument_id = "SBER_TQBR.MOEX".parse().unwrap();
    assert_eq!(
        super::order_initialized_instrument_id(&cmd).to_string(),
        "Si-9.26_SPBFUT.MOEX"
    );
}

#[tokio::test]
async fn submit_uses_command_instrument_when_order_initialized_is_malformed_position_id() {
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        ..TbankExecutionClientConfig::default()
    });
    client.runtime.instruments.lock().unwrap().insert(
        "MAGN_TQBR.MOEX".to_string(),
        crate::instruments::TbankInstrumentMetadata {
            instrument_id: "MAGN_TQBR.MOEX".to_string(),
            ticker: "MAGN".to_string(),
            figi: "BBG004S685M3".to_string(),
            instrument_uid: "magn-uid".to_string(),
            position_uid: "magn-position-uid".to_string(),
            ..sber_metadata()
        },
    );

    let mut cmd = submit_order_cmd_for("MAGN_TQBR.MOEX", OrderType::Market, None);
    cmd.order_init.instrument_id = InstrumentId::from("MAGN_TQBR.moex_mrng_evng_e_wknd_dlr");

    let error = submit_nautilus_order_reports(&mut client.runtime, &cmd, current_unix_nanos())
        .await
        .unwrap_err();

    let reason = error.to_string();
    assert!(reason.contains("trading is disabled"));
    assert!(!reason.contains("unsupported instrument"));
}

#[tokio::test]
async fn trading_disabled_submit_emits_upstream_denied_event() {
    let mut client = test_client(TbankExecutionClientConfig {
        account_id: Some("account-1".to_string()),
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert("SBER_TQBR.MOEX".to_string(), sber_metadata());
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    activate_test_lifecycle(&client);

    let cmd = submit_order_cmd(None);
    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::submit_order(&client, cmd)
        .unwrap();

    let event = tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    let ExecutionEvent::Order(OrderEventAny::Denied(event)) = event else {
        panic!("expected OrderDenied");
    };
    assert!(event.reason.as_str().contains("trading is disabled"));
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn submit_broker_permission_denied_returns_rejection_without_reconciliation() {
    let service = MockOrdersService::default();
    let state_calls = Arc::clone(&service.state_calls);
    *service.post_error.lock().unwrap() =
        Some((Code::PermissionDenied, "not enough permissions".to_string()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert("SBER_TQBR.MOEX".to_string(), sber_metadata());
    client.connect_for_queries().await.unwrap();

    let cmd = submit_order_cmd(None);
    let error = submit_nautilus_order_reports(&mut client.runtime, &cmd, current_unix_nanos())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("permission denied"));
    assert!(state_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn submit_response_without_order_id_is_outcome_unknown() {
    let service = MockOrdersService::default();
    *service.post_response.lock().unwrap() = Some(PostOrderResponse::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    metadata.lot = 10;
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert(metadata.instrument_id.clone(), metadata);
    client
        .runtime
        .connect_for_queries(&mut client.task_owner)
        .await
        .unwrap();

    let prepared = super::prepare_nautilus_order(&mut client.runtime, submit_order_cmd(None))
        .await
        .unwrap();
    let client_order_id = prepared.order.client_order_id.clone();
    let error = client
        .runtime
        .submit_order_with_recovery_deadline(
            &prepared.order,
            &prepared.metadata,
            tokio::time::Instant::now() + SUBMIT_OUTCOME_RECOVERY_MAX_BUDGET,
        )
        .await
        .expect_err("missing order_id must fail closed");
    assert!(error.to_string().contains("missing order_id"));
    assert_eq!(
        client
            .runtime
            .pending_submits
            .lock()
            .unwrap()
            .get(client_order_id.as_str())
            .map(|pending| pending.stage),
        Some(TbankPendingSubmitStage::Unknown)
    );
}

#[tokio::test]
async fn order_preparation_fails_closed_after_the_shared_submit_deadline() {
    let mut client = test_client(TbankExecutionClientConfig::default());
    let cmd = submit_order_cmd(None);
    let deadline = tokio::time::Instant::now() - std::time::Duration::from_millis(1);

    let error =
        super::submit::prepare_nautilus_order_before_deadline(&mut client.runtime, cmd, deadline)
            .await
            .err()
            .expect("expired preparation deadline must stop before broker submit");

    assert!(
        error
            .to_string()
            .contains("deadline expired during order preparation")
    );
}

#[tokio::test]
async fn submit_response_partial_fill_returns_fallback_reports_without_polling() {
    let service = MockOrdersService::default();
    let state_calls = Arc::clone(&service.state_calls);
    *service.post_response.lock().unwrap() = Some(PostOrderResponse {
        order_id: "exchange-order-1".to_string(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusPartiallyfill
            as i32,
        lots_requested: 2,
        lots_executed: 1,
        direction: OrderDirection::Buy as i32,
        order_type: crate::grpc::generated::OrderType::Market as i32,
        instrument_uid: "sber-uid".to_string(),
        executed_order_price: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 275,
            nano: 0,
        }),
        executed_commission: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 3,
            nano: 500_000_000,
        }),
        ..PostOrderResponse::default()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        enable_trading: true,
        allow_live_trading: true,
        ..TbankExecutionClientConfig::default()
    });
    let _data_event_receiver = bind_test_data_event_sender(&client.runtime);
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    metadata.lot = 10;
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert(metadata.instrument_id.clone(), metadata);
    client.connect_for_queries().await.unwrap();

    let cmd = submit_order_cmd(None);
    let reports = submit_nautilus_order_reports(&mut client.runtime, &cmd, current_unix_nanos())
        .await
        .unwrap();

    let (order_report, fill_reports) = single_order_with_fills_report(&reports);
    assert_eq!(order_report.order_status, OrderStatus::PartiallyFilled);
    assert_eq!(order_report.venue_order_id.to_string(), "exchange-order-1");
    assert_eq!(order_report.quantity.as_decimal(), Decimal::from(20));
    assert_eq!(order_report.filled_qty.as_decimal(), Decimal::from(10));
    assert_eq!(fill_reports.len(), 1);
    assert_eq!(fill_reports[0].last_qty.as_decimal(), Decimal::from(10));
    assert_eq!(fill_reports[0].commission.as_decimal(), Decimal::new(35, 1));
    assert!(state_calls.lock().unwrap().is_empty());
    let pending = client.runtime.pending_submits.lock().unwrap();
    let pending = pending.get("524b1a03-efdd-4cd0-bd56-7cc6570c7156").unwrap();
    assert_eq!(pending.stage, TbankPendingSubmitStage::Filled);
    assert_eq!(pending.venue_order_id.as_deref(), Some("exchange-order-1"));
}

// ---------------------------------------------------------------------------
// Failure classification and pending-submit lifecycle unit tests.
// ---------------------------------------------------------------------------

#[test]
fn submit_failure_classification_covers_local_broker_and_unknown_outcomes() {
    use super::classify_command_failure;
    use nautilus_live::execution::failure::CommandFailure;

    // Local validation and configuration failures prove the command was never
    // transmitted, so a terminal rejection event is valid for this evidence.
    for error in [
        TbankAdapterError::ConfigError("bad endpoint".to_string()),
        TbankAdapterError::MissingToken,
        TbankAdapterError::MissingAccountId,
        TbankAdapterError::InvalidEndpoint,
        TbankAdapterError::UnsupportedInstrument("bond".to_string()),
        TbankAdapterError::InstrumentOutOfScope("SBER".to_string()),
        TbankAdapterError::UnsupportedOrderType("StopLimit".to_string()),
        TbankAdapterError::UnsupportedTimeInForce("Fok".to_string()),
        TbankAdapterError::InvalidQuantity("negative".to_string()),
        TbankAdapterError::InvalidPrice("nan".to_string()),
        TbankAdapterError::QuantityNotMultipleOfLot {
            quantity: "15".to_string(),
            lot: 10,
        },
        TbankAdapterError::PriceNotMultipleOfTick {
            price: "0.15".to_string(),
            tick: "0.01".to_string(),
        },
        TbankAdapterError::ConversionError("rounding".to_string()),
        TbankAdapterError::InvalidInstrumentIdentity("uid".to_string()),
        TbankAdapterError::BrokerOrderIdentityUnresolved("id".to_string()),
    ] {
        let command_error = TbankCommandError::before_rpc(error);
        assert!(
            matches!(
                classify_command_failure(&command_error),
                CommandFailure::NotSent(_)
            ),
            "local error {:?}",
            command_error.error
        );
    }

    // Explicit broker denials are terminal and must not schedule
    // reconciliation.
    for error in [
        TbankAdapterError::PermissionDenied("no access".to_string()),
        TbankAdapterError::StopOrderLimitReached("80007".to_string()),
        TbankAdapterError::StopOrdersResponseLimitExceeded("30261".to_string()),
    ] {
        let command_error = TbankCommandError::rpc_started(error);
        assert!(
            matches!(
                classify_command_failure(&command_error),
                CommandFailure::VenueRejected(_)
            ),
            "broker rejection {:?}",
            command_error.error
        );
    }

    // Ambiguous failures must trigger reconciliation, never a rejection.
    for error in [
        TbankAdapterError::InstrumentNotFound("SBER".to_string()),
        TbankAdapterError::InstrumentMetadataUnresolved("SBER".to_string()),
        TbankAdapterError::FuturesMarginUnresolved("Si".to_string()),
        TbankAdapterError::SubmitOutcomeUnknown("timeout".to_string()),
        TbankAdapterError::ReconnectFailed("transport".to_string()),
    ] {
        let command_error = TbankCommandError::rpc_started(error);
        assert!(
            matches!(
                classify_command_failure(&command_error),
                CommandFailure::Ambiguous(_)
            ),
            "ambiguous {:?}",
            command_error.error
        );
    }
}

#[test]
fn submit_grpc_status_classification_matches_broker_semantics() {
    use super::classify_grpc_command_failure;
    use nautilus_live::execution::failure::CommandFailure;

    for code in [
        Code::InvalidArgument,
        Code::NotFound,
        Code::AlreadyExists,
        Code::FailedPrecondition,
        Code::OutOfRange,
        Code::Unimplemented,
        Code::PermissionDenied,
        Code::Unauthenticated,
    ] {
        assert!(
            matches!(
                classify_grpc_command_failure(code, "denied".to_string()),
                CommandFailure::VenueRejected(_)
            ),
            "code {code:?}"
        );
    }

    for code in [
        Code::Cancelled,
        Code::Unknown,
        Code::DeadlineExceeded,
        Code::Aborted,
        Code::Internal,
        Code::DataLoss,
        Code::Unavailable,
        Code::ResourceExhausted,
    ] {
        assert!(
            matches!(
                classify_grpc_command_failure(code, "lost".to_string()),
                CommandFailure::Ambiguous(_)
            ),
            "code {code:?}"
        );
    }

    assert!(matches!(
        classify_grpc_command_failure(Code::Ok, "ok".to_string()),
        CommandFailure::VenueRejected(_)
    ));
}

#[test]
fn classify_cancel_failure_distinguishes_rejected_from_unknown() {
    use super::classify_command_failure;
    use nautilus_live::execution::failure::CommandFailure;

    assert!(matches!(
        classify_command_failure(&TbankCommandError::rpc_started(
            TbankAdapterError::PermissionDenied("no".to_string())
        )),
        CommandFailure::VenueRejected(_)
    ));
    // Before the cancel RPC starts, rate limiting proves this command was not
    // sent and permits a terminal cancel-rejected event.
    assert!(matches!(
        classify_command_failure(&TbankCommandError::before_rpc(
            TbankAdapterError::RateLimited("slow".to_string())
        )),
        CommandFailure::NotSent(_)
    ));
    // Once the cancel RPC starts, the same status is ambiguous until broker
    // state confirms whether the cancellation was applied.
    assert!(matches!(
        classify_command_failure(&TbankCommandError::rpc_started(
            TbankAdapterError::RateLimited("slow".to_string())
        )),
        CommandFailure::Ambiguous(_)
    ));
    assert!(matches!(
        classify_command_failure(&TbankCommandError::rpc_started(
            TbankAdapterError::InstrumentMetadataUnresolved("x".to_string())
        )),
        CommandFailure::Ambiguous(_)
    ));
    assert!(matches!(
        classify_command_failure(&TbankCommandError::before_rpc(
            TbankAdapterError::UnsupportedOrderType("x".to_string())
        )),
        CommandFailure::NotSent(_)
    ));
}

#[test]
fn pending_stage_after_submit_response_marks_rejected_orders_terminal() {
    use super::{TbankPendingSubmitStage, pending_stage_after_submit_response};

    let rejected =
        pending_stage_after_submit_response(&TbankSubmitResponse::Order(PostOrderResponse {
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusRejected
                as i32,
            ..PostOrderResponse::default()
        }));
    assert_eq!(rejected, TbankPendingSubmitStage::Rejected);

    let accepted =
        pending_stage_after_submit_response(&TbankSubmitResponse::Order(PostOrderResponse {
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew as i32,
            ..PostOrderResponse::default()
        }));
    assert_eq!(accepted, TbankPendingSubmitStage::Submitted);

    let stop = pending_stage_after_submit_response(&TbankSubmitResponse::StopOrder(
        PostStopOrderResponse {
            stop_order_id: "stop-1".to_string(),
            ..PostStopOrderResponse::default()
        },
    ));
    assert_eq!(stop, TbankPendingSubmitStage::Submitted);
}

#[test]
fn pending_stage_from_order_status_maps_lifecycle_terminal_states() {
    use super::{TbankPendingSubmitStage, pending_stage_from_order_status};

    assert_eq!(
        pending_stage_from_order_status(OrderStatus::Accepted),
        Some(TbankPendingSubmitStage::Accepted)
    );
    assert_eq!(
        pending_stage_from_order_status(OrderStatus::PartiallyFilled),
        Some(TbankPendingSubmitStage::Filled)
    );
    assert_eq!(
        pending_stage_from_order_status(OrderStatus::Filled),
        Some(TbankPendingSubmitStage::Filled)
    );
    assert_eq!(
        pending_stage_from_order_status(OrderStatus::Rejected),
        Some(TbankPendingSubmitStage::Rejected)
    );
    assert_eq!(
        pending_stage_from_order_status(OrderStatus::Canceled),
        Some(TbankPendingSubmitStage::Cancelled)
    );
    assert_eq!(
        pending_stage_from_order_status(OrderStatus::Expired),
        Some(TbankPendingSubmitStage::Cancelled)
    );
    assert_eq!(
        pending_stage_from_order_status(OrderStatus::Initialized),
        None
    );
    assert_eq!(
        pending_stage_from_order_status(OrderStatus::Triggered),
        None
    );
}

#[test]
fn update_pending_submit_binds_venue_order_id_and_timestamp() {
    use super::{TbankPendingSubmitStage, update_pending_submit};

    let ts = UnixNanos::from(200_u64);
    let mut pending = TbankPendingSubmit {
            submit_method: crate::execution::TbankSubmitMethod::PostOrder,
            trade_intent_id: None,
            broker_trade_order_id: None,
            broker_receipt_id: None,
        instrument_id: "SBER_TQBR.MOEX".to_string(),
        submitted_ts: UnixNanos::from(100_u64),
        quantity_units: Decimal::from(20),
        side: TbankOrderSide::Buy,
        order_type: TbankOrderType::Limit,
        time_in_force: TimeInForce::Day,
            limit_price: None,
            trigger_price: None,
        trailing: None,
            confirm_margin_trade: false,
        venue_order_id: None,
        last_reconciliation_ts: None,
        stage: TbankPendingSubmitStage::Submitted,
        recovery_attempts: 0,
    };

    update_pending_submit(
        &mut pending,
        TbankPendingSubmitStage::Accepted,
        Some("venue-1".to_string()),
        ts,
    );
    assert_eq!(pending.stage, TbankPendingSubmitStage::Accepted);
    assert_eq!(pending.venue_order_id.as_deref(), Some("venue-1"));
    assert_eq!(pending.last_reconciliation_ts, Some(ts));

    // A subsequent update without a venue order id keeps the bound identity.
    update_pending_submit(&mut pending, TbankPendingSubmitStage::Filled, None, ts);
    assert_eq!(pending.stage, TbankPendingSubmitStage::Filled);
    assert_eq!(pending.venue_order_id.as_deref(), Some("venue-1"));
}

#[test]
fn mark_pending_submit_order_report_only_touches_matching_client_order() {
    use super::{TbankPendingSubmitStage, mark_pending_submit_order_report};

    let ts = UnixNanos::from(200_u64);
    let pending_submits: Arc<Mutex<HashMap<String, TbankPendingSubmit>>> =
        Arc::new(Mutex::new(HashMap::from([(
            "client-1".to_string(),
            TbankPendingSubmit {
            submit_method: crate::execution::TbankSubmitMethod::PostOrder,
            trade_intent_id: None,
            broker_trade_order_id: None,
            broker_receipt_id: None,
                instrument_id: "SBER_TQBR.MOEX".to_string(),
                submitted_ts: UnixNanos::from(100_u64),
                quantity_units: Decimal::from(20),
                side: TbankOrderSide::Buy,
                order_type: TbankOrderType::Limit,
                time_in_force: TimeInForce::Day,
                limit_price: None,
                trigger_price: None,
                trailing: None,
                confirm_margin_trade: false,
                venue_order_id: None,
                last_reconciliation_ts: None,
                stage: TbankPendingSubmitStage::Submitted,
                recovery_attempts: 0,
            },
        )])));

    let report = OrderStatusReport::new(
        "TBANK-001".into(),
        InstrumentId::from("SBER_TQBR.MOEX"),
        Some(ClientOrderId::from("client-1")),
        VenueOrderId::from("venue-1"),
        Some(OrderSide::Buy),
        OrderType::Limit,
        TimeInForce::Day,
        OrderStatus::Accepted,
        Quantity::from(20),
        Quantity::from(0),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    );
    mark_pending_submit_order_report(&pending_submits, &report);
    let pending = pending_submits.lock().unwrap();
    assert_eq!(
        pending.get("client-1").unwrap().stage,
        TbankPendingSubmitStage::Accepted
    );
    assert_eq!(
        pending.get("client-1").unwrap().venue_order_id.as_deref(),
        Some("venue-1")
    );

    // An unlinked report leaves the pending submit untouched.
    let unlinked = OrderStatusReport::new(
        "TBANK-001".into(),
        InstrumentId::from("SBER_TQBR.MOEX"),
        None,
        VenueOrderId::from("venue-2"),
        Some(OrderSide::Buy),
        OrderType::Limit,
        TimeInForce::Day,
        OrderStatus::Filled,
        Quantity::from(20),
        Quantity::from(20),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    );
    mark_pending_submit_order_report(&pending_submits, &unlinked);
    assert_eq!(
        pending.get("client-1").unwrap().stage,
        TbankPendingSubmitStage::Accepted
    );
}

#[test]
fn mark_pending_submit_fill_report_matches_by_client_then_venue_order_id() {
    use super::{TbankPendingSubmitStage, mark_pending_submit_fill_report};

    let ts = UnixNanos::from(200_u64);
    let pending_submits: Arc<Mutex<HashMap<String, TbankPendingSubmit>>> =
        Arc::new(Mutex::new(HashMap::from([(
            "client-1".to_string(),
            TbankPendingSubmit {
            submit_method: crate::execution::TbankSubmitMethod::PostOrder,
            trade_intent_id: None,
            broker_trade_order_id: None,
            broker_receipt_id: None,
                instrument_id: "SBER_TQBR.MOEX".to_string(),
                submitted_ts: UnixNanos::from(100_u64),
                quantity_units: Decimal::from(20),
                side: TbankOrderSide::Buy,
                order_type: TbankOrderType::Limit,
                time_in_force: TimeInForce::Day,
                limit_price: None,
                trigger_price: None,
                trailing: None,
                confirm_margin_trade: false,
                venue_order_id: Some("venue-1".to_string()),
                last_reconciliation_ts: None,
                stage: TbankPendingSubmitStage::Accepted,
                recovery_attempts: 0,
            },
        )])));

    let fill = FillReport::new(
        "TBANK-001".into(),
        InstrumentId::from("SBER_TQBR.MOEX"),
        VenueOrderId::from("venue-1"),
        TradeId::from("trade-1"),
        OrderSide::Buy,
        Quantity::from(10),
        Price::from("100.00"),
        Money::from_decimal(Decimal::ZERO, Currency::from("RUB")).unwrap(),
        LiquiditySide::NoLiquiditySide,
        Some(ClientOrderId::from("client-1")),
        None,
        ts,
        ts,
        Some(UUID4::new()),
    );
    mark_pending_submit_fill_report(&pending_submits, &fill);
    assert_eq!(
        pending_submits
            .lock()
            .unwrap()
            .get("client-1")
            .unwrap()
            .stage,
        TbankPendingSubmitStage::Filled
    );

    // A fill without a client order id still settles via the venue order id.
    let anonymous = FillReport::new(
        "TBANK-001".into(),
        InstrumentId::from("SBER_TQBR.MOEX"),
        VenueOrderId::from("venue-1"),
        TradeId::from("trade-2"),
        OrderSide::Buy,
        Quantity::from(10),
        Price::from("100.00"),
        Money::from_decimal(Decimal::ZERO, Currency::from("RUB")).unwrap(),
        LiquiditySide::NoLiquiditySide,
        None,
        None,
        ts,
        ts,
        Some(UUID4::new()),
    );
    mark_pending_submit_fill_report(&pending_submits, &anonymous);
    assert_eq!(
        pending_submits
            .lock()
            .unwrap()
            .get("client-1")
            .unwrap()
            .stage,
        TbankPendingSubmitStage::Filled
    );
}

#[test]
fn stop_direction_and_type_mapping_covers_submit_side_contracts() {
    use super::{tbank_order_type_from_stop_order, tbank_side_from_stop_direction};

    assert_eq!(
        tbank_side_from_stop_direction(StopOrderDirection::Buy as i32),
        Some(TbankOrderSide::Buy)
    );
    assert_eq!(
        tbank_side_from_stop_direction(StopOrderDirection::Sell as i32),
        Some(TbankOrderSide::Sell)
    );
    assert_eq!(tbank_side_from_stop_direction(9999), None);

    // Trailing take-profit stops keep their trailing identity.
    let trailing_limit = StopOrder {
        take_profit_type: TakeProfitType::Trailing as i32,
        exchange_order_type: ExchangeOrderType::Limit as i32,
        ..StopOrder::default()
    };
    assert_eq!(
        tbank_order_type_from_stop_order(&trailing_limit),
        Some(TbankOrderType::TrailingStopLimit)
    );

    let trailing_market = StopOrder {
        take_profit_type: TakeProfitType::Trailing as i32,
        ..StopOrder::default()
    };
    assert_eq!(
        tbank_order_type_from_stop_order(&trailing_market),
        Some(TbankOrderType::TrailingStopMarket)
    );

    let stop_loss = StopOrder {
        order_type: StopOrderType::StopLoss as i32,
        ..StopOrder::default()
    };
    assert_eq!(
        tbank_order_type_from_stop_order(&stop_loss),
        Some(TbankOrderType::StopMarket)
    );

    let take_profit_limit = StopOrder {
        order_type: StopOrderType::TakeProfit as i32,
        exchange_order_type: ExchangeOrderType::Limit as i32,
        ..StopOrder::default()
    };
    assert_eq!(tbank_order_type_from_stop_order(&take_profit_limit), None);

    let take_profit_market = StopOrder {
        order_type: StopOrderType::TakeProfit as i32,
        ..StopOrder::default()
    };
    assert_eq!(
        tbank_order_type_from_stop_order(&take_profit_market),
        Some(TbankOrderType::MarketIfTouched)
    );

    let stop_limit = StopOrder {
        order_type: StopOrderType::StopLimit as i32,
        ..StopOrder::default()
    };
    assert_eq!(tbank_order_type_from_stop_order(&stop_limit), None);
}

#[test]
fn post_stop_order_response_builds_accepted_report_with_stop_identity() {
    use super::order_status_report_from_post_stop_order_response;

    let cmd = submit_stop_order_cmd();
    let ts_init = current_unix_nanos();
    let report = order_status_report_from_post_stop_order_response(
        "TBANK-001".into(),
        &cmd,
        &PostStopOrderResponse {
            stop_order_id: "stop-1".to_string(),
            order_request_id: "524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string(),
            ..PostStopOrderResponse::default()
        },
        ts_init,
    );

    assert_eq!(report.order_status, OrderStatus::Accepted);
    assert_eq!(report.venue_order_id.to_string(), "stop-1");
    assert_eq!(
        report.client_order_id.map(|id| id.to_string()).as_deref(),
        Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156")
    );
    assert_eq!(report.order_type, OrderType::StopMarket);
    assert_eq!(report.trigger_price, Some(Price::from("270.00")));
    assert_eq!(report.trigger_type, Some(TriggerType::Default));
    assert_eq!(report.quantity.as_decimal(), Decimal::from(20));
    assert_eq!(report.filled_qty.as_decimal(), Decimal::ZERO);
}

#[test]
fn broker_order_route_for_submit_selects_stop_service_by_environment_and_type() {
    use super::broker_order_route_for_submit;
    use crate::execution::TbankExecutionService;

    let base = TbankSubmitOrder {
            submit_method: crate::execution::TbankSubmitMethod::PostOrder,
        instrument_id: "SBER_TQBR.MOEX".to_string(),
        client_order_id: "client-1".to_string(),
        broker_request_id: "524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string(),
        side: TbankOrderSide::Buy,
        order_type: TbankOrderType::Market,
        time_in_force: TimeInForce::Ioc,
        quantity_units: Decimal::from(20),
        limit_price: None,
        trigger_price: None,
        trailing: None,
        confirm_margin_trade: false,
    };
    assert_eq!(
        broker_order_route_for_submit(&base, TbankExecutionService::LiveOrders),
        TbankBrokerOrderRoute::RegularOrder
    );
    assert_eq!(
        broker_order_route_for_submit(&base, TbankExecutionService::Sandbox),
        TbankBrokerOrderRoute::RegularOrder
    );

    let mut stop = base.clone();
    stop.order_type = TbankOrderType::StopMarket;
    assert_eq!(
        broker_order_route_for_submit(&stop, TbankExecutionService::LiveStopOrders),
        TbankBrokerOrderRoute::StopOrder
    );
    assert_eq!(
        broker_order_route_for_submit(&stop, TbankExecutionService::Sandbox),
        TbankBrokerOrderRoute::StopOrder
    );

    let mut trailing = base.clone();
    trailing.order_type = TbankOrderType::TrailingStopLimit;
    assert_eq!(
        broker_order_route_for_submit(&trailing, TbankExecutionService::Sandbox),
        TbankBrokerOrderRoute::StopOrder
    );
}

#[test]
fn stop_order_matches_submit_requires_exact_identity_and_prices() {
    use super::stop_order_matches_submit;

    let mut metadata = sber_metadata();
    metadata.lot = 10;

    let order = TbankSubmitOrder {
            submit_method: crate::execution::TbankSubmitMethod::PostOrder,
        instrument_id: "SBER_TQBR.MOEX".to_string(),
        client_order_id: "client-1".to_string(),
        broker_request_id: "524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string(),
        side: TbankOrderSide::Sell,
        order_type: TbankOrderType::StopMarket,
        time_in_force: TimeInForce::Gtc,
        quantity_units: Decimal::from(20),
        limit_price: None,
        trigger_price: Some(Decimal::from(270)),
        trailing: None,
        confirm_margin_trade: false,
    };

    let matching_stop = StopOrder {
        stop_order_id: "stop-1".to_string(),
        lots_requested: 2,
        direction: StopOrderDirection::Sell as i32,
        order_type: StopOrderType::StopLoss as i32,
        instrument_uid: metadata.instrument_uid.clone(),
        ticker: metadata.ticker.clone(),
        class_code: metadata.class_code.clone(),
        stop_price: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 270,
            nano: 0,
        }),
        exchange_order_type: ExchangeOrderType::Market as i32,
        ..StopOrder::default()
    };
    assert!(stop_order_matches_submit(&order, &metadata, &matching_stop));

    // A mismatched trigger price must not be attributed to this submit.
    let wrong_price = StopOrder {
        stop_price: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 271,
            nano: 0,
        }),
        ..matching_stop.clone()
    };
    assert!(!stop_order_matches_submit(&order, &metadata, &wrong_price));

    // A mismatched instrument identity must not be attributed to this submit.
    let wrong_instrument = StopOrder {
        instrument_uid: "other-uid".to_string(),
        ..matching_stop.clone()
    };
    assert!(!stop_order_matches_submit(
        &order,
        &metadata,
        &wrong_instrument
    ));

    // A mismatched direction must not be attributed to this submit.
    let wrong_direction = StopOrder {
        direction: StopOrderDirection::Buy as i32,
        ..matching_stop
    };
    assert!(!stop_order_matches_submit(
        &order,
        &metadata,
        &wrong_direction
    ));
}

#[tokio::test]
async fn prevalidated_orders_delegate_dynamic_permissions_to_broker() {
    for broker_validates in [false, true] {
        let mut client = test_client(TbankExecutionClientConfig {
            account_id: Some("account-1".to_owned()), enable_trading: true,
            broker_validates_trading_permissions: broker_validates,
            ..Default::default()
        });
        let mut metadata = sber_metadata();
        metadata.api_trade_available = false;
        metadata.buy_available = false;
        metadata.required_tests = vec!["test".to_owned()];
        client.runtime.instruments.lock().unwrap().insert(metadata.instrument_id.clone(), metadata);
        let cmd = submit_order_cmd_for("SBER_TQBR.MOEX", OrderType::Limit, None);
        let result = super::submit::prepare_nautilus_order(&mut client.runtime, cmd).await;
        assert_eq!(result.is_ok(), broker_validates, "{:#?}", result.err());
    }
}

#[tokio::test]
async fn live_node_applies_startup_portfolio_before_execution_is_ready() {
    let service = MockOperationsService::default();
    let calls = Arc::clone(&service.portfolio_calls);
    *service.portfolio_response.lock().unwrap() = Some(PortfolioResponse {
        account_id: "account-1".into(),
        total_amount_portfolio: Some(MoneyValue {
            currency: "rub".into(),
            units: 100,
            nano: 0,
        }),
        ..PortfolioResponse::default()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OperationsServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let config = TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        endpoint: Some(format!("http://{addr}")),
        token: Some("test-token".into()),
        account_id: Some("account-1".into()),
        ..Default::default()
    };
    let mut node = nautilus_live::node::LiveNode::builder(
        TraderId::from("TRADER-001"), nautilus_common::enums::Environment::Sandbox,
    ).unwrap()
        .with_reconciliation(false)
        .with_delay_post_stop_secs(0)
        .with_timeout_connection_secs(3)
        .add_exec_client(None, Box::new(crate::TbankExecutionClientFactory::new()), Box::new(config))
        .unwrap().build().unwrap();
    node.start().await.unwrap();
    assert!(node.is_running());
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    node.stop().await.unwrap();
}
