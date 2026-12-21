fn si_futures_metadata() -> crate::instruments::TbankInstrumentMetadata {
    let mut metadata = sber_metadata();
    metadata.instrument_id = "Si-9.26_SPBFUT.MOEX".to_string();
    metadata.ticker = "Si-9.26".to_string();
    metadata.class_code = "SPBFUT".to_string();
    metadata.instrument_uid = "si-future-uid".to_string();
    metadata.price_in_points = true;
    metadata.min_price_increment = Decimal::ONE;
    metadata.min_price_increment_amount = Some(Decimal::new(125, 1));
    metadata.lot = 1;
    metadata
}

fn futures_order_report_command(open_only: bool) -> GenerateOrderStatusReports {
    GenerateOrderStatusReports::new(
        UUID4::new(),
        UnixNanos::from(300),
        open_only,
        Some("SiZ6_SPBFUT.MOEX".parse().unwrap()),
        Some(UnixNanos::from(100)),
        Some(UnixNanos::from(300)),
        None,
        None,
    )
}

#[test]
fn order_report_scope_excludes_unrelated_future_before_metadata_resolution() {
    let cmd = futures_order_report_command(false);
    let old_future = OrderState {
        ticker: "SiU6".to_string(),
        class_code: "SPBFUT".to_string(),
        order_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 200,
        }),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lots_requested: 1,
        lots_executed: 1,
        ..OrderState::default()
    };
    let selected_future = OrderState {
        ticker: "SiZ6".to_string(),
        ..old_future.clone()
    };

    assert!(!super::nautilus::order_state_matches_report_command(&old_future, &cmd).unwrap());
    assert!(super::nautilus::order_state_matches_report_command(&selected_future, &cmd).unwrap());
}

#[test]
fn order_report_scope_defers_incomplete_instrument_identity_to_metadata_resolution() {
    let cmd = futures_order_report_command(false);
    let state = OrderState {
        order_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 200,
        }),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lots_requested: 1,
        lots_executed: 1,
        ..OrderState::default()
    };

    assert!(super::nautilus::order_state_matches_report_command(&state, &cmd).unwrap());
}

#[test]
fn working_order_reports_ignore_history_windows_but_keep_instrument_filter() {
    let cmd = futures_order_report_command(false);
    let active = OrderState {
        order_id: "working-order".to_string(),
        ticker: "SiZ6".to_string(),
        class_code: "SPBFUT".to_string(),
        order_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 500,
        }),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew as i32,
        lots_requested: 1,
        ..OrderState::default()
    };
    let wrong_instrument = OrderState {
        ticker: "SiU6".to_string(),
        ..active.clone()
    };

    assert!(super::nautilus::order_state_matches_report_command(&active, &cmd).unwrap());
    assert!(!super::nautilus::order_state_matches_report_command(&wrong_instrument, &cmd).unwrap());
}

#[test]
fn active_stop_and_child_reports_ignore_create_date_windows() {
    let cmd = futures_order_report_command(false);
    let old_active_stop = StopOrder {
        stop_order_id: "old-working-stop".to_string(),
        ticker: "SiZ6".to_string(),
        class_code: "SPBFUT".to_string(),
        create_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 50,
        }),
        status: StopOrderStatusOption::StopOrderStatusActive as i32,
        ..StopOrder::default()
    };
    assert!(
        super::nautilus::stop_order_matches_report_command(&old_active_stop, &cmd, None).unwrap()
    );

    let terminal_parent = StopOrder {
        status: StopOrderStatusOption::StopOrderStatusExecuted as i32,
        ..old_active_stop
    };
    let active_child = OrderState {
        order_id: "active-child".to_string(),
        order_request_id: terminal_parent.stop_order_id.clone(),
        ticker: "SiZ6".to_string(),
        class_code: "SPBFUT".to_string(),
        order_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 50,
        }),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew as i32,
        lots_requested: 1,
        ..OrderState::default()
    };
    assert!(
        super::nautilus::stop_order_matches_report_command(
            &terminal_parent,
            &cmd,
            Some(&active_child)
        )
        .unwrap()
    );
}

#[test]
fn terminal_stop_reports_use_child_time_and_inclusive_window_bounds() {
    let cmd = futures_order_report_command(false);
    let stop = StopOrder {
        stop_order_id: "terminal-stop".to_string(),
        ticker: "SiZ6".to_string(),
        class_code: "SPBFUT".to_string(),
        create_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 50,
        }),
        status: StopOrderStatusOption::StopOrderStatusExecuted as i32,
        ..StopOrder::default()
    };
    let child_at_start = OrderState {
        order_id: "terminal-child".to_string(),
        order_request_id: stop.stop_order_id.clone(),
        ticker: "SiZ6".to_string(),
        class_code: "SPBFUT".to_string(),
        order_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 100,
        }),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lots_requested: 1,
        lots_executed: 1,
        ..OrderState::default()
    };
    assert!(
        super::nautilus::stop_order_matches_report_command(&stop, &cmd, Some(&child_at_start))
            .unwrap()
    );
    let child_after_end = OrderState {
        order_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 301,
        }),
        ..child_at_start
    };
    assert!(
        !super::nautilus::stop_order_matches_report_command(&stop, &cmd, Some(&child_after_end))
            .unwrap()
    );
}

#[test]
fn open_order_filter_accepts_submitted_pending_cancel_and_partial_fill() {
    let cmd = futures_order_report_command(true);
    for status in [
        nautilus_model::enums::OrderStatus::Submitted,
        nautilus_model::enums::OrderStatus::PendingCancel,
        nautilus_model::enums::OrderStatus::PartiallyFilled,
    ] {
        let report = OrderStatusReport::new(
            "TBANK-001".into(),
            "SiZ6_SPBFUT.MOEX".parse().unwrap(),
            Some("working-order".into()),
            "venue-order".into(),
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Gtc,
            status,
            Quantity::from(1),
            Quantity::from(0),
            UnixNanos::from(500),
            UnixNanos::from(500),
            UnixNanos::from(500),
            Some(UUID4::new()),
        );
        assert!(super::nautilus::order_report_matches_command(&report, &cmd));
    }
}

#[test]
fn stop_report_scope_excludes_old_unrelated_future_before_metadata_resolution() {
    let cmd = futures_order_report_command(false);
    let old_future_stop = StopOrder {
        stop_order_id: "old-u6-stop".to_string(),
        ticker: "SiU6".to_string(),
        class_code: "SPBFUT".to_string(),
        create_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 200,
        }),
        status: StopOrderStatusOption::StopOrderStatusCanceled as i32,
        ..StopOrder::default()
    };
    let old_selected_contract_stop = StopOrder {
        ticker: "SiZ6".to_string(),
        create_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 50,
        }),
        ..old_future_stop.clone()
    };
    let current_selected_contract_stop = StopOrder {
        ticker: "SiZ6".to_string(),
        create_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 200,
        }),
        ..old_future_stop.clone()
    };

    assert!(
        !super::nautilus::stop_order_matches_report_command(&old_future_stop, &cmd, None).unwrap()
    );
    assert!(
        !super::nautilus::stop_order_matches_report_command(
            &old_selected_contract_stop,
            &cmd,
            None
        )
        .unwrap()
    );
    assert!(
        super::nautilus::stop_order_matches_report_command(
            &current_selected_contract_stop,
            &cmd,
            None
        )
        .unwrap()
    );
}

#[test]
fn stop_report_scope_defers_incomplete_instrument_identity_to_metadata_resolution() {
    let cmd = futures_order_report_command(false);
    let stop = StopOrder {
        stop_order_id: "stop-with-uid-only".to_string(),
        instrument_uid: "si-future-uid".to_string(),
        create_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 200,
        }),
        status: StopOrderStatusOption::StopOrderStatusCanceled as i32,
        ..StopOrder::default()
    };

    assert!(super::nautilus::stop_order_matches_report_command(&stop, &cmd, None).unwrap());
}

#[test]
fn activated_stop_parent_is_kept_when_its_child_matches_the_report_window() {
    let cmd = futures_order_report_command(false);
    let stop = StopOrder {
        stop_order_id: "parent-stop".to_string(),
        ticker: "SiZ6".to_string(),
        class_code: "SPBFUT".to_string(),
        create_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 50,
        }),
        status: StopOrderStatusOption::StopOrderStatusExecuted as i32,
        ..StopOrder::default()
    };
    let child = OrderState {
        order_id: "child-order".to_string(),
        order_request_id: "parent-stop".to_string(),
        ticker: "SiZ6".to_string(),
        class_code: "SPBFUT".to_string(),
        order_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 200,
        }),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lots_requested: 1,
        lots_executed: 1,
        ..OrderState::default()
    };

    assert!(super::nautilus::stop_order_links_to_state(&stop, &child));
    assert!(super::nautilus::stop_order_matches_report_command(&stop, &cmd, Some(&child)).unwrap());
}

#[test]
fn open_order_report_scope_skips_old_terminal_stops_before_metadata_resolution() {
    let cmd = futures_order_report_command(true);
    let terminal_stop = StopOrder {
        ticker: "SiZ6".to_string(),
        class_code: "SPBFUT".to_string(),
        create_date: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: 200,
        }),
        status: StopOrderStatusOption::StopOrderStatusCanceled as i32,
        ..StopOrder::default()
    };

    assert!(
        !super::nautilus::stop_order_matches_report_command(&terminal_stop, &cmd, None).unwrap()
    );
}

#[test]
fn futures_post_order_price_is_converted_to_points() {
    let metadata = si_futures_metadata();
    let cmd = submit_order_cmd_for("Si-9.26_SPBFUT.MOEX", OrderType::Market, None);
    let response = PostOrderResponse {
        order_id: "future-order-1".to_string(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lots_requested: 2,
        lots_executed: 2,
        executed_order_price: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 875_006,
            nano: 250_000_000,
        }),
        ..PostOrderResponse::default()
    };

    let report = super::order_status_report_from_post_order_response(
        "TBANK-001".into(),
        &cmd,
        &response,
        &metadata,
        super::current_unix_nanos(),
    )
    .unwrap();

    assert_eq!(report.avg_px, Some(Decimal::new(700005, 1)));
}

#[test]
fn futures_order_state_price_is_normalized_from_cumulative_value() {
    let metadata = si_futures_metadata();
    let report = super::order_status_report_from_state_with_metadata(
        "TBANK-001".into(),
        OrderState {
            order_id: "future-order-1".to_string(),
            lots_requested: 2,
            lots_executed: 2,
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
            executed_order_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 1_750_000,
                nano: 0,
            }),
            ..OrderState::default()
        },
        super::current_unix_nanos(),
        "Si-9.26_SPBFUT.MOEX".parse().unwrap(),
        metadata.lot,
        Some(&metadata),
    )
    .unwrap();

    assert_eq!(report.avg_px, Some(Decimal::from(70_000)));
}

#[test]
fn order_state_uses_per_instrument_stage_price_over_cumulative_average() {
    let mut metadata = sber_metadata();
    metadata.instrument_id = "X5_TQBR.MOEX".to_string();
    metadata.ticker = "X5".to_string();
    metadata.instrument_uid = "x5-uid".to_string();
    metadata.lot = 1;
    let report = super::order_status_report_from_state_with_metadata(
        "TBANK-001".into(),
        OrderState {
            order_id: "x5-order-1".to_string(),
            lots_requested: 8,
            lots_executed: 8,
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
            instrument_uid: metadata.instrument_uid.clone(),
            ticker: metadata.ticker.clone(),
            class_code: metadata.class_code.clone(),
            executed_order_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 14_507,
                nano: 0,
            }),
            stages: vec![crate::grpc::generated::OrderStage {
                price: Some(MoneyValue {
                    currency: "rub".to_string(),
                    units: 1_813,
                    nano: 375_000_000,
                }),
                quantity: 8,
                ..crate::grpc::generated::OrderStage::default()
            }],
            ..OrderState::default()
        },
        super::current_unix_nanos(),
        "X5_TQBR.MOEX".parse().unwrap(),
        metadata.lot,
        Some(&metadata),
    )
    .unwrap();

    assert_eq!(report.avg_px, Some(Decimal::new(1_813_375, 3)));
}

#[test]
fn order_state_stream_uses_embedded_trade_price_for_fill_and_average() {
    let mut metadata = sber_metadata();
    metadata.instrument_id = "X5_TQBR.MOEX".to_string();
    metadata.ticker = "X5".to_string();
    metadata.instrument_uid = "x5-uid".to_string();
    metadata.lot = 1;
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata,
    )])));
    let state = order_state_stream_response::OrderState {
        order_id: "x5-order-1".to_string(),
        trade_order_id: "x5-trade-order-1".to_string(),
        order_request_id: Some("x5-request-1".to_string()),
        account_id: "account-1".to_string(),
        ticker: "X5".to_string(),
        class_code: "TQBR".to_string(),
        instrument_uid: "x5-uid".to_string(),
        lot_size: 1,
        direction: OrderDirection::Buy as i32,
        order_type: crate::grpc::generated::OrderType::Market as i32,
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lots_requested: 8,
        lots_executed: 8,
        executed_order_price: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 14_507,
            nano: 0,
        }),
        trades: vec![OrderTrade {
            price: Some(Quotation {
                units: 1_813,
                nano: 375_000_000,
            }),
            quantity: 8,
            trade_id: "x5-fill-1".to_string(),
            ..OrderTrade::default()
        }],
        ..order_state_stream_response::OrderState::default()
    };
    let report = super::stream_order_status_report_from_state_with_instruments(
        state.clone(),
        "x5-order-1",
        super::current_unix_nanos(),
        None,
        None,
        Some(&instruments),
    )
    .unwrap();

    assert_eq!(report.avg_px, Some(Decimal::new(1_813_375, 3)));
    let fills = super::fill_reports_from_order_state_stream(
        &state,
        "x5-order-1",
        None,
        super::current_unix_nanos(),
        &instruments,
    );
    let fill = fills.into_iter().next().unwrap().unwrap();
    assert_eq!(fill.last_qty.as_decimal(), Decimal::from(8));
    assert_eq!(fill.last_px.as_decimal(), Decimal::new(1_813_375, 3));
    assert!(fill.client_order_id.is_none());
}

#[test]
fn order_state_stream_fill_uses_only_resolved_client_order_id() {
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata,
    )])));
    let state = order_state_stream_response::OrderState {
        order_id: "external-order-1".to_string(),
        order_request_id: Some("tbank-request-id".to_string()),
        account_id: "account-1".to_string(),
        ticker: "SBER".to_string(),
        class_code: "TQBR".to_string(),
        instrument_uid: "sber-uid".to_string(),
        direction: OrderDirection::Buy as i32,
        trades: vec![OrderTrade {
            price: Some(Quotation {
                units: 100,
                nano: 0,
            }),
            quantity: 1,
            trade_id: "external-fill-1".to_string(),
            ..OrderTrade::default()
        }],
        ..order_state_stream_response::OrderState::default()
    };

    let unresolved = super::fill_reports_from_order_state_stream(
        &state,
        "external-order-1",
        None,
        super::current_unix_nanos(),
        &instruments,
    )
    .into_iter()
    .next()
    .unwrap()
    .unwrap();
    assert!(unresolved.client_order_id.is_none());

    let resolved = super::fill_reports_from_order_state_stream(
        &state,
        "external-order-1",
        Some("nautilus-order-1"),
        super::current_unix_nanos(),
        &instruments,
    )
    .into_iter()
    .next()
    .unwrap()
    .unwrap();
    assert_eq!(
        resolved.client_order_id.map(|id| id.to_string()),
        Some("nautilus-order-1".to_string())
    );
}

#[test]
fn order_state_stream_average_is_bounded_to_nautilus_precision() {
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata,
    )])));
    let report = super::stream_order_status_report_from_state_with_instruments(
        order_state_stream_response::OrderState {
            order_id: "stream-order-average-1".to_string(),
            trade_order_id: "stream-trade-average-1".to_string(),
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            lot_size: 1,
            lots_requested: 3,
            lots_executed: 3,
            trades: vec![
                OrderTrade {
                    price: Some(Quotation {
                        units: 100,
                        nano: 0,
                    }),
                    quantity: 1,
                    trade_id: "stream-trade-1".to_string(),
                    ..OrderTrade::default()
                },
                OrderTrade {
                    price: Some(Quotation {
                        units: 101,
                        nano: 0,
                    }),
                    quantity: 2,
                    trade_id: "stream-trade-2".to_string(),
                    ..OrderTrade::default()
                },
            ],
            ..order_state_stream_response::OrderState::default()
        },
        "stream-order-average-1",
        super::current_unix_nanos(),
        None,
        None,
        Some(&instruments),
    )
    .unwrap();

    let expected = Price::from_decimal_dp(
        Decimal::from(302) / Decimal::from(3),
        nautilus_model::types::fixed::FIXED_PRECISION,
    )
    .unwrap()
    .as_decimal();
    assert_eq!(report.avg_px, Some(expected));
    assert!(Price::from_decimal(report.avg_px.unwrap()).is_ok());
}

#[test]
fn order_state_average_uses_cumulative_fallback_for_incomplete_stages() {
    let metadata = sber_metadata();
    let report = super::order_status_report_from_state_with_metadata(
        "TBANK-001".into(),
        OrderState {
            order_id: "state-order-average-1".to_string(),
            lots_requested: 10,
            lots_executed: 10,
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
            executed_order_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 1_050,
                nano: 0,
            }),
            stages: vec![
                crate::grpc::generated::OrderStage {
                    price: Some(MoneyValue {
                        currency: "rub".to_string(),
                        units: 100,
                        nano: 0,
                    }),
                    quantity: 5,
                    ..crate::grpc::generated::OrderStage::default()
                },
                crate::grpc::generated::OrderStage {
                    quantity: 5,
                    ..crate::grpc::generated::OrderStage::default()
                },
            ],
            ..OrderState::default()
        },
        super::current_unix_nanos(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        metadata.lot,
        Some(&metadata),
    )
    .unwrap();

    assert_eq!(report.avg_px, Some(Decimal::from(105)));
}

#[test]
fn order_state_stream_average_uses_cumulative_fallback_for_incomplete_trades() {
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata,
    )])));
    let report = super::stream_order_status_report_from_state_with_instruments(
        order_state_stream_response::OrderState {
            order_id: "stream-order-average-2".to_string(),
            trade_order_id: "stream-trade-average-2".to_string(),
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            lot_size: 1,
            lots_requested: 10,
            lots_executed: 10,
            executed_order_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 105,
                nano: 0,
            }),
            trades: vec![
                OrderTrade {
                    price: Some(Quotation {
                        units: 100,
                        nano: 0,
                    }),
                    quantity: 5,
                    trade_id: "stream-trade-3".to_string(),
                    ..OrderTrade::default()
                },
                OrderTrade {
                    quantity: 5,
                    trade_id: "stream-trade-4".to_string(),
                    ..OrderTrade::default()
                },
            ],
            ..order_state_stream_response::OrderState::default()
        },
        "stream-order-average-2",
        super::current_unix_nanos(),
        None,
        None,
        Some(&instruments),
    )
    .unwrap();

    assert_eq!(report.avg_px, Some(Decimal::from(105)));
}

#[test]
fn order_state_stream_does_not_create_average_from_partial_trades() {
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata,
    )])));
    let report = super::stream_order_status_report_from_state_with_instruments(
        order_state_stream_response::OrderState {
            order_id: "stream-order-average-3".to_string(),
            trade_order_id: "stream-trade-average-3".to_string(),
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            lot_size: 1,
            lots_requested: 10,
            lots_executed: 10,
            order_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 100,
                nano: 0,
            }),
            trades: vec![
                OrderTrade {
                    price: Some(Quotation {
                        units: 100,
                        nano: 0,
                    }),
                    quantity: 5,
                    trade_id: "stream-trade-5".to_string(),
                    ..OrderTrade::default()
                },
                OrderTrade {
                    quantity: 5,
                    trade_id: "stream-trade-6".to_string(),
                    ..OrderTrade::default()
                },
            ],
            ..order_state_stream_response::OrderState::default()
        },
        "stream-order-average-3",
        super::current_unix_nanos(),
        None,
        None,
        Some(&instruments),
    )
    .unwrap();

    assert!(report.avg_px.is_none());
}

#[test]
fn futures_portfolio_fallback_price_is_converted_to_points() {
    let metadata = si_futures_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let position = PortfolioPosition {
        instrument_uid: metadata.instrument_uid.clone(),
        figi: metadata.figi.clone(),
        ticker: metadata.ticker.clone(),
        class_code: metadata.class_code.clone(),
        quantity: Some(Quotation { units: 2, nano: 0 }),
        average_position_price: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 875_000,
            nano: 0,
        }),
        ..PortfolioPosition::default()
    };

    let report = super::position_status_report_from_portfolio_with_instruments(
        "TBANK-001".into(),
        &position,
        super::current_unix_nanos(),
        Some(&instruments),
    )
    .unwrap();

    assert_eq!(report.avg_px_open, Some(Decimal::from(70_000)));
}

#[test]
fn netting_position_reports_do_not_expose_tbank_position_uid_as_venue_id() {
    let metadata = sber_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let portfolio = PortfolioPosition {
        instrument_uid: metadata.instrument_uid.clone(),
        figi: metadata.figi.clone(),
        ticker: metadata.ticker.clone(),
        class_code: metadata.class_code.clone(),
        position_uid: metadata.position_uid.clone(),
        quantity: Some(Quotation { units: -2, nano: 0 }),
        ..PortfolioPosition::default()
    };
    let portfolio_report = super::position_status_report_from_portfolio_with_instruments(
        "TBANK-001".into(),
        &portfolio,
        super::current_unix_nanos(),
        Some(&instruments),
    )
    .unwrap();
    assert_eq!(portfolio_report.venue_position_id, None);

    let security = PositionsSecurities {
        instrument_uid: metadata.instrument_uid.clone(),
        figi: metadata.figi.clone(),
        ticker: metadata.ticker.clone(),
        class_code: metadata.class_code.clone(),
        position_uid: metadata.position_uid.clone(),
        balance: -2,
        ..PositionsSecurities::default()
    };
    let security_report = super::position_status_report_from_security_with_instruments(
        "TBANK-001".into(),
        &security,
        super::current_unix_nanos(),
        Some(&instruments),
    )
    .unwrap();
    assert_eq!(security_report.venue_position_id, None);

    let future = crate::grpc::generated::PositionsFutures {
        instrument_uid: metadata.instrument_uid,
        figi: metadata.figi,
        ticker: metadata.ticker,
        class_code: metadata.class_code,
        position_uid: metadata.position_uid,
        balance: -2,
        ..crate::grpc::generated::PositionsFutures::default()
    };
    let future_report = super::position_status_report_from_future_with_instruments(
        "TBANK-001".into(),
        &future,
        super::current_unix_nanos(),
        &instruments,
    )
    .unwrap();
    assert_eq!(future_report.venue_position_id, None);
}

#[test]
fn numeric_tbank_account_id_is_prefixed_for_nautilus_reports() {
    assert_eq!(
        super::nautilus_account_id("2289788994").to_string(),
        "TBANK-2289788994"
    );
    assert_eq!(
        super::nautilus_account_id("MOEX-account-1").to_string(),
        "MOEX-account-1"
    );
}

#[test]
fn portfolio_account_state_uses_currency_cash_as_free_balance() {
    let portfolio = PortfolioResponse {
        account_id: "2289788994".to_string(),
        total_amount_portfolio: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 100_000,
            nano: 0,
        }),
        total_amount_currencies: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 25_000,
            nano: 0,
        }),
        ..PortfolioResponse::default()
    };

    let state = super::account_state_from_portfolio(&portfolio)
        .unwrap()
        .unwrap();
    let balance = &state.balances[0];

    assert_eq!(state.account_id.to_string(), "TBANK-2289788994");
    assert_eq!(balance.total.as_f64(), 100_000.0);
    assert_eq!(balance.free.as_f64(), 25_000.0);
    assert_eq!(balance.locked.as_f64(), 75_000.0);
}

#[test]
fn portfolio_account_state_omits_complete_balance_snapshot_marker() {
    use nautilus_model::events::account::state::BALANCES_SNAPSHOT_COMPLETE_INFO_KEY;

    let total = MoneyValue {
        currency: "rub".to_string(),
        units: 100_000,
        nano: 0,
    };
    for variation_margin in [
        None,
        Some(MoneyValue {
            units: 50,
            ..total.clone()
        }),
    ] {
        let portfolio = PortfolioResponse {
            account_id: "test-account".to_string(),
            total_amount_portfolio: Some(total.clone()),
            total_var_margin: variation_margin,
            ..Default::default()
        };
        let state = super::account_state_from_portfolio(&portfolio)
            .unwrap()
            .expect("portfolio total produces an account state");
        assert!(
            state
                .info
                .as_ref()
                .is_none_or(|info| !info.contains_key(BALANCES_SNAPSHOT_COMPLETE_INFO_KEY)),
            "the portfolio total is an aggregate in the valuation currency"
        );
    }
}

#[test]
fn portfolio_account_state_supports_kazakhstani_tenge() {
    let portfolio = PortfolioResponse {
        account_id: "2289788994".to_string(),
        total_amount_portfolio: Some(MoneyValue {
            currency: "kzt".to_string(),
            units: 100_000,
            nano: 0,
        }),
        total_amount_currencies: Some(MoneyValue {
            currency: "kzt".to_string(),
            units: 25_000,
            nano: 0,
        }),
        ..PortfolioResponse::default()
    };

    let state = super::account_state_from_portfolio(&portfolio)
        .unwrap()
        .unwrap();
    let balance = &state.balances[0];

    assert_eq!(balance.currency.code.as_str(), "KZT");
    assert_eq!(balance.total.as_f64(), 100_000.0);
    assert_eq!(balance.free.as_f64(), 25_000.0);
}

#[test]
fn portfolio_account_state_exposes_variation_margin_in_info() {
    let portfolio = PortfolioResponse {
        account_id: "2289788994".to_string(),
        total_amount_portfolio: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 100_000,
            nano: 0,
        }),
        total_var_margin: Some(MoneyValue {
            currency: "rub".to_string(),
            units: -1_250,
            nano: -500_000_000,
        }),
        total_var_margin_settled: Some(MoneyValue {
            currency: "rub".to_string(),
            units: -1_000,
            nano: 0,
        }),
        ..PortfolioResponse::default()
    };

    let state = super::account_state_from_portfolio(&portfolio)
        .unwrap()
        .unwrap();
    let info = state.info.as_ref().expect("variation margin info");
    assert_eq!(
        info.get_str(crate::execution::TBANK_TOTAL_VAR_MARGIN_INFO_KEY),
        Some("-1250.5")
    );
    assert_eq!(
        info.get_str(crate::execution::TBANK_TOTAL_VAR_MARGIN_SETTLED_INFO_KEY),
        Some("-1000")
    );
}

#[test]
fn trades_stream_fill_uses_figi_when_uid_is_empty() {
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "cached-sber-uid".to_string();
    metadata.figi = "BBG004730N88".to_string();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata,
    )])));

    let instrument_id = super::instrument_id_from_ticker_class_or_cached_identity(
        "",
        "",
        "",
        "BBG004730N88",
        Some(&instruments),
    )
    .unwrap();

    assert_eq!(instrument_id.to_string(), "SBER_TQBR.MOEX");
}

#[test]
fn cached_identity_does_not_fallback_after_authoritative_identity_miss() {
    let metadata = sber_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata,
    )])));

    let error = super::instrument_id_from_ticker_class_or_cached_identity(
        "SBER",
        "TQBR",
        "stale-broker-uid",
        "stale-figi",
        Some(&instruments),
    )
    .unwrap_err();

    assert!(error.to_string().contains("refusing to infer venue"));
}

#[test]
fn cached_identity_uses_unique_ticker_class_only_without_authoritative_identity() {
    let metadata = sber_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata,
    )])));

    let instrument_id = super::instrument_id_from_ticker_class_or_cached_identity(
        "SBER",
        "TQBR",
        "",
        "",
        Some(&instruments),
    )
    .unwrap();

    assert_eq!(instrument_id.to_string(), "SBER_TQBR.MOEX");
}

#[test]
fn order_state_stream_uses_instrument_uid_for_cached_venue_resolution() {
    let mut metadata = sber_metadata();
    metadata.instrument_id = "AAPL_SPBXM.SPBE".to_string();
    metadata.ticker = "AAPL".to_string();
    metadata.class_code = "SPBXM".to_string();
    metadata.instrument_uid = "aapl-spbe-uid".to_string();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata,
    )])));

    let report = super::stream_order_status_report_from_state_with_instruments(
        order_state_stream_response::OrderState {
            order_id: "exchange-order-1".to_string(),
            trade_order_id: "trade-order-1".to_string(),
            instrument_uid: "aapl-spbe-uid".to_string(),
            ticker: "AAPL".to_string(),
            class_code: "SPBXM".to_string(),
            lot_size: 1,
            ..order_state_stream_response::OrderState::default()
        },
        "exchange-order-1",
        super::current_unix_nanos(),
        None,
        None,
        Some(&instruments),
    )
    .unwrap();

    assert_eq!(report.instrument_id.to_string(), "AAPL_SPBXM.SPBE");
}

#[test]
fn futures_order_state_stream_price_is_already_in_points() {
    let metadata = si_futures_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let report = super::stream_order_status_report_from_state_with_instruments(
        order_state_stream_response::OrderState {
            order_id: "future-stream-order-1".to_string(),
            trade_order_id: "future-stream-trade-1".to_string(),
            instrument_uid: metadata.instrument_uid,
            ticker: metadata.ticker,
            class_code: metadata.class_code,
            lot_size: 1,
            order_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 70_000,
                nano: 0,
            }),
            ..order_state_stream_response::OrderState::default()
        },
        "future-stream-order-1",
        super::current_unix_nanos(),
        None,
        None,
        Some(&instruments),
    )
    .unwrap();

    assert_eq!(
        report.price.map(|price| price.as_decimal()),
        Some(Decimal::from(70_000))
    );
}

#[test]
fn order_state_stream_average_price_is_not_divided_by_lots() {
    let metadata = sber_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let report = super::stream_order_status_report_from_state_with_instruments(
        order_state_stream_response::OrderState {
            order_id: "stream-order-with-fill".to_string(),
            trade_order_id: "stream-trade-with-fill".to_string(),
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
            instrument_uid: metadata.instrument_uid,
            ticker: metadata.ticker,
            class_code: metadata.class_code,
            lot_size: 10,
            lots_requested: 2,
            lots_executed: 2,
            executed_order_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 275,
                nano: 0,
            }),
            ..order_state_stream_response::OrderState::default()
        },
        "stream-order-with-fill",
        super::current_unix_nanos(),
        None,
        None,
        Some(&instruments),
    )
    .unwrap();

    assert_eq!(report.avg_px, Some(Decimal::from(275)));
}

#[test]
fn stop_order_maps_to_order_status_report() {
    let ts_init = super::current_unix_nanos();
    let report = super::stop_order_status_report_with_context(
        "account-1".into(),
        StopOrder {
            stop_order_id: "stop-1".to_string(),
            lots_requested: 2,
            direction: StopOrderDirection::Sell as i32,
            order_type: StopOrderType::StopLoss as i32,
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            stop_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 275,
                nano: 0,
            }),
            status: StopOrderStatusOption::StopOrderStatusActive as i32,
            ..StopOrder::default()
        },
        ts_init,
        10,
        None,
        None,
    )
    .unwrap();

    assert_eq!(report.instrument_id.to_string(), "SBER_TQBR.MOEX");
    assert_eq!(report.venue_order_id.to_string(), "stop-1");
    assert_eq!(report.order_side, Some(OrderSide::Sell));
    assert_eq!(report.order_type, OrderType::StopMarket);
    assert_eq!(report.trigger_type, Some(TriggerType::Default));
    assert_eq!(report.order_status, OrderStatus::Accepted);
    assert_eq!(report.quantity.as_decimal(), Decimal::from(20));
    assert_eq!(
        report.trigger_price.unwrap().as_decimal(),
        Decimal::from(275)
    );
}

#[test]
fn managed_market_if_touched_type_survives_stop_query_translation() {
    let report = super::stop_order_status_report_with_context(
        "account-1".into(),
        StopOrder {
            stop_order_id: "mit-stop-1".to_string(),
            direction: StopOrderDirection::Buy as i32,
            order_type: StopOrderType::TakeProfit as i32,
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            stop_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 275,
                nano: 0,
            }),
            status: StopOrderStatusOption::StopOrderStatusActive as i32,
            ..StopOrder::default()
        },
        super::current_unix_nanos(),
        10,
        None,
        Some(TbankOrderType::MarketIfTouched),
    )
    .unwrap();

    assert_eq!(report.order_type, OrderType::MarketIfTouched);
    assert_eq!(
        report.trigger_price.unwrap().as_decimal(),
        Decimal::from(275)
    );
}

#[test]
fn limit_take_profit_stop_query_preserves_limit_if_touched_type() {
    let report = super::stop_order_status_report_with_context(
        "account-1".into(),
        StopOrder {
            stop_order_id: "limit-tp-stop-1".to_string(),
            direction: StopOrderDirection::Buy as i32,
            order_type: StopOrderType::TakeProfit as i32,
            exchange_order_type: ExchangeOrderType::Limit as i32,
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            stop_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 275,
                nano: 0,
            }),
            status: StopOrderStatusOption::StopOrderStatusActive as i32,
            ..StopOrder::default()
        },
        super::current_unix_nanos(),
        10,
        None,
        None,
    )
    .unwrap();

    assert_eq!(report.order_type, OrderType::LimitIfTouched);
}

#[test]
fn futures_stop_query_report_preserves_point_prices() {
    let metadata = si_futures_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let report = super::stop_order_status_report_with_context(
        "account-1".into(),
        StopOrder {
            stop_order_id: "future-stop-1".to_string(),
            direction: StopOrderDirection::Sell as i32,
            order_type: StopOrderType::StopLoss as i32,
            instrument_uid: metadata.instrument_uid.clone(),
            ticker: metadata.ticker.clone(),
            class_code: metadata.class_code.clone(),
            price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 70_000,
                nano: 0,
            }),
            stop_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 70_000,
                nano: 0,
            }),
            status: StopOrderStatusOption::StopOrderStatusActive as i32,
            ..StopOrder::default()
        },
        super::current_unix_nanos(),
        1,
        Some(&instruments),
        None,
    )
    .unwrap();

    assert_eq!(
        report.price.map(|price| price.as_decimal()),
        Some(Decimal::from(70_000))
    );
    assert_eq!(
        report.trigger_price.map(|price| price.as_decimal()),
        Some(Decimal::from(70_000))
    );
}

#[test]
fn futures_stop_stream_report_preserves_point_prices() {
    let metadata = si_futures_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let client_order_id = "524b1a03-efdd-4cd0-bd56-7cc6570c7156";
    let pending_submits = Arc::new(Mutex::new(HashMap::from([(
        client_order_id.to_string(),
        TbankPendingSubmit {
            submit_method: crate::execution::TbankSubmitMethod::PostOrder,
            trade_intent_id: None,
            broker_trade_order_id: None,
            broker_receipt_id: None,
            instrument_id: metadata.instrument_id.clone(),
            submitted_ts: super::current_unix_nanos(),
            quantity_units: Decimal::ONE,
            side: TbankOrderSide::Sell,
            order_type: TbankOrderType::StopMarket,
            time_in_force: TimeInForce::Gtc,
            limit_price: None,
            trigger_price: None,
            trailing: None,
            confirm_margin_trade: false,
            venue_order_id: Some("future-stop-stream-1".to_string()),
            last_reconciliation_ts: None,
            stage: TbankPendingSubmitStage::Submitted,
            recovery_attempts: 0,
        },
    )])));
    let broker_order_index = Arc::new(Mutex::new(TbankBrokerOrderIndex::default()));
    broker_order_index.lock().unwrap().record_mapping(
        TbankBrokerOrderRoute::StopOrder,
        client_order_id,
        "future-stop-stream-1",
    );

    let report = super::stream_stop_order_status_report_from_state_with_instruments(
        order_state_stream_response::StopOrderState {
            stop_order_id: "future-stop-stream-1".to_string(),
            account_id: "account-1".to_string(),
            direction: OrderDirection::Sell as i32,
            price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 70_000,
                nano: 0,
            }),
            stop_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 70_000,
                nano: 0,
            }),
            instrument_uid: metadata.instrument_uid,
            ticker: metadata.ticker,
            class_code: metadata.class_code,
            status: StopOrderStatusOption::StopOrderStatusActive as i32,
            ..order_state_stream_response::StopOrderState::default()
        },
        super::current_unix_nanos(),
        &pending_submits,
        &broker_order_index,
        Some(&instruments),
    )
    .unwrap()
    .unwrap();

    assert_eq!(
        report.price.map(|price| price.as_decimal()),
        Some(Decimal::from(70_000))
    );
    assert_eq!(
        report.trigger_price.map(|price| price.as_decimal()),
        Some(Decimal::from(70_000))
    );
}

#[test]
fn take_profit_stop_query_falls_back_to_market_if_touched() {
    let report = super::stop_order_status_report_with_context(
        "account-1".into(),
        StopOrder {
            stop_order_id: "mit-stop-after-restart".to_string(),
            direction: StopOrderDirection::Buy as i32,
            order_type: StopOrderType::TakeProfit as i32,
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            stop_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 275,
                nano: 0,
            }),
            status: StopOrderStatusOption::StopOrderStatusActive as i32,
            ..StopOrder::default()
        },
        super::current_unix_nanos(),
        10,
        None,
        None,
    )
    .unwrap();

    assert_eq!(report.order_type, OrderType::MarketIfTouched);
}

#[test]
fn trailing_stop_query_preserves_native_offsets() {
    let ts_init = super::current_unix_nanos();
    let report = super::stop_order_status_report_with_context(
        "account-1".into(),
        StopOrder {
            stop_order_id: "trailing-1".to_string(),
            lots_requested: 2,
            direction: StopOrderDirection::Sell as i32,
            order_type: StopOrderType::TakeProfit as i32,
            take_profit_type: TakeProfitType::Trailing as i32,
            exchange_order_type: ExchangeOrderType::Limit as i32,
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            stop_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 275,
                nano: 0,
            }),
            trailing_data: Some(stop_order::TrailingData {
                indent: Some(Quotation {
                    units: 1,
                    nano: 250_000_000,
                }),
                indent_type: TrailingValueType::TrailingValueRelative as i32,
                spread: Some(Quotation {
                    units: 0,
                    nano: 500_000_000,
                }),
                spread_type: TrailingValueType::TrailingValueRelative as i32,
                ..stop_order::TrailingData::default()
            }),
            status: StopOrderStatusOption::StopOrderStatusActive as i32,
            ..StopOrder::default()
        },
        ts_init,
        10,
        None,
        None,
    )
    .unwrap();

    assert_eq!(report.order_type, OrderType::TrailingStopLimit);
    assert_eq!(
        report.activation_price.unwrap().as_decimal(),
        Decimal::from(275)
    );
    assert!(report.trigger_price.is_none());
    assert_eq!(report.trailing_offset, Some(Decimal::from(125)));
    assert_eq!(report.limit_offset, Some(Decimal::from(50)));
    assert_eq!(
        report.trailing_offset_type,
        Some(TrailingOffsetType::BasisPoints)
    );
    assert_eq!(report.trigger_type, Some(TriggerType::LastPrice));
}

#[test]
fn futures_trailing_stop_report_preserves_point_activation_and_offsets() {
    let metadata = si_futures_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let report = super::stop_order_status_report_with_context(
        "account-1".into(),
        StopOrder {
            stop_order_id: "future-trailing-1".to_string(),
            lots_requested: 1,
            direction: StopOrderDirection::Sell as i32,
            order_type: StopOrderType::TakeProfit as i32,
            take_profit_type: TakeProfitType::Trailing as i32,
            exchange_order_type: ExchangeOrderType::Limit as i32,
            instrument_uid: metadata.instrument_uid.clone(),
            ticker: metadata.ticker.clone(),
            class_code: metadata.class_code.clone(),
            stop_price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 70_000,
                nano: 0,
            }),
            trailing_data: Some(stop_order::TrailingData {
                indent: Some(Quotation { units: 10, nano: 0 }),
                indent_type: TrailingValueType::TrailingValueAbsolute as i32,
                spread: Some(Quotation { units: 2, nano: 0 }),
                spread_type: TrailingValueType::TrailingValueAbsolute as i32,
                ..stop_order::TrailingData::default()
            }),
            status: StopOrderStatusOption::StopOrderStatusActive as i32,
            ..StopOrder::default()
        },
        super::current_unix_nanos(),
        1,
        Some(&instruments),
        None,
    )
    .unwrap();

    assert_eq!(
        report.activation_price.map(|price| price.as_decimal()),
        Some(Decimal::from(70_000))
    );
    assert_eq!(report.trailing_offset, Some(Decimal::from(10)));
    assert_eq!(report.limit_offset, Some(Decimal::from(2)));
}

#[test]
fn futures_cursor_operation_trade_price_is_already_in_points() {
    let metadata = si_futures_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let broker_order_index = Arc::new(Mutex::new(TbankBrokerOrderIndex::default()));
    broker_order_index
        .lock()
        .unwrap()
        .record_trade_order_mapping("future-trade-1", "future-order-1");
    let reports = super::fill_reports_from_cursor_operation_with_instruments(
        "TBANK-001".into(),
        &OperationItem {
            id: "future-operation-1".to_string(),
            r#type: TbankOperationType::Buy as i32,
            instrument_uid: metadata.instrument_uid.clone(),
            ticker: metadata.ticker.clone(),
            class_code: metadata.class_code.clone(),
            position_uid: metadata.position_uid.clone(),
            trades_info: Some(OperationItemTrades {
                trades: vec![OperationItemTrade {
                    num: "future-trade-1".to_string(),
                    quantity: 1,
                    price: Some(MoneyValue {
                        currency: "rub".to_string(),
                        units: 70_000,
                        nano: 0,
                    }),
                    ..OperationItemTrade::default()
                }],
            }),
            ..OperationItem::default()
        },
        super::current_unix_nanos(),
        Some(&instruments),
        Some(&broker_order_index),
    );

    let report = reports.into_iter().next().unwrap().unwrap();
    assert_eq!(report.last_px.as_decimal(), Decimal::from(70_000));
    assert_eq!(report.venue_position_id, None);
}

#[test]
fn operation_cursor_allocates_operation_commission_across_trades() {
    let metadata = si_futures_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let broker_order_index = Arc::new(Mutex::new(TbankBrokerOrderIndex::default()));
    {
        let mut index = broker_order_index.lock().unwrap();
        index.record_trade_order_mapping("future-trade-1", "future-order-1");
        index.record_trade_order_mapping("future-trade-2", "future-order-2");
    }
    let reports = super::fill_reports_from_cursor_operation_with_instruments(
        "TBANK-001".into(),
        &OperationItem {
            r#type: TbankOperationType::Buy as i32,
            instrument_uid: metadata.instrument_uid.clone(),
            ticker: metadata.ticker.clone(),
            class_code: metadata.class_code.clone(),
            commission: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 10,
                ..MoneyValue::default()
            }),
            trades_info: Some(OperationItemTrades {
                trades: vec![
                    OperationItemTrade {
                        num: "future-trade-1".to_string(),
                        quantity: 2,
                        price: Some(MoneyValue {
                            currency: "rub".to_string(),
                            units: 100,
                            ..MoneyValue::default()
                        }),
                        ..OperationItemTrade::default()
                    },
                    OperationItemTrade {
                        num: "future-trade-2".to_string(),
                        quantity: 3,
                        price: Some(MoneyValue {
                            currency: "rub".to_string(),
                            units: 200,
                            ..MoneyValue::default()
                        }),
                        ..OperationItemTrade::default()
                    },
                ],
            }),
            ..OperationItem::default()
        },
        super::current_unix_nanos(),
        Some(&instruments),
        Some(&broker_order_index),
    );

    let reports = reports.into_iter().map(Result::unwrap).collect::<Vec<_>>();
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[0].report.commission, Money::from("2.50 RUB"));
    assert_eq!(reports[1].report.commission, Money::from("7.50 RUB"));
    assert!(reports.iter().all(|report| {
        report.commission
            == crate::execution::events::TbankFillCommission::Allocated(report.report.commission)
    }));
    assert_eq!(
        reports
            .iter()
            .map(|report| report.report.commission.as_decimal())
            .sum::<Decimal>(),
        Decimal::from(10)
    );
}

#[test]
fn operation_cursor_rejects_non_positive_quantity_rows_and_keeps_valid_trade() {
    let metadata = si_futures_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let broker_order_index = Arc::new(Mutex::new(TbankBrokerOrderIndex::default()));
    broker_order_index
        .lock()
        .unwrap()
        .record_trade_order_mapping("valid-trade", "valid-order");
    let operation = OperationItem {
        id: "mixed-quantity-operation".to_string(),
        r#type: TbankOperationType::Buy as i32,
        instrument_uid: metadata.instrument_uid.clone(),
        ticker: metadata.ticker.clone(),
        class_code: metadata.class_code.clone(),
        trades_info: Some(OperationItemTrades {
            trades: vec![
                OperationItemTrade {
                    num: "negative-trade".to_string(),
                    quantity: -1,
                    price: Some(MoneyValue {
                        currency: "rub".to_string(),
                        units: 100,
                        ..MoneyValue::default()
                    }),
                    ..OperationItemTrade::default()
                },
                OperationItemTrade {
                    num: "zero-trade".to_string(),
                    quantity: 0,
                    price: Some(MoneyValue {
                        currency: "rub".to_string(),
                        units: 100,
                        ..MoneyValue::default()
                    }),
                    ..OperationItemTrade::default()
                },
                OperationItemTrade {
                    num: "valid-trade".to_string(),
                    quantity: 3,
                    price: Some(MoneyValue {
                        currency: "rub".to_string(),
                        units: 200,
                        ..MoneyValue::default()
                    }),
                    ..OperationItemTrade::default()
                },
            ],
        }),
        ..OperationItem::default()
    };

    let reports = super::fill_reports_from_cursor_operation_with_instruments(
        "TBANK-001".into(),
        &operation,
        super::current_unix_nanos(),
        Some(&instruments),
        Some(&broker_order_index),
    );

    assert_eq!(reports.len(), 3);
    let valid = reports
        .iter()
        .find_map(|report| report.as_ref().ok())
        .expect("valid trade must survive a malformed sibling row");
    assert_eq!(valid.report.trade_id.to_string(), "valid-trade");
    assert_eq!(valid.report.last_qty, Quantity::from(3));
    let invalid_quantities = reports
        .iter()
        .filter_map(|report| report.as_ref().err())
        .collect::<Vec<_>>();
    assert_eq!(invalid_quantities.len(), 2);
    assert!(invalid_quantities.iter().all(|error| {
        error
            .downcast_ref::<super::TbankFillQuantityInvalid>()
            .is_some()
    }));

    let mut zero_only = operation;
    zero_only.trades_info = Some(OperationItemTrades {
        trades: vec![OperationItemTrade {
            num: "zero-only-trade".to_string(),
            quantity: 0,
            price: Some(MoneyValue {
                currency: "rub".to_string(),
                units: 100,
                ..MoneyValue::default()
            }),
            ..OperationItemTrade::default()
        }],
    });
    let zero_only_reports = super::fill_reports_from_cursor_operation_with_instruments(
        "TBANK-001".into(),
        &zero_only,
        super::current_unix_nanos(),
        Some(&instruments),
        Some(&broker_order_index),
    );
    assert_eq!(zero_only_reports.len(), 1);
    let zero_only_error = zero_only_reports[0]
        .as_ref()
        .expect_err("zero-only trade rows must make the operation invalid");
    assert!(zero_only_error
        .downcast_ref::<super::TbankFillQuantityInvalid>()
        .is_some());
}

#[test]
fn operation_commission_rounding_stays_nonnegative_and_sums_minor_units() {
    let single_fill = super::allocate_operation_commission(
        crate::execution::events::TbankFillCommission::Reported(Money::from("0.03 RUB")),
        &[Decimal::ONE],
    )
    .unwrap();
    assert_eq!(
        single_fill,
        vec![crate::execution::events::TbankFillCommission::Reported(
            Money::from("0.03 RUB")
        )]
    );

    let commissions = super::allocate_operation_commission(
        crate::execution::events::TbankFillCommission::Reported(Money::from("0.03 RUB")),
        &[Decimal::ONE; 5],
    )
    .unwrap();
    let amounts = commissions
        .iter()
        .map(|commission| commission.amount().unwrap().as_decimal())
        .collect::<Vec<_>>();
    assert!(commissions.iter().all(|commission| matches!(
        commission,
        crate::execution::events::TbankFillCommission::Allocated(_)
    )));

    assert_eq!(
        amounts,
        vec![
            Decimal::new(1, 2),
            Decimal::new(1, 2),
            Decimal::new(1, 2),
            Decimal::ZERO,
            Decimal::ZERO,
        ]
    );
    assert!(amounts.iter().all(|amount| *amount >= Decimal::ZERO));
    assert_eq!(amounts.into_iter().sum::<Decimal>(), Decimal::new(3, 2));
}

#[test]
fn operation_cursor_rejects_partial_identity_mapping() {
    let metadata = si_futures_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let broker_order_index = Arc::new(Mutex::new(TbankBrokerOrderIndex::default()));
    broker_order_index
        .lock()
        .unwrap()
        .record_trade_order_mapping("mapped-trade", "mapped-order");
    let reports = super::fill_reports_from_cursor_operation_with_instruments(
        "TBANK-001".into(),
        &OperationItem {
            id: "unstable-operation-id".to_string(),
            r#type: TbankOperationType::Buy as i32,
            instrument_uid: metadata.instrument_uid.clone(),
            ticker: metadata.ticker.clone(),
            class_code: metadata.class_code.clone(),
            trades_info: Some(OperationItemTrades {
                trades: vec![
                    OperationItemTrade {
                        num: "mapped-trade".to_string(),
                        quantity: 1,
                        price: Some(MoneyValue {
                            currency: "rub".to_string(),
                            units: 70_000,
                            ..MoneyValue::default()
                        }),
                        ..OperationItemTrade::default()
                    },
                    OperationItemTrade {
                        num: "unmapped-trade".to_string(),
                        quantity: 1,
                        price: Some(MoneyValue {
                            currency: "rub".to_string(),
                            units: 70_000,
                            ..MoneyValue::default()
                        }),
                        ..OperationItemTrade::default()
                    },
                ],
            }),
            ..OperationItem::default()
        },
        super::current_unix_nanos(),
        Some(&instruments),
        Some(&broker_order_index),
    );

    let mut reports = reports.into_iter();
    let error = reports
        .next()
        .expect("partial operation identity must return an explicit error")
        .expect_err("operation with one unmapped trade must not return partial fills");
    assert!(error.to_string().contains("refusing a partial fill result"));
    assert!(reports.next().is_none());
}

#[test]
fn futures_order_trade_price_is_already_in_points() {
    let metadata = si_futures_metadata();
    let instruments = Arc::new(Mutex::new(HashMap::from([(
        metadata.instrument_id.clone(),
        metadata.clone(),
    )])));
    let trade = OrderTrade {
        price: Some(Quotation {
            units: 70_000,
            nano: 0,
        }),
        quantity: 1,
        trade_id: "future-trade-1".to_string(),
        ..OrderTrade::default()
    };

    let report = super::fill_report_from_order_trade(
        &OrderTrades {
            order_id: "future-order-1".to_string(),
            direction: OrderDirection::Buy as i32,
            account_id: "account-1".to_string(),
            instrument_uid: metadata.instrument_uid,
            trades: vec![trade.clone()],
            ..OrderTrades::default()
        },
        &trade,
        super::current_unix_nanos(),
        &instruments,
    )
    .unwrap();

    assert_eq!(report.last_px.as_decimal(), Decimal::from(70_000));
}

#[test]
fn trailing_stop_query_rejects_mixed_offset_units() {
    let stop = StopOrder {
        take_profit_type: TakeProfitType::Trailing as i32,
        exchange_order_type: ExchangeOrderType::Limit as i32,
        trailing_data: Some(stop_order::TrailingData {
            indent: Some(Quotation { units: 5, nano: 0 }),
            indent_type: TrailingValueType::TrailingValueAbsolute as i32,
            spread: Some(Quotation {
                units: 0,
                nano: 500_000_000,
            }),
            spread_type: TrailingValueType::TrailingValueRelative as i32,
            ..stop_order::TrailingData::default()
        }),
        ..StopOrder::default()
    };

    let error = super::trailing_params_from_stop(&stop).unwrap_err();
    assert!(error.to_string().contains("cannot be represented"));
}

#[test]
fn open_order_status_report_converts_lots_to_shares() {
    let ts_init = super::current_unix_nanos();
    let report = super::order_status_report_from_state_with_metadata(
        "account-1".into(),
        OrderState {
            order_id: "order-1".to_string(),
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew as i32,
            lots_requested: 2,
            lots_executed: 1,
            direction: OrderDirection::Buy as i32,
            order_type: crate::grpc::generated::OrderType::Market as i32,
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            ..OrderState::default()
        },
        ts_init,
        "SBER_TQBR.MOEX".parse().unwrap(),
        10,
        None,
    )
    .unwrap();

    assert_eq!(report.instrument_id.to_string(), "SBER_TQBR.MOEX");
    assert_eq!(report.time_in_force, TimeInForce::Ioc);
    assert_eq!(report.quantity.as_decimal(), Decimal::from(20));
    assert_eq!(report.filled_qty.as_decimal(), Decimal::from(10));
}

#[test]
fn order_status_fill_projection_dedupes_late_stream_fill() {
    let ts_init = super::current_unix_nanos();
    let client = test_client(TbankExecutionClientConfig::default());
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    metadata.lot = 10;
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert(metadata.instrument_id.clone(), metadata);
    let report = super::order_status_report_from_state_with_metadata(
        "account-1".into(),
        OrderState {
            order_id: "exchange-order-1".to_string(),
            order_request_id: "524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string(),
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
            ..OrderState::default()
        },
        ts_init,
        "SBER_TQBR.MOEX".parse().unwrap(),
        10,
        None,
    )
    .unwrap();

    let projected = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &report,
            "exchange-order-1",
            "SUBMIT-exchange-order-1-10",
            ts_init,
            Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156"),
            None,
            TbankFillCommissionSource::SubmitResponse,
        ))
        .unwrap()
        .unwrap();
    assert_eq!(projected.last_qty.as_decimal(), Decimal::from(10));

    let stream_report = fill_report_from_order_trade(
        &OrderTrades {
            order_id: "exchange-order-1".to_string(),
            direction: OrderDirection::Buy as i32,
            account_id: "account-1".to_string(),
            instrument_uid: "sber-uid".to_string(),
            figi: "BBG004730N88".to_string(),
            trades: Vec::new(),
            ..OrderTrades::default()
        },
        &OrderTrade {
            price: Some(Quotation {
                units: 275,
                nano: 0,
            }),
            quantity: 10,
            trade_id: "trade-1".to_string(),
            ..OrderTrade::default()
        },
        ts_init,
        &client.runtime.instruments,
    )
    .unwrap();
    assert!(
        client
            .runtime
            .project_trade_fill_report(stream_report)
            .unwrap()
            .is_none()
    );
}

#[test]
fn order_status_fill_projection_requires_execution_average_price() {
    let client = test_client(TbankExecutionClientConfig::default());
    let ts = super::current_unix_nanos();
    let report = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Limit,
        TimeInForce::Day,
        OrderStatus::Filled,
        Quantity::from(10),
        Quantity::from(10),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_price(Price::from("100"));

    assert!(
        client
            .runtime
            .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
                &report,
                "venue-order-1",
                "synthetic-trade-stream",
                ts,
                Some("client-order-1"),
                None,
                TbankFillCommissionSource::OrderStateQuery,
            ),)
            .unwrap()
            .is_none()
    );
    assert!(
        client
            .runtime
            .fill_projection
            .lock()
            .unwrap()
            .orders
            .is_empty()
    );
}

#[test]
fn cumulative_order_status_fill_uses_incremental_cumulative_notional() {
    let client = test_client(TbankExecutionClientConfig::default());
    let ts = super::current_unix_nanos();
    let first = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::PartiallyFilled,
        Quantity::from(10),
        Quantity::from(5),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(100));
    let first_fill = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &first,
            "venue-order-1",
            "synthetic-trade-1",
            ts,
            Some("client-order-1"),
            None,
            TbankFillCommissionSource::OrderStateQuery,
        ))
        .unwrap()
        .unwrap();
    assert_eq!(first_fill.last_qty.as_decimal(), Decimal::from(5));
    assert_eq!(first_fill.last_px.as_decimal(), Decimal::from(100));

    let second = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::Filled,
        Quantity::from(10),
        Quantity::from(10),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(105));
    let second_fill = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &second,
            "venue-order-1",
            "synthetic-trade-2",
            ts,
            Some("client-order-1"),
            None,
            TbankFillCommissionSource::OrderStateQuery,
        ))
        .unwrap()
        .unwrap();

    assert_eq!(second_fill.last_qty.as_decimal(), Decimal::from(5));
    assert_eq!(second_fill.last_px.as_decimal(), Decimal::from(110));
}

#[test]
fn repeated_cumulative_snapshot_corrects_unknown_commission_provenance() {
    let client = test_client(TbankExecutionClientConfig::default());
    let ts = super::current_unix_nanos();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    nautilus_common::live::runner::replace_data_event_sender(sender);
    client.runtime.refresh_data_event_sender();
    let report = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::Filled,
        Quantity::from(10),
        Quantity::from(10),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(100));

    let first = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &report,
            "venue-order-1",
            "synthetic-trade-stream",
            ts,
            Some("client-order-1"),
            None,
            TbankFillCommissionSource::OrderStateStream,
        ))
        .unwrap()
        .expect("the initial cumulative snapshot emits the fill");
    assert!(!first.provenance_only);
    assert_eq!(
        client
            .runtime
            .publish_order_status_fill_report(first)
            .unwrap()
            .last_qty
            .as_decimal(),
        Decimal::from(10)
    );

    let correction = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &report,
            "venue-order-1",
            "synthetic-trade-submit",
            ts,
            Some("client-order-1"),
            Some(Money::from("1.25 RUB")),
            TbankFillCommissionSource::SubmitResponse,
        ))
        .unwrap()
        .expect("a later cumulative commission must produce a provenance correction");
    assert!(correction.provenance_only);
    assert!(
        client
            .runtime
            .publish_order_status_fill_report(correction)
            .is_none()
    );

    let _initial_event = receiver.try_recv().expect("initial provenance event");
    let correction_event = receiver.try_recv().expect("commission correction event");
    assert!(matches!(
        correction_event,
        nautilus_common::messages::DataEvent::Data(
            nautilus_model::data::Data::Custom(data)
        ) if matches!(
            data.data
                .as_any()
                .downcast_ref::<crate::execution::events::TbankExecutionEvent>(),
            Some(crate::execution::events::TbankExecutionEvent::FillCommission {
                trade_id,
                status: crate::execution::events::TbankFillCommissionStatus::Allocated,
                amount: Some(amount),
                source: TbankFillCommissionSource::SubmitResponse,
                ..
            }) if trade_id == "synthetic-trade-stream" && amount == "1.25"
        )
    ));
    assert!(receiver.try_recv().is_err());
}

#[test]
fn fill_snapshot_does_not_overwrite_live_commission_with_unknown() {
    let client = test_client(TbankExecutionClientConfig::default());
    client
        .runtime
        .lifecycle_active
        .store(true, Ordering::Release);
    let ts = super::current_unix_nanos();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    nautilus_common::live::runner::replace_data_event_sender(sender);
    client.runtime.refresh_data_event_sender();
    let order = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::Filled,
        Quantity::from(10),
        Quantity::from(10),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(100));
    let live_fill = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &order,
            "venue-order-1",
            "trade-1",
            ts,
            Some("client-order-1"),
            Some(Money::from("1 RUB")),
            TbankFillCommissionSource::OrderStateQuery,
        ))
        .unwrap()
        .expect("live fill provenance is tracked");
    let _ = client.runtime.publish_order_status_fill_report(live_fill);
    assert!(matches!(
        receiver.try_recv().expect("live commission provenance"),
        nautilus_common::messages::DataEvent::Data(
            nautilus_model::data::Data::Custom(data)
        ) if matches!(
            data.data
                .as_any()
                .downcast_ref::<crate::execution::events::TbankExecutionEvent>(),
            Some(crate::execution::events::TbankExecutionEvent::FillCommission {
                status: crate::execution::events::TbankFillCommissionStatus::Allocated,
                source: TbankFillCommissionSource::OrderStateQuery,
                ..
            })
        )
    ));

    let stale_snapshot_fill = TbankFillReport::new(
        FillReport::new(
            "TBANK-001".into(),
            "SBER_TQBR.MOEX".parse().unwrap(),
            "venue-order-1".into(),
            "trade-1".into(),
            OrderSide::Buy,
            Quantity::from(10),
            Price::from("100"),
            Money::from("0 RUB"),
            LiquiditySide::NoLiquiditySide,
            Some("client-order-1".into()),
            None,
            ts,
            ts,
            Some(UUID4::new()),
        ),
        TbankFillCommission::Unknown,
        TbankFillCommissionSource::OperationsCursor,
    );
    client
        .runtime
        .publish_snapshot_fill_provenance(&[stale_snapshot_fill]);

    assert!(
        receiver.try_recv().is_err(),
        "a stale snapshot must not downgrade already published commission provenance"
    );
}

#[test]
fn fill_snapshot_upgrade_prevents_later_cumulative_commission_downgrade() {
    let client = test_client(TbankExecutionClientConfig::default());
    client
        .runtime
        .lifecycle_active
        .store(true, Ordering::Release);
    let mut receiver = bind_test_data_event_sender(&client.runtime);
    let ts = super::current_unix_nanos();
    let order = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::Filled,
        Quantity::from(10),
        Quantity::from(10),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(100));

    let live_unknown = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &order,
            "venue-order-1",
            "trade-1",
            ts,
            Some("client-order-1"),
            None,
            TbankFillCommissionSource::OrderStateStream,
        ))
        .unwrap()
        .expect("live unknown commission is tracked");
    let _ = client
        .runtime
        .publish_order_status_fill_report(live_unknown);
    assert!(matches!(
        receiver.try_recv().expect("live unknown provenance"),
        nautilus_common::messages::DataEvent::Data(
            nautilus_model::data::Data::Custom(data)
        ) if matches!(
            data.data
                .as_any()
                .downcast_ref::<crate::execution::events::TbankExecutionEvent>(),
            Some(crate::execution::events::TbankExecutionEvent::FillCommission {
                status: crate::execution::events::TbankFillCommissionStatus::Unknown,
                source: TbankFillCommissionSource::OrderStateStream,
                ..
            })
        )
    ));

    let snapshot_fill = TbankFillReport::new(
        FillReport::new(
            "TBANK-001".into(),
            "SBER_TQBR.MOEX".parse().unwrap(),
            "venue-order-1".into(),
            "trade-1".into(),
            OrderSide::Buy,
            Quantity::from(10),
            Price::from("100"),
            Money::from("1 RUB"),
            LiquiditySide::NoLiquiditySide,
            Some("client-order-1".into()),
            None,
            ts,
            ts,
            Some(UUID4::new()),
        ),
        TbankFillCommission::Reported(Money::from("1 RUB")),
        TbankFillCommissionSource::OperationsCursor,
    );
    client
        .runtime
        .publish_snapshot_fill_provenance(&[snapshot_fill]);
    assert!(matches!(
        receiver.try_recv().expect("snapshot commission upgrade"),
        nautilus_common::messages::DataEvent::Data(
            nautilus_model::data::Data::Custom(data)
        ) if matches!(
            data.data
                .as_any()
                .downcast_ref::<crate::execution::events::TbankExecutionEvent>(),
            Some(crate::execution::events::TbankExecutionEvent::FillCommission {
                status: crate::execution::events::TbankFillCommissionStatus::Reported,
                source: TbankFillCommissionSource::OperationsCursor,
                ..
            })
        )
    ));

    assert!(
        client
            .runtime
            .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
                &order,
                "venue-order-1",
                "query-trade-1",
                ts,
                Some("client-order-1"),
                Some(Money::from("1 RUB")),
                TbankFillCommissionSource::OrderStateQuery,
            ),)
            .unwrap()
            .is_none()
    );
    assert!(
        receiver.try_recv().is_err(),
        "a cumulative query must not publish Allocated after the venue-reported snapshot upgrade"
    );
}

#[test]
fn inactive_lifecycle_does_not_publish_snapshot_fill_provenance() {
    let client = test_client(TbankExecutionClientConfig::default());
    let mut receiver = bind_test_data_event_sender(&client.runtime);
    let ts = super::current_unix_nanos();
    let order = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::Filled,
        Quantity::from(10),
        Quantity::from(10),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(100));
    assert!(
        client
            .runtime
            .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
                &order,
                "venue-order-1",
                "trade-1",
                ts,
                Some("client-order-1"),
                None,
                TbankFillCommissionSource::OrderStateStream,
            ),)
            .unwrap()
            .is_some()
    );

    client
        .runtime
        .lifecycle_active
        .store(false, Ordering::Release);
    let snapshot_fill = TbankFillReport::new(
        FillReport::new(
            "TBANK-001".into(),
            "SBER_TQBR.MOEX".parse().unwrap(),
            "venue-order-1".into(),
            "trade-1".into(),
            OrderSide::Buy,
            Quantity::from(10),
            Price::from("100"),
            Money::from("1 RUB"),
            LiquiditySide::NoLiquiditySide,
            Some("client-order-1".into()),
            None,
            ts,
            ts,
            Some(UUID4::new()),
        ),
        TbankFillCommission::Reported(Money::from("1 RUB")),
        TbankFillCommissionSource::OperationsCursor,
    );
    client
        .runtime
        .publish_snapshot_fill_provenance(&[snapshot_fill]);

    assert!(receiver.try_recv().is_err());
}

#[test]
fn cumulative_commission_corrects_single_unknown_partial_fill_with_new_snapshot_id() {
    let client = test_client(TbankExecutionClientConfig::default());
    let ts = super::current_unix_nanos();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    nautilus_common::live::runner::replace_data_event_sender(sender);
    client.runtime.refresh_data_event_sender();

    let partial = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::PartiallyFilled,
        Quantity::from(10),
        Quantity::from(5),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(100));
    let known = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &partial,
            "venue-order-1",
            "known-partial-fill",
            ts,
            Some("client-order-1"),
            Some(Money::from("0.25 RUB")),
            TbankFillCommissionSource::OrderStateStream,
        ))
        .unwrap()
        .expect("known partial fill emits once");
    let known = client
        .runtime
        .publish_order_status_fill_report(known)
        .unwrap();
    assert_eq!(known.last_qty.as_decimal(), Decimal::from(5));

    let filled = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::Filled,
        Quantity::from(10),
        Quantity::from(10),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::new(1_025, 1));
    let unknown = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &filled,
            "venue-order-1",
            "unknown-partial-fill",
            ts,
            Some("client-order-1"),
            None,
            TbankFillCommissionSource::OrderStateStream,
        ))
        .unwrap()
        .expect("unknown partial fill emits once");
    let unknown = client
        .runtime
        .publish_order_status_fill_report(unknown)
        .unwrap();
    assert_eq!(unknown.last_qty.as_decimal(), Decimal::from(5));
    assert_eq!(unknown.commission.as_decimal(), Decimal::ZERO);

    let correction = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &filled,
            "venue-order-1",
            "new-cumulative-query-id",
            ts,
            Some("client-order-1"),
            Some(Money::from("1.25 RUB")),
            TbankFillCommissionSource::OrderStateQuery,
        ))
        .unwrap()
        .expect("the sole unknown partial fill is corrected from the cumulative commission");
    assert!(correction.provenance_only);
    assert_eq!(correction.trade_id.to_string(), "unknown-partial-fill");
    assert_eq!(correction.last_qty.as_decimal(), Decimal::from(5));
    assert_eq!(
        correction.commission,
        crate::execution::events::TbankFillCommission::Allocated(Money::from("1 RUB"))
    );
    assert!(
        client
            .runtime
            .publish_order_status_fill_report(correction)
            .is_none()
    );

    let _known_event = receiver.try_recv().expect("known fill provenance");
    let unknown_event = receiver.try_recv().expect("unknown fill provenance");
    assert!(matches!(
        unknown_event,
        nautilus_common::messages::DataEvent::Data(
            nautilus_model::data::Data::Custom(data)
        ) if matches!(
            data.data
                .as_any()
                .downcast_ref::<crate::execution::events::TbankExecutionEvent>(),
            Some(crate::execution::events::TbankExecutionEvent::FillCommission {
                trade_id,
                status: crate::execution::events::TbankFillCommissionStatus::Unknown,
                amount: None,
                ..
            }) if trade_id == "unknown-partial-fill"
        )
    ));
    let correction_event = receiver
        .try_recv()
        .expect("cumulative commission correction provenance");
    assert!(matches!(
        correction_event,
        nautilus_common::messages::DataEvent::Data(
            nautilus_model::data::Data::Custom(data)
        ) if matches!(
            data.data
                .as_any()
                .downcast_ref::<crate::execution::events::TbankExecutionEvent>(),
            Some(crate::execution::events::TbankExecutionEvent::FillCommission {
                trade_id,
                status: crate::execution::events::TbankFillCommissionStatus::Allocated,
                amount: Some(amount),
                source: TbankFillCommissionSource::OrderStateQuery,
                ..
            }) if trade_id == "unknown-partial-fill"
                && amount.parse::<Decimal>().ok() == Some(Decimal::ONE)
        )
    ));
    assert!(receiver.try_recv().is_err());
}

#[test]
fn submit_commission_correction_cannot_overtake_stream_provenance_publication() {
    let client = test_client(TbankExecutionClientConfig::default());
    client
        .runtime
        .lifecycle_active
        .store(true, std::sync::atomic::Ordering::Release);
    let ts = super::current_unix_nanos();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    nautilus_common::live::runner::replace_data_event_sender(sender);
    client.runtime.refresh_data_event_sender();

    let report = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::Filled,
        Quantity::from(10),
        Quantity::from(10),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(100));

    let (projected_tx, projected_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let stream_runtime = client.runtime.clone();
    let stream_report = report.clone();
    let stream = std::thread::spawn(move || {
        stream_runtime
            .lifecycle_active
            .run_if_active(|| {
                let fill = stream_runtime
                    .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
                        &stream_report,
                        "venue-order-1",
                        "stream-fill",
                        ts,
                        Some("client-order-1"),
                        None,
                        TbankFillCommissionSource::OrderStateStream,
                    ))
                    .unwrap()
                    .expect("stream fill is projected");
                projected_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                stream_runtime.publish_order_status_fill_report(fill)
            })
            .expect("lifecycle remains active")
    });
    projected_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("stream projection reaches the publication gate");

    let (submit_started_tx, submit_started_rx) = std::sync::mpsc::channel();
    let (submit_done_tx, submit_done_rx) = std::sync::mpsc::channel();
    let submit_runtime = client.runtime.clone();
    let submit_report = report.clone();
    let submit = std::thread::spawn(move || {
        submit_started_tx.send(()).unwrap();
        let result = super::submit::project_submit_response_fill_report(
            &submit_runtime,
            &submit_report,
            "venue-order-1",
            "submit-fill",
            ts,
            Some("client-order-1"),
            Some(Money::from("1 RUB")),
        )
        .unwrap();
        submit_done_tx.send(result).unwrap();
    });
    submit_started_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("submit correction starts");
    let completed_before_stream_publish = submit_done_rx
        .recv_timeout(std::time::Duration::from_millis(50))
        .is_ok();

    release_tx.send(()).unwrap();
    stream.join().unwrap();
    let submit_fill = submit_done_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("submit correction follows stream publication");
    submit.join().unwrap();

    assert!(
        !completed_before_stream_publish,
        "submit must wait until the earlier stream transition and event are published"
    );
    assert!(
        submit_fill.is_none(),
        "a provenance correction is not a second fill"
    );

    let stream_event = receiver.try_recv().expect("stream provenance event");
    assert!(matches!(
        stream_event,
        nautilus_common::messages::DataEvent::Data(
            nautilus_model::data::Data::Custom(data)
        ) if matches!(
            data.data
                .as_any()
                .downcast_ref::<crate::execution::events::TbankExecutionEvent>(),
            Some(crate::execution::events::TbankExecutionEvent::FillCommission {
                trade_id,
                status: crate::execution::events::TbankFillCommissionStatus::Unknown,
                ..
            }) if trade_id == "stream-fill"
        )
    ));
    let submit_event = receiver
        .try_recv()
        .expect("submit commission correction event");
    assert!(matches!(
        submit_event,
        nautilus_common::messages::DataEvent::Data(
            nautilus_model::data::Data::Custom(data)
        ) if matches!(
            data.data
                .as_any()
                .downcast_ref::<crate::execution::events::TbankExecutionEvent>(),
            Some(crate::execution::events::TbankExecutionEvent::FillCommission {
                trade_id,
                status: crate::execution::events::TbankFillCommissionStatus::Allocated,
                source: TbankFillCommissionSource::SubmitResponse,
                ..
            }) if trade_id == "stream-fill"
        )
    ));
    assert!(receiver.try_recv().is_err());
}

#[test]
fn unknown_order_side_does_not_advance_fill_projection() {
    let client = test_client(TbankExecutionClientConfig::default());
    let ts = super::current_unix_nanos();
    let unknown_side = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        None,
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::PartiallyFilled,
        Quantity::from(10),
        Quantity::from(5),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(100));

    assert!(
        client
            .runtime
            .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
                &unknown_side,
                "venue-order-1",
                "synthetic-trade-unknown-side",
                ts,
                Some("client-order-1"),
                None,
                TbankFillCommissionSource::OrderStateQuery,
            ),)
            .unwrap()
            .is_none()
    );
    assert!(
        client
            .runtime
            .fill_projection
            .lock()
            .unwrap()
            .orders
            .is_empty()
    );

    let known_side = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::PartiallyFilled,
        Quantity::from(10),
        Quantity::from(5),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(100));
    let fill = client
        .runtime
        .project_order_status_fill_report(super::TbankOrderStatusFillProjection::new(
            &known_side,
            "venue-order-1",
            "synthetic-trade-known-side",
            ts,
            Some("client-order-1"),
            None,
            TbankFillCommissionSource::OrderStateQuery,
        ))
        .unwrap()
        .expect("known side should publish the previously unprojected fill");

    assert_eq!(fill.last_qty.as_decimal(), Decimal::from(5));
}

#[tokio::test]
async fn open_order_status_report_uses_cached_uid_metadata() {
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    metadata.lot = 10;
    let mut client = test_client(TbankExecutionClientConfig::default());
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert(metadata.instrument_id.clone(), metadata);
    client.runtime.record_managed_order_context(
        "524b1a03-efdd-4cd0-bd56-7cc6570c7156",
        TbankManagedOrderContext {
            side: Some(TbankOrderSide::Buy),
            order_type: Some(TbankOrderType::Limit),
            report_order_type: None,
            time_in_force: Some(TimeInForce::Fok),
            quantity_units: Some(Decimal::from(10)),
            trailing: None,
        },
    );
    client
        .runtime
        .broker_order_index
        .lock()
        .unwrap()
        .get_or_allocate_request_mapping(
            "524b1a03-efdd-4cd0-bd56-7cc6570c7156",
            Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156"),
        )
        .unwrap();

    let report = client
        .runtime
        .order_status_report_from_state_with_lots(
            "account-1".into(),
            OrderState {
                order_id: "order-1".to_string(),
                order_request_id: "524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string(),
                execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew
                    as i32,
                lots_requested: 1,
                lots_executed: 0,
                direction: OrderDirection::Buy as i32,
                order_type: crate::grpc::generated::OrderType::Limit as i32,
                instrument_uid: "sber-uid".to_string(),
                ..OrderState::default()
            },
            super::current_unix_nanos(),
        )
        .await
        .unwrap();

    assert_eq!(report.instrument_id.to_string(), "SBER_TQBR.MOEX");
    assert_eq!(report.time_in_force, TimeInForce::Fok);
    assert_eq!(report.quantity.as_decimal(), Decimal::from(10));
}

#[tokio::test]
async fn regular_order_state_registers_embedded_trade_ids_for_reconnect_fills() {
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    let mut client = test_client(TbankExecutionClientConfig::default());
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert(metadata.instrument_id.clone(), metadata);
    let request_id = "524b1a03-efdd-4cd0-bd56-7cc6570c7156";
    client
        .runtime
        .broker_order_index
        .lock()
        .unwrap()
        .get_or_allocate_request_mapping(request_id, Some(request_id))
        .unwrap();

    let report = client
        .runtime
        .order_status_report_from_state_with_lots(
            "account-1".into(),
            crate::grpc::generated::OrderState {
                order_id: "regular-order-1".to_string(),
                order_request_id: request_id.to_string(),
                execution_report_status:
                    crate::grpc::generated::OrderExecutionReportStatus::ExecutionReportStatusNew
                        as i32,
                direction: crate::grpc::generated::OrderDirection::Buy as i32,
                order_type: crate::grpc::generated::OrderType::Limit as i32,
                instrument_uid: "sber-uid".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                stages: vec![crate::grpc::generated::OrderStage {
                    trade_id: "regular-trade-1".to_string(),
                    ..crate::grpc::generated::OrderStage::default()
                }],
                ..crate::grpc::generated::OrderState::default()
            },
            current_unix_nanos(),
        )
        .await
        .unwrap();

    assert_eq!(report.venue_order_id.to_string(), "regular-order-1");
    assert_eq!(
        client
            .runtime
            .broker_order_index
            .lock()
            .unwrap()
            .venue_order_id_for_trade_id("regular-trade-1"),
        Some("regular-order-1".to_string())
    );
}

#[tokio::test]
async fn unary_order_report_does_not_promote_unknown_broker_request_id() {
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    let mut client = test_client(TbankExecutionClientConfig::default());
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert(metadata.instrument_id.clone(), metadata);

    let report = client
        .runtime
        .order_status_report_from_state_with_lots(
            "account-1".into(),
            OrderState {
                order_id: "external-order-1".to_string(),
                order_request_id: "external-broker-uuid".to_string(),
                execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew
                    as i32,
                lots_requested: 1,
                direction: OrderDirection::Buy as i32,
                order_type: crate::grpc::generated::OrderType::Limit as i32,
                instrument_uid: "sber-uid".to_string(),
                ..OrderState::default()
            },
            current_unix_nanos(),
        )
        .await
        .unwrap();

    assert!(report.client_order_id.is_none());
    assert_eq!(report.venue_order_id.to_string(), "external-order-1");
    assert!(
        client
            .runtime
            .broker_order_index
            .lock()
            .unwrap()
            .identity_for(Some("external-broker-uuid"), None)
            .is_none()
    );
}

#[tokio::test]
async fn unary_order_report_keeps_canonical_stop_identity_for_child_alias() {
    let stop_orders_service = MockStopOrdersService::default();
    let mut stop = active_sber_stop_order("stop-order-1");
    stop.status = StopOrderStatusOption::StopOrderStatusExecuted as i32;
    stop.exchange_order_id = Some("exchange-child-1".to_string());
    *stop_orders_service.get_response.lock().unwrap() = Some(GetStopOrdersResponse {
        stop_orders: vec![stop],
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        ..TbankExecutionClientConfig::default()
    });
    client
        .runtime
        .instruments
        .lock()
        .unwrap()
        .insert(metadata.instrument_id.clone(), metadata);
    client.runtime.record_broker_order_mapping(
        TbankBrokerOrderRoute::StopOrder,
        "client-stop-1",
        "stop-order-1",
    );
    client.runtime.record_activated_stop_child_mapping(
        "client-stop-1",
        "stop-order-1",
        "exchange-child-1",
    );
    client.connect_for_queries().await.unwrap();

    let report = client
        .runtime
        .order_status_report_from_state_with_lots(
            "account-1".into(),
            OrderState {
                order_id: "exchange-child-1".to_string(),
                order_request_id: "stop-order-1".to_string(),
                execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill
                    as i32,
                lots_requested: 1,
                lots_executed: 1,
                direction: OrderDirection::Sell as i32,
                order_type: crate::grpc::generated::OrderType::Market as i32,
                instrument_uid: "sber-uid".to_string(),
                ..OrderState::default()
            },
            current_unix_nanos(),
        )
        .await
        .unwrap();

    assert_eq!(
        report.client_order_id.map(|id| id.to_string()),
        Some("client-stop-1".to_string())
    );
    assert_eq!(report.venue_order_id.to_string(), "stop-order-1");
    assert_eq!(report.order_type, OrderType::StopMarket);
    assert_eq!(report.time_in_force, TimeInForce::Gtc);
    assert_eq!(report.trigger_type, Some(TriggerType::Default));
    assert_eq!(
        client
            .runtime
            .known_broker_order_identity(Some(&ClientOrderId::from("client-stop-1")), None),
        Some(TbankBrokerOrderIdentity {
            route: TbankBrokerOrderRoute::RegularOrder,
            broker_order_id: "exchange-child-1".to_string(),
        })
    );
}

#[tonic::async_trait]
impl OrdersService for MockOrdersService {
    async fn cancel_orders(
        &self,
        _request: Request<crate::grpc::generated::CancelOrdersRequest>,
    ) -> std::result::Result<Response<crate::grpc::generated::CancelOrdersResponse>, Status> {
        Err(Status::unimplemented("bulk cancellation is not used by the execution client"))
    }

    async fn post_order(
        &self,
        request: Request<PostOrderRequest>,
    ) -> std::result::Result<Response<PostOrderResponse>, Status> {
        let request = request.into_inner();
        self.calls.lock().unwrap().push(request.clone());
        let post_gate = self.post_gate.lock().unwrap().clone();
        if let Some(gate) = post_gate {
            gate.started.notify_one();
            gate.release.notified().await;
        }
        if let Some((code, message)) = self.post_error.lock().unwrap().clone() {
            return Err(Status::new(code, message));
        }
        if let Some(response) = self.post_response.lock().unwrap().clone() {
            return Ok(Response::new(response));
        }
        Ok(Response::new(PostOrderResponse {
            order_id: "exchange-order-1".to_string(),
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew as i32,
            lots_requested: request.quantity,
            lots_executed: 0,
            direction: OrderDirection::Buy as i32,
            order_type: request.order_type,
            instrument_uid: request.instrument_id,
            order_request_id: request.order_id,
            ..PostOrderResponse::default()
        }))
    }

    async fn post_order_async(
        &self,
        request: Request<PostOrderAsyncRequest>,
    ) -> std::result::Result<Response<PostOrderAsyncResponse>, Status> {
        let request = request.into_inner();
        self.async_calls.lock().unwrap().push(request.clone());
        let gate = self.post_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.started.notify_one();
            gate.release.notified().await;
        }
        if let Some((code, message)) = self.post_error.lock().unwrap().clone() {
            return Err(Status::new(code, message));
        }
        Ok(Response::new(PostOrderAsyncResponse {
            order_request_id: request.order_id,
            execution_report_status: self.post_response.lock().unwrap().as_ref().map_or(
                OrderExecutionReportStatus::ExecutionReportStatusNew as i32, |r| r.execution_report_status),
            trade_intent_id: Some("broker-intent-1".to_string()),
        }))
    }

    async fn cancel_order(
        &self,
        request: Request<CancelOrderRequest>,
    ) -> std::result::Result<Response<CancelOrderResponse>, Status> {
        self.cancel_calls.lock().unwrap().push(request.into_inner());
        let gate = self.cancel_gate.lock().unwrap().clone();
        if let Some((started, release)) = gate {
            started.notify_one();
            release.notified().await;
        }
        if let Some((code, message)) = self.cancel_error.lock().unwrap().clone() {
            return Err(Status::new(code, message));
        }
        Ok(Response::new(CancelOrderResponse::default()))
    }

    async fn get_order_state(
        &self,
        request: Request<GetOrderStateRequest>,
    ) -> std::result::Result<Response<OrderState>, Status> {
        let request = request.into_inner();
        self.state_calls.lock().unwrap().push(request.clone());
        let gate = self.state_gate.lock().unwrap().clone();
        if let Some((started, release)) = gate {
            started.notify_one();
            release.notified().await;
        }
        let state_delay = *self.state_delay.lock().unwrap();
        if !state_delay.is_zero() {
            tokio::time::sleep(state_delay).await;
        }
        if let Some((code, message)) = self.state_error_responses.lock().unwrap().pop_front() {
            return Err(Status::new(code, message));
        }
        if let Some((code, message)) = self.state_error.lock().unwrap().clone() {
            return Err(Status::new(code, message));
        }
        Ok(Response::new(
            self.state_response
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| OrderState {
                    order_id: "exchange-order-1".to_string(),
                    order_request_id: request.order_id,
                    execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew
                        as i32,
                    lots_requested: 1,
                    lots_executed: 0,
                    direction: OrderDirection::Buy as i32,
                    order_type: crate::grpc::generated::OrderType::Market as i32,
                    instrument_uid: "sber-uid".to_string(),
                    ticker: "SBER".to_string(),
                    class_code: "TQBR".to_string(),
                    ..OrderState::default()
                }),
        ))
    }

    async fn get_orders(
        &self,
        request: Request<GetOrdersRequest>,
    ) -> std::result::Result<Response<GetOrdersResponse>, Status> {
        self.get_orders_calls.fetch_add(1, Ordering::SeqCst);
        let request = request.into_inner();
        let unfiltered = request.advanced_filters.is_none();
        self.get_orders_requests.lock().unwrap().push(request);
        if unfiltered
            && let Some(response) = self.get_orders_unfiltered_response.lock().unwrap().clone()
        {
            return Ok(Response::new(response));
        }
        self.get_orders_response
            .lock()
            .unwrap()
            .clone()
            .map(Response::new)
            .ok_or_else(|| Status::unimplemented("not used"))
    }

    async fn replace_order(
        &self,
        _request: Request<ReplaceOrderRequest>,
    ) -> std::result::Result<Response<PostOrderResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn get_max_lots(
        &self,
        _request: Request<GetMaxLotsRequest>,
    ) -> std::result::Result<Response<GetMaxLotsResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn get_order_price(
        &self,
        _request: Request<GetOrderPriceRequest>,
    ) -> std::result::Result<Response<GetOrderPriceResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }
}

#[tonic::async_trait]
impl StopOrdersService for MockStopOrdersService {
    async fn post_stop_order(
        &self,
        request: Request<PostStopOrderRequest>,
    ) -> std::result::Result<Response<PostStopOrderResponse>, Status> {
        let request = request.into_inner();
        self.post_calls.lock().unwrap().push(request.clone());
        if let Some((code, message)) = self.post_error.lock().unwrap().take() {
            return Err(Status::new(code, message));
        }
        if let Some(response) = self.post_response.lock().unwrap().clone() {
            return Ok(Response::new(response));
        }
        Ok(Response::new(PostStopOrderResponse {
            stop_order_id: "stop-order-1".to_string(),
            order_request_id: request.order_id,
            ..PostStopOrderResponse::default()
        }))
    }

    async fn get_stop_orders(
        &self,
        request: Request<GetStopOrdersRequest>,
    ) -> std::result::Result<Response<GetStopOrdersResponse>, Status> {
        self.get_calls.lock().unwrap().push(request.into_inner());
        if let Some((code, message)) = self.get_errors.lock().unwrap().pop_front() {
            return Err(Status::new(code, message));
        }
        if let Some(response) = self.get_responses.lock().unwrap().pop_front() {
            return Ok(Response::new(response));
        }
        Ok(Response::new(
            self.get_response
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_default(),
        ))
    }

    async fn cancel_stop_order(
        &self,
        request: Request<CancelStopOrderRequest>,
    ) -> std::result::Result<Response<CancelStopOrderResponse>, Status> {
        self.cancel_calls.lock().unwrap().push(request.into_inner());
        if let Some((code, message)) = self.cancel_error.lock().unwrap().clone() {
            return Err(Status::new(code, message));
        }
        Ok(Response::new(CancelStopOrderResponse::default()))
    }
}

#[tonic::async_trait]
impl OperationsService for MockOperationsService {
    async fn get_operations(
        &self,
        _request: Request<OperationsRequest>,
    ) -> std::result::Result<Response<OperationsResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn get_portfolio(
        &self,
        _request: Request<PortfolioRequest>,
    ) -> std::result::Result<Response<PortfolioResponse>, Status> {
        self.portfolio_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.portfolio_response
            .lock()
            .unwrap()
            .clone()
            .map(Response::new)
            .ok_or_else(|| Status::unimplemented("not used"))
    }

    async fn get_positions(
        &self,
        _request: Request<PositionsRequest>,
    ) -> std::result::Result<Response<PositionsResponse>, Status> {
        self.positions_response
            .lock()
            .unwrap()
            .clone()
            .map(Response::new)
            .ok_or_else(|| Status::unimplemented("not used"))
    }

    async fn get_withdraw_limits(
        &self,
        _request: Request<WithdrawLimitsRequest>,
    ) -> std::result::Result<Response<WithdrawLimitsResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn get_broker_report(
        &self,
        _request: Request<BrokerReportRequest>,
    ) -> std::result::Result<Response<BrokerReportResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn get_dividends_foreign_issuer(
        &self,
        _request: Request<GetDividendsForeignIssuerRequest>,
    ) -> std::result::Result<Response<GetDividendsForeignIssuerResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn get_operations_by_cursor(
        &self,
        request: Request<GetOperationsByCursorRequest>,
    ) -> std::result::Result<Response<GetOperationsByCursorResponse>, Status> {
        self.calls.lock().unwrap().push(request.into_inner());
        let cursor_gate = { self.cursor_gate.lock().unwrap().take() };
        if let Some((started, release)) = cursor_gate {
            started.notify_one();
            release.notified().await;
        }
        let page = self
            .pages
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| Status::internal("unexpected page request"))?;
        Ok(Response::new(page))
    }
}

#[tokio::test]
async fn submit_market_live_calls_orders_service() {
    let service = MockOrdersService::default();
    let calls = Arc::clone(&service.calls);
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
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    let client_order_id = "524b1a03-efdd-4cd0-bd56-7cc6570c7156";
    let broker_request_id = tbank_broker_request_id_for_client_order_id(client_order_id);
    let response = client
        .runtime
        .submit_order_with_recovery_deadline(
            &TbankSubmitOrder {
            submit_method: crate::execution::TbankSubmitMethod::PostOrder,
                instrument_id: "SBER_TQBR.MOEX".to_string(),
                client_order_id: client_order_id.to_string(),
                broker_request_id: broker_request_id.clone(),
                side: TbankOrderSide::Buy,
                order_type: TbankOrderType::Market,
                time_in_force: TimeInForce::Ioc,
                quantity_units: Decimal::from(20),
                limit_price: None,
                trigger_price: None,
                trailing: None,
                confirm_margin_trade: false,
            },
            &sber_metadata(),
            tokio::time::Instant::now() + SUBMIT_OUTCOME_RECOVERY_MAX_BUDGET,
        )
        .await
        .unwrap();

    assert!(matches!(response, TbankSubmitResponse::Order(_)));
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].account_id, "account-1");
    assert_eq!(calls[0].quantity, 2);
    assert_eq!(calls[0].order_id, broker_request_id);
}

#[tokio::test]
async fn repeated_nautilus_submit_reuses_deterministic_broker_request_id() {
    let service = MockOrdersService::default();
    let calls = Arc::clone(&service.calls);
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
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    let cmd = submit_order_cmd(None);
    let broker_request_id =
        tbank_broker_request_id_for_client_order_id(cmd.client_order_id.as_str());
    submit_nautilus_order_reports(&mut client.runtime, &cmd, current_unix_nanos())
        .await
        .unwrap();
    submit_nautilus_order_reports(&mut client.runtime, &cmd, current_unix_nanos())
        .await
        .unwrap();

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].order_id, calls[1].order_id);
    assert_eq!(calls[0].order_id, broker_request_id);
    assert_ne!(calls[0].order_id, cmd.client_order_id.to_string());
    assert_eq!(calls[0].order_id.len(), 36);
}

#[tokio::test]
async fn order_reconciliation_rejects_contradictory_supported_instrument_identity() {
    let client_order_id = "524b1a03-efdd-4cd0-bd56-7cc6570c7156";
    let broker_request_id = tbank_broker_request_id_for_client_order_id(client_order_id);
    let state = OrderState {
        order_id: "exchange-order-1".to_string(),
        order_request_id: broker_request_id.clone(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew as i32,
        lots_requested: 1,
        direction: OrderDirection::Buy as i32,
        order_type: crate::grpc::generated::OrderType::Market as i32,
        instrument_uid: "sber-uid".to_string(),
        ticker: "SBER".to_string(),
        class_code: "TQBR".to_string(),
        stages: vec![crate::grpc::generated::OrderStage {
            trade_id: "rejected-trade-1".to_string(),
            ..crate::grpc::generated::OrderStage::default()
        }],
        // The UID resolves to our cached SBER, but the broker response contradicts it.
        figi: "different-figi".to_string(),
        ..OrderState::default()
    };
    let orders = MockOrdersService::default();
    let get_orders_response = Arc::clone(&orders.get_orders_response);
    *orders.state_response.lock().unwrap() = Some(state.clone());
    *orders.get_orders_response.lock().unwrap() = Some(GetOrdersResponse {
        orders: vec![state],
    });
    let operations = MockOperationsService::default();
    operations
        .pages
        .lock()
        .unwrap()
        .push_back(GetOperationsByCursorResponse::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders))
            .add_service(StopOrdersServiceServer::new(MockStopOrdersService::default()))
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
        ..TbankExecutionClientConfig::default()
    });
    seed_sber_metadata(&mut client);
    {
        let mut index = client.runtime.broker_order_index.lock().unwrap();
        index.record_client_order_route(TbankBrokerOrderRoute::RegularOrder, client_order_id);
        index
            .get_or_allocate_request_mapping(client_order_id, Some(&broker_request_id))
            .unwrap();
    }
    client.connect_for_queries().await.unwrap();

    let single = <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_order_status_report(
        &client,
        &order_status_report_cmd(None, Some("exchange-order-1")),
    )
    .await;
    let bulk = <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_order_status_reports(
        &client,
        &GenerateOrderStatusReports::new(
            UUID4::new(),
            current_unix_nanos(),
            true,
            Some(InstrumentId::from("SBER_TQBR.MOEX")),
            None,
            None,
            None,
            None,
        ),
    )
    .await;
    *get_orders_response.lock().unwrap() = Some(GetOrdersResponse::default());
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    let (today, _) = current_utc_day_bounds();
    let reconnect = super::publish_reconnect_reconciliation(
        &client.runtime,
        &client.runtime.emitter,
        i128::from(today.seconds) * 1_000_000_000,
    )
    .await;
    server.abort();

    for (path, error) in [
        ("single", single.err()),
        ("bulk", bulk.err()),
        ("reconnect", reconnect.err()),
    ] {
        let error = error
            .unwrap_or_else(|| panic!("{path} must reject an incomplete order snapshot"));
        assert!(
            matches!(
                error.downcast_ref::<TbankAdapterError>(),
                Some(TbankAdapterError::InvalidInstrumentIdentity(_))
            ),
            "{path}: {error}"
        );
    }
    assert!(
        receiver.try_recv().is_err(),
        "failed reconnect must publish no reports"
    );
    let broker_order_index = client.runtime.broker_order_index.lock().unwrap();
    assert!(
        broker_order_index
            .identity_for(None, Some("exchange-order-1"))
            .is_none(),
        "rejected order snapshot must not register its venue order ID"
    );
    assert!(
        broker_order_index
            .identity_for(Some(client_order_id), None)
            .is_none(),
        "rejected order snapshot must not resolve its client order mapping"
    );
    assert_eq!(
        broker_order_index.venue_order_id_for_trade_id("rejected-trade-1"),
        None,
        "rejected order snapshot must not register its embedded trade ID"
    );
}

#[tokio::test]
async fn generate_order_status_report_queries_tbank_request_id_for_client_order_id() {
    let client_order_id = "524b1a03-efdd-4cd0-bd56-7cc6570c7156";
    let broker_request_id = tbank_broker_request_id_for_client_order_id(client_order_id);
    run_order_status_report_query_test(
        order_status_report_cmd(Some(client_order_id), None),
        OrderIdType::Request,
        broker_request_id.as_str(),
    )
    .await;
}

#[tokio::test]
async fn generate_order_status_report_prefers_exchange_id_when_venue_order_id_is_known() {
    run_order_status_report_query_test(
        order_status_report_cmd(
            Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156"),
            Some("exchange-order-1"),
        ),
        OrderIdType::Exchange,
        "exchange-order-1",
    )
    .await;
}

#[tokio::test]
async fn generate_order_status_report_routes_known_stop_venue_order_id_to_stop_orders_service() {
    let orders_service = MockOrdersService::default();
    let state_calls = Arc::clone(&orders_service.state_calls);
    let stop_orders_service = MockStopOrdersService::default();
    let get_calls = Arc::clone(&stop_orders_service.get_calls);
    *stop_orders_service.get_response.lock().unwrap() = Some(GetStopOrdersResponse {
        stop_orders: vec![active_sber_stop_order("stop-order-1")],
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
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
    seed_sber_metadata(&mut client);
    client
        .runtime
        .record_broker_order_id(TbankBrokerOrderRoute::StopOrder, "stop-order-1");
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    let report =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_order_status_report(
            &client,
            &order_status_report_cmd(Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156"), Some("stop-order-1")),
        )
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        report.client_order_id.map(|id| id.to_string()),
        Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string())
    );
    assert_eq!(report.venue_order_id.to_string(), "stop-order-1");
    assert_eq!(report.order_status, OrderStatus::Accepted);
    assert_eq!(state_calls.lock().unwrap().len(), 0);
    assert_reconciliation_stop_queries(&get_calls.lock().unwrap());
}

#[tokio::test]
async fn generate_order_status_report_recovers_stop_route_when_local_index_is_empty() {
    let orders_service = MockOrdersService::default();
    let state_calls = Arc::clone(&orders_service.state_calls);
    let stop_orders_service = MockStopOrdersService::default();
    let get_calls = Arc::clone(&stop_orders_service.get_calls);
    *stop_orders_service.get_response.lock().unwrap() = Some(GetStopOrdersResponse {
        stop_orders: vec![active_sber_stop_order("stop-order-1")],
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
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
    seed_sber_metadata(&mut client);
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    let report =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_order_status_report(
            &client,
            &order_status_report_cmd(
                Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156"),
                Some("stop-order-1"),
            ),
        )
        .await
        .unwrap()
        .unwrap();

    assert_eq!(report.venue_order_id.to_string(), "stop-order-1");
    assert_eq!(report.order_status, OrderStatus::Accepted);
    assert_eq!(state_calls.lock().unwrap().len(), 0);
    assert_reconciliation_stop_queries(&get_calls.lock().unwrap());
}

#[tokio::test]
async fn generate_order_status_report_resolves_executed_stop_child_after_restart_by_exchange_id() {
    let orders_service = MockOrdersService::default();
    let state_calls = Arc::clone(&orders_service.state_calls);
    *orders_service.state_response.lock().unwrap() = Some(OrderState {
        order_id: "exchange-child-1".to_string(),
        order_request_id: "stop-order-1".to_string(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lots_requested: 2,
        lots_executed: 2,
        direction: OrderDirection::Sell as i32,
        order_type: crate::grpc::generated::OrderType::Market as i32,
        instrument_uid: "sber-uid".to_string(),
        ticker: "SBER".to_string(),
        class_code: "TQBR".to_string(),
        ..OrderState::default()
    });
    let stop_orders_service = MockStopOrdersService::default();
    let mut stop = active_sber_stop_order("stop-order-1");
    stop.status = StopOrderStatusOption::StopOrderStatusExecuted as i32;
    stop.exchange_order_id = Some("exchange-child-1".to_string());
    *stop_orders_service.get_response.lock().unwrap() = Some(GetStopOrdersResponse {
        stop_orders: vec![stop],
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let client_order_id = "524b1a03-efdd-4cd9-8c1d-a464e2c835a7";
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".to_string()),
        endpoint: Some(format!("http://{addr}")),
        ..TbankExecutionClientConfig::default()
    });
    seed_sber_metadata(&mut client);
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    let report =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_order_status_report(
            &client,
            &order_status_report_cmd(Some(client_order_id), Some("exchange-child-1")),
        )
        .await
        .unwrap()
        .unwrap();

    assert_eq!(report.order_status, OrderStatus::Filled);
    assert_eq!(report.venue_order_id.to_string(), "stop-order-1");
    assert_eq!(
        report.client_order_id.map(|id| id.to_string()),
        Some(client_order_id.to_string())
    );
    let state_calls = state_calls.lock().unwrap();
    assert_eq!(state_calls.len(), 1);
    assert_eq!(state_calls[0].order_id, "exchange-child-1");
    assert_eq!(
        state_calls[0].order_id_type,
        Some(OrderIdType::Exchange as i32)
    );
}

#[tokio::test]
async fn generate_order_status_reports_recovers_old_stop_parent_before_window_filter() {
    let now = current_unix_nanos();
    let now_ns = now.as_u64();
    let (today_start, _) = current_utc_day_bounds();
    let today_start_ns = today_start.seconds as u64 * 1_000_000_000;
    let start_ns = now_ns.saturating_sub(60_000_000_000).max(today_start_ns);
    let child_ns = now_ns.saturating_sub(1);
    let timestamp = |unix_nanos: u64| prost_types::Timestamp {
        seconds: (unix_nanos / 1_000_000_000) as i64,
        nanos: (unix_nanos % 1_000_000_000) as i32,
    };

    let orders_service = MockOrdersService::default();
    let state_calls = Arc::clone(&orders_service.state_calls);
    *orders_service.get_orders_response.lock().unwrap() = Some(GetOrdersResponse::default());
    *orders_service.state_response.lock().unwrap() = Some(OrderState {
        order_id: "exchange-child-1".to_string(),
        order_request_id: "stop-order-1".to_string(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lots_requested: 2,
        lots_executed: 2,
        direction: OrderDirection::Sell as i32,
        order_type: crate::grpc::generated::OrderType::Market as i32,
        instrument_uid: "sber-uid".to_string(),
        ticker: "SBER".to_string(),
        class_code: "TQBR".to_string(),
        order_date: Some(timestamp(child_ns)),
        ..OrderState::default()
    });

    let stop_orders_service = MockStopOrdersService::default();
    let mut stop = active_sber_stop_order("stop-order-1");
    stop.status = StopOrderStatusOption::StopOrderStatusExecuted as i32;
    stop.exchange_order_id = Some("exchange-child-1".to_string());
    stop.create_date = Some(timestamp(start_ns.saturating_sub(1)));
    *stop_orders_service.get_response.lock().unwrap() = Some(GetStopOrdersResponse {
        stop_orders: vec![stop],
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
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
    seed_sber_metadata(&mut client);
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    let cmd = GenerateOrderStatusReports::new(
        UUID4::new(),
        now,
        false,
        Some("SBER_TQBR.MOEX".parse().unwrap()),
        Some(UnixNanos::from(start_ns)),
        Some(now),
        None,
        None,
    );
    let task = client.generate_order_status_reports_task(&cmd).unwrap();
    tokio::spawn(task.collection).await.unwrap();
    let reports = (task.finish)().unwrap();

    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].venue_order_id.to_string(), "stop-order-1");
    assert_eq!(reports[0].order_status, OrderStatus::Filled);
    assert_eq!(reports[0].filled_qty.as_decimal(), Decimal::from(20));
    let state_calls = state_calls.lock().unwrap();
    assert_eq!(state_calls.len(), 1);
    assert_eq!(state_calls[0].order_id, "exchange-child-1");
    assert_eq!(
        state_calls[0].order_id_type,
        Some(OrderIdType::Exchange as i32)
    );
}

#[tokio::test]
async fn generate_order_status_report_routes_known_stop_request_id_to_stop_orders_service() {
    let orders_service = MockOrdersService::default();
    let state_calls = Arc::clone(&orders_service.state_calls);
    let stop_orders_service = MockStopOrdersService::default();
    let get_calls = Arc::clone(&stop_orders_service.get_calls);
    *stop_orders_service.get_response.lock().unwrap() = Some(GetStopOrdersResponse {
        stop_orders: vec![active_sber_stop_order("stop-order-1")],
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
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
    seed_sber_metadata(&mut client);
    client.runtime.record_broker_order_mapping(
        TbankBrokerOrderRoute::StopOrder,
        "524b1a03-efdd-4cd0-bd56-7cc6570c7156",
        "stop-order-1",
    );
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    let report =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_order_status_report(
            &client,
            &order_status_report_cmd(Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156"), None),
        )
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        report.client_order_id.map(|id| id.to_string()),
        Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string())
    );
    assert_eq!(report.venue_order_id.to_string(), "stop-order-1");
    assert_eq!(report.order_status, OrderStatus::Accepted);
    assert_eq!(state_calls.lock().unwrap().len(), 0);
    assert_reconciliation_stop_queries(&get_calls.lock().unwrap());
}

#[tokio::test]
async fn query_order_routes_known_stop_order_to_stop_orders_service() {
    let orders_service = MockOrdersService::default();
    let state_calls = Arc::clone(&orders_service.state_calls);
    let stop_orders_service = MockStopOrdersService::default();
    let get_calls = Arc::clone(&stop_orders_service.get_calls);
    *stop_orders_service.get_response.lock().unwrap() = Some(GetStopOrdersResponse {
        stop_orders: vec![active_sber_stop_order("stop-order-1")],
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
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
    seed_sber_metadata(&mut client);
    client
        .runtime
        .record_broker_order_id(TbankBrokerOrderRoute::StopOrder, "stop-order-1");
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    client.runtime.emitter.set_sender(sender);
    client.connect_for_queries().await.unwrap();

    <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::query_order(
        &client,
        QueryOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("RS-SHOCK-LIVE"),
            InstrumentId::from("SBER_TQBR.MOEX"),
            ClientOrderId::from("524b1a03-efdd-4cd0-bd56-7cc6570c7156"),
            Some(VenueOrderId::from("stop-order-1")),
            UUID4::new(),
            current_unix_nanos(),
            None,
            None,
        ),
    )
    .unwrap();

    let event = tokio::time::timeout(std::time::Duration::from_secs(2), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    let ExecutionEvent::Report(ExecutionReport::Order(report)) = event else {
        panic!("expected order status report");
    };
    assert_eq!(
        report.client_order_id.map(|id| id.to_string()),
        Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string())
    );
    assert_eq!(report.venue_order_id.to_string(), "stop-order-1");
    assert_eq!(report.order_status, OrderStatus::Accepted);
    assert_eq!(state_calls.lock().unwrap().len(), 0);
    assert_reconciliation_stop_queries(&get_calls.lock().unwrap());
}

#[tokio::test]
async fn reconcile_order_by_request_id_maps_remote_open_order_to_accepted_report() {
    let service = MockOrdersService::default();
    let state_calls = Arc::clone(&service.state_calls);
    *service.state_response.lock().unwrap() = Some(OrderState {
        order_id: "exchange-order-1".to_string(),
        order_request_id: "524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew as i32,
        lots_requested: 2,
        lots_executed: 0,
        direction: OrderDirection::Buy as i32,
        order_type: crate::grpc::generated::OrderType::Limit as i32,
        instrument_uid: "sber-uid".to_string(),
        ticker: "SBER".to_string(),
        class_code: "TQBR".to_string(),
        ..OrderState::default()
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
    client.connect_for_queries().await.unwrap();
    client
        .runtime
        .broker_order_index
        .lock()
        .unwrap()
        .get_or_allocate_request_mapping(
            "524b1a03-efdd-4cd0-bd56-7cc6570c7156",
            Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156"),
        )
        .unwrap();

    let reports = client
        .runtime
        .reconcile_order_by_request_id("524b1a03-efdd-4cd0-bd56-7cc6570c7156", current_unix_nanos())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(reports.order_report.order_status, OrderStatus::Accepted);
    assert_eq!(
        reports
            .order_report
            .client_order_id
            .map(|id| id.to_string()),
        Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string())
    );
    assert_eq!(
        reports.order_report.venue_order_id.to_string(),
        "exchange-order-1"
    );
    assert!(reports.fill_reports.is_empty());
    assert!(client.task_owner.session_tasks.is_empty());
    let state_calls = state_calls.lock().unwrap();
    assert_eq!(state_calls.len(), 1);
    assert_eq!(
        state_calls[0].order_id,
        "524b1a03-efdd-4cd0-bd56-7cc6570c7156"
    );
    assert_eq!(
        state_calls[0].order_id_type,
        Some(OrderIdType::Request as i32)
    );
}

#[tokio::test]
async fn reconcile_order_by_request_id_maps_remote_fill_to_fill_report_once() {
    let service = MockOrdersService::default();
    *service.state_response.lock().unwrap() = Some(OrderState {
        order_id: "exchange-order-1".to_string(),
        order_request_id: "524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
        lots_requested: 2,
        lots_executed: 2,
        direction: OrderDirection::Buy as i32,
        order_type: crate::grpc::generated::OrderType::Market as i32,
        instrument_uid: "sber-uid".to_string(),
        ticker: "SBER".to_string(),
        class_code: "TQBR".to_string(),
        executed_order_price: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 275,
            nano: 0,
        }),
        ..OrderState::default()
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
    client
        .runtime
        .broker_order_index
        .lock()
        .unwrap()
        .get_or_allocate_request_mapping(
            "524b1a03-efdd-4cd0-bd56-7cc6570c7156",
            Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156"),
        )
        .unwrap();

    let reports = client
        .runtime
        .reconcile_order_by_request_id("524b1a03-efdd-4cd0-bd56-7cc6570c7156", current_unix_nanos())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(reports.order_report.order_status, OrderStatus::Filled);
    assert_eq!(
        reports.order_report.filled_qty.as_decimal(),
        Decimal::from(20)
    );
    assert_eq!(reports.fill_reports.len(), 1);
    assert_eq!(
        reports.fill_reports[0].venue_order_id.to_string(),
        "exchange-order-1"
    );
    assert_eq!(
        reports.fill_reports[0]
            .client_order_id
            .map(|id| id.to_string()),
        Some("524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string())
    );
    assert_eq!(
        reports.fill_reports[0].last_qty.as_decimal(),
        Decimal::from(20)
    );
    assert_eq!(
        reports.fill_reports[0].last_px.as_decimal(),
        Decimal::new(1375, 1)
    );
    assert!(client.task_owner.session_tasks.is_empty());

    let second = client
        .runtime
        .reconcile_order_by_request_id("524b1a03-efdd-4cd0-bd56-7cc6570c7156", current_unix_nanos())
        .await
        .unwrap()
        .unwrap();
    assert!(second.fill_reports.is_empty());

    let stream_report = fill_report_from_order_trade(
        &OrderTrades {
            order_id: "exchange-order-1".to_string(),
            direction: OrderDirection::Buy as i32,
            account_id: "account-1".to_string(),
            instrument_uid: "sber-uid".to_string(),
            trades: vec![OrderTrade {
                price: Some(Quotation {
                    units: 275,
                    nano: 0,
                }),
                quantity: 20,
                trade_id: "trade-1".to_string(),
                ..OrderTrade::default()
            }],
            ..OrderTrades::default()
        },
        &OrderTrade {
            price: Some(Quotation {
                units: 275,
                nano: 0,
            }),
            quantity: 20,
            trade_id: "trade-1".to_string(),
            ..OrderTrade::default()
        },
        current_unix_nanos(),
        &client.runtime.instruments,
    )
    .unwrap();
    assert!(
        client
            .runtime
            .project_trade_fill_report(stream_report)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn reconcile_order_by_request_id_emits_only_partial_fill_delta() {
    let service = MockOrdersService::default();
    let state_response = Arc::clone(&service.state_response);
    *state_response.lock().unwrap() = Some(OrderState {
        order_id: "exchange-order-1".to_string(),
        order_request_id: "524b1a03-efdd-4cd0-bd56-7cc6570c7156".to_string(),
        execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusPartiallyfill
            as i32,
        lots_requested: 3,
        lots_executed: 1,
        direction: OrderDirection::Buy as i32,
        order_type: crate::grpc::generated::OrderType::Market as i32,
        instrument_uid: "sber-uid".to_string(),
        ticker: "SBER".to_string(),
        class_code: "TQBR".to_string(),
        executed_order_price: Some(MoneyValue {
            currency: "rub".to_string(),
            units: 275,
            nano: 0,
        }),
        ..OrderState::default()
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

    let first = client
        .runtime
        .reconcile_order_by_request_id("524b1a03-efdd-4cd0-bd56-7cc6570c7156", current_unix_nanos())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.fill_reports.len(), 1);
    assert_eq!(
        first.fill_reports[0].last_qty.as_decimal(),
        Decimal::from(10)
    );

    {
        let mut state = state_response.lock().unwrap();
        let state = state.as_mut().unwrap();
        state.lots_executed = 2;
        state.execution_report_status =
            OrderExecutionReportStatus::ExecutionReportStatusPartiallyfill as i32;
    }
    let second = client
        .runtime
        .reconcile_order_by_request_id("524b1a03-efdd-4cd0-bd56-7cc6570c7156", current_unix_nanos())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.fill_reports.len(), 1);
    assert_eq!(
        second.fill_reports[0].last_qty.as_decimal(),
        Decimal::from(10)
    );

    let stream_report = fill_report_from_order_trade(
        &OrderTrades {
            order_id: "exchange-order-1".to_string(),
            direction: OrderDirection::Buy as i32,
            account_id: "account-1".to_string(),
            instrument_uid: "sber-uid".to_string(),
            trades: Vec::new(),
            ..OrderTrades::default()
        },
        &OrderTrade {
            price: Some(Quotation {
                units: 275,
                nano: 0,
            }),
            quantity: 30,
            trade_id: "trade-1".to_string(),
            ..OrderTrade::default()
        },
        current_unix_nanos(),
        &client.runtime.instruments,
    )
    .unwrap();
    let residual = client
        .runtime
        .project_trade_fill_report(stream_report)
        .unwrap()
        .unwrap();
    assert_eq!(residual.last_qty.as_decimal(), Decimal::from(10));
}

#[tokio::test]
async fn cancel_stop_order_live_calls_stop_orders_service() {
    let service = MockStopOrdersService::default();
    let calls = Arc::clone(&service.cancel_calls);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(StopOrdersServiceServer::new(service))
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
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    client
        .runtime
        .cancel_stop_order("stop-order-1")
        .await
        .unwrap();

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].account_id, "account-1");
    assert_eq!(calls[0].stop_order_id, "stop-order-1");
}

#[tokio::test]
async fn stop_order_cancel_distinguishes_local_quota_rejection_from_dispatched_failure() {
    use crate::grpc::limiter::{TbankRateLimiter, TbankRpcQuota};

    async fn use_quota_scope(
        client: &mut super::TbankExecutionClient,
        limiter: Arc<TbankRateLimiter>,
    ) {
        let channel = crate::grpc::connect_channel(
            &client.runtime.config.endpoint_uri().unwrap(),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
        let credentials = client.runtime.active_credentials.clone().unwrap();
        client.runtime.clients = Some(crate::grpc::TbankGrpcClients::new_with_quota_scope(
            channel,
            crate::grpc::TbankAuthInterceptor::new(credentials).unwrap(),
            Some(limiter),
        ));
    }

    let service = MockStopOrdersService::default();
    let cancel_calls = Arc::clone(&service.cancel_calls);
    let cancel_error = Arc::clone(&service.cancel_error);
    let get_calls = Arc::clone(&service.get_calls);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(
                crate::testing::QuotaUsersService,
            ))
            .add_service(StopOrdersServiceServer::new(service))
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
    client.connect_for_queries().await.unwrap();
    let identity = TbankBrokerOrderIdentity {
        route: TbankBrokerOrderRoute::StopOrder,
        broker_order_id: "stop-order-1".to_string(),
    };
    client.runtime.record_broker_order_mapping(
        TbankBrokerOrderRoute::StopOrder,
        "client-stop-order-1",
        &identity.broker_order_id,
    );

    let limiter = Arc::new(
        TbankRateLimiter::new(
            vec![TbankRpcQuota {
                methods: vec!["CancelStopOrder".to_string()],
                capacity: 1,
                window: std::time::Duration::from_secs(30),
            }],
            1,
        )
        .unwrap(),
    );
    limiter
        .reserve(
            "CancelStopOrder",
            false,
            tokio::time::Instant::now() + std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
    {
        let waiting_limiter = Arc::clone(&limiter);
        let waiting = waiting_limiter.reserve_guard(
            "CancelStopOrder",
            true,
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
        );
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        use_quota_scope(&mut client, limiter).await;

        let error = client
            .runtime
            .cancel_resolved_broker_order_admitted(identity.clone())
            .await
            .unwrap_err();
        assert_eq!(error.stage, super::TbankCommandStage::BeforeRpc);
        assert!(matches!(
            &error.error,
            TbankAdapterError::RateLimited(_)
        ));
        assert!(matches!(
            super::classify_command_failure(&error),
            nautilus_live::execution::failure::CommandFailure::NotSent(_)
        ));
        assert!(!client.runtime.cancellation_is_unresolved(&identity));
        assert!(cancel_calls.lock().unwrap().is_empty());
        assert!(get_calls.lock().unwrap().is_empty());
    }

    *cancel_error.lock().unwrap() = Some((Code::Unavailable, "transport failed".to_string()));
    let limiter = Arc::new(
        TbankRateLimiter::new(
            vec![TbankRpcQuota {
                methods: vec!["CancelStopOrder".to_string()],
                capacity: 1,
                window: std::time::Duration::from_secs(1),
            }],
            1,
        )
        .unwrap(),
    );
    use_quota_scope(&mut client, limiter).await;

    let error = client
        .runtime
        .cancel_stop_order(&identity.broker_order_id)
        .await
        .unwrap_err();
    assert_eq!(error.stage, super::TbankCommandStage::RpcStarted);
    assert!(matches!(
        super::classify_command_failure(&error),
        nautilus_live::execution::failure::CommandFailure::Ambiguous(_)
    ));
    assert_eq!(cancel_calls.lock().unwrap().len(), 1);
    assert!(get_calls.lock().unwrap().is_empty());
    client.disconnect_async().await.unwrap();
}

#[tokio::test]
async fn stop_order_cancel_uses_submitted_stop_mapping() {
    let mut client = test_client(TbankExecutionClientConfig::default());
    client.runtime.record_broker_order_mapping(
        TbankBrokerOrderRoute::StopOrder,
        "stop-request-1",
        "stop-order-1",
    );

    assert_eq!(
        client
            .runtime
            .resolve_cancel_target("stop-request-1", None)
            .await
            .unwrap(),
        TbankCancelTarget::Ready(TbankBrokerOrderIdentity {
            route: TbankBrokerOrderRoute::StopOrder,
            broker_order_id: "stop-order-1".to_string(),
        })
    );
    assert_eq!(
        client
            .runtime
            .resolve_cancel_target("stop-request-1", Some("stop-order-1"))
            .await
            .unwrap(),
        TbankCancelTarget::Ready(TbankBrokerOrderIdentity {
            route: TbankBrokerOrderRoute::StopOrder,
            broker_order_id: "stop-order-1".to_string(),
        })
    );
}

#[tokio::test]
async fn pending_stop_order_cancel_waits_for_broker_stop_order_id() {
    let mut client = test_client(TbankExecutionClientConfig::default());
    client
        .runtime
        .record_broker_order_route(TbankBrokerOrderRoute::StopOrder, "stop-request-1");

    assert_eq!(
        client
            .runtime
            .resolve_cancel_target("stop-request-1", None)
            .await
            .unwrap(),
        TbankCancelTarget::Pending {
            route: TbankBrokerOrderRoute::StopOrder,
            client_order_id: "stop-request-1".to_string(),
            owner: true,
        }
    );
    assert!(client.runtime.record_broker_order_mapping(
        TbankBrokerOrderRoute::StopOrder,
        "stop-request-1",
        "stop-order-1",
    ));
    assert_eq!(
        client
            .runtime
            .known_broker_order_identity(Some(&ClientOrderId::from("stop-request-1")), None),
        Some(TbankBrokerOrderIdentity {
            route: TbankBrokerOrderRoute::StopOrder,
            broker_order_id: "stop-order-1".to_string(),
        })
    );
}

#[tokio::test]
async fn pending_cancel_uses_explicit_venue_order_id_with_pending_route() {
    let mut client = test_client(TbankExecutionClientConfig::default());
    client
        .runtime
        .record_broker_order_route(TbankBrokerOrderRoute::StopOrder, "stop-request-1");

    assert_eq!(
        client
            .runtime
            .resolve_cancel_target("stop-request-1", Some("stop-order-1"))
            .await
            .unwrap(),
        TbankCancelTarget::Ready(TbankBrokerOrderIdentity {
            route: TbankBrokerOrderRoute::StopOrder,
            broker_order_id: "stop-order-1".to_string(),
        })
    );
}

#[tokio::test]
async fn cancel_without_broker_order_identity_fails_closed() {
    let mut client = test_client(TbankExecutionClientConfig::default());

    let error = client
        .runtime
        .resolve_cancel_target("client-only-order", None)
        .await
        .expect_err("client order ID must not be used as a broker order ID");

    assert!(matches!(
        error,
        TbankAdapterError::BrokerOrderIdentityUnresolved(_)
    ));
}

#[test]
fn closed_cumulative_provenance_channel_does_not_block_fill_projection() {
    let client = test_client(TbankExecutionClientConfig::default());
    let ts = super::current_unix_nanos();
    let report = OrderStatusReport::new(
        "TBANK-001".into(),
        "SBER_TQBR.MOEX".parse().unwrap(),
        Some("client-order-1".into()),
        "venue-order-1".into(),
        Some(OrderSide::Buy),
        OrderType::Market,
        TimeInForce::Day,
        OrderStatus::Filled,
        Quantity::from(10),
        Quantity::from(10),
        ts,
        ts,
        ts,
        Some(UUID4::new()),
    )
    .with_avg_px(Decimal::from(100));

    let (closed_sender, closed_receiver) = tokio::sync::mpsc::unbounded_channel();
    drop(closed_receiver);
    let closed_sender = closed_sender.into();
    let fill = client
        .runtime
        .project_order_status_fill_report_and_publish(
            super::TbankOrderStatusFillProjection::new(
                &report,
                "venue-order-1",
                "synthetic-trade-1",
                ts,
                Some("client-order-1"),
                None,
                TbankFillCommissionSource::OrderStateStream,
            ),
            Some(&closed_sender),
        )
        .unwrap()
        .expect("closed provenance channel must not suppress the execution fill");
    assert!(!fill.provenance_only);
    assert_eq!(fill.report.trade_id.to_string(), "synthetic-trade-1");
    assert_eq!(
        client.runtime.fill_projection.lock().unwrap().orders.len(),
        1
    );
}

#[tokio::test]
async fn submit_route_is_visible_before_async_broker_submit() {
    let client = test_client(TbankExecutionClientConfig::default());
    activate_test_lifecycle(&client);
    let client_order_id = ClientOrderId::from("stop-request-before-spawn");
    let runtime = client.runtime.clone();
    let mut future_runtime = runtime.clone();
    let route_runtime = runtime.clone();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    client
        .task_owner
        .spawn_mutating_command_task_with(
            &runtime,
            "test_submit_route",
            async move {
                assert_eq!(
                    future_runtime
                        .resolve_cancel_target(client_order_id.as_str(), None)
                        .await
                        .unwrap(),
                    TbankCancelTarget::Pending {
                        route: TbankBrokerOrderRoute::StopOrder,
                        client_order_id: client_order_id.to_string(),
                        owner: true,
                    }
                );
                ready_tx.send(()).unwrap();
            },
            move || {
                route_runtime.prepare_submit_route(&client_order_id, OrderType::StopMarket);
            },
            || {},
        )
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), ready_rx)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn broker_request_id_allocation_is_atomic_stable_and_collision_safe() {
    let client = test_client(TbankExecutionClientConfig::default());
    let handles = (0..16)
        .map(|_| {
            let client = client.runtime.clone();
            std::thread::spawn(move || {
                client
                    .get_or_allocate_broker_request_id("strategy-order-1")
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
    let ids = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(ids.len(), 1);
    let id = ids.into_iter().next().unwrap();
    assert!(uuid::Uuid::parse_str(id.as_str()).is_ok());

    let restarted = test_client(TbankExecutionClientConfig::default());
    assert_eq!(
        restarted
            .runtime
            .get_or_allocate_broker_request_id("strategy-order-1")
            .unwrap(),
        id
    );
}

#[test]
fn known_regular_request_id_does_not_include_stop_or_external_ids() {
    let mut index = TbankBrokerOrderIndex::default();
    let broker_request_id = "524b1a03-efdd-4cd0-bd56-7cc6570c7156";
    index
        .get_or_allocate_request_mapping("strategy-order-1", Some(broker_request_id))
        .unwrap();
    index.record_client_order_route(TbankBrokerOrderRoute::RegularOrder, "strategy-order-1");
    index.record_venue_order_id(TbankBrokerOrderRoute::StopOrder, "stop-order-1");

    assert!(index.is_known_regular_order_request_id(broker_request_id));
    assert!(!index.is_known_regular_order_request_id("stop-order-1"));
    assert!(!index.is_known_regular_order_request_id("external-request-1"));
}

#[test]
fn custom_broker_request_id_is_rejected() {
    let client = test_client(TbankExecutionClientConfig::default());
    let client_order_id = "strategy-order-1";
    let deterministic = tbank_broker_request_id_for_client_order_id(client_order_id);
    let mut order = TbankSubmitOrder {
            submit_method: crate::execution::TbankSubmitMethod::PostOrder,
        instrument_id: "SBER_TQBR.MOEX".to_string(),
        client_order_id: client_order_id.to_string(),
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
    assert_ne!(order.broker_request_id, deterministic);

    let error = client
        .runtime
        .ensure_broker_request_mapping(&order)
        .unwrap_err();
    assert!(error.to_string().contains("custom broker request id"));

    assert_eq!(
        client
            .runtime
            .get_or_allocate_broker_request_id(client_order_id)
            .unwrap(),
        deterministic
    );

    order.broker_request_id = deterministic.clone();
    client
        .runtime
        .ensure_broker_request_mapping(&order)
        .unwrap();
}

#[tokio::test]
async fn stop_order_cancel_route_recovers_from_broker_after_restart() {
    let service = MockStopOrdersService::default();
    *service.get_response.lock().unwrap() = Some(GetStopOrdersResponse {
        stop_orders: vec![active_sber_stop_order("stop-order-1")],
    });
    let get_calls = Arc::clone(&service.get_calls);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(StopOrdersServiceServer::new(service))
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

    let target = client
        .runtime
        .resolve_cancel_target("stop-order-1", Some("stop-order-1"))
        .await
        .unwrap();

    assert_eq!(
        target,
        TbankCancelTarget::Ready(TbankBrokerOrderIdentity {
            route: TbankBrokerOrderRoute::StopOrder,
            broker_order_id: "stop-order-1".to_string(),
        })
    );
    assert_eq!(get_calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn activated_stop_recovery_uses_order_request_id_without_exchange_order_id() {
    let service = MockStopOrdersService::default();
    *service.get_response.lock().unwrap() = Some(GetStopOrdersResponse {
        stop_orders: vec![active_sber_stop_order("request-shaped-stop-id")],
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(StopOrdersServiceServer::new(service))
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

    let (stop, client_order_id) = client
        .runtime
        .resolve_activated_stop_mapping("exchange-child-1", Some("request-shaped-stop-id"))
        .await
        .unwrap()
        .expect("order_request_id should recover the stop parent");
    assert_eq!(stop.stop_order_id, "request-shaped-stop-id");
    assert!(client_order_id.is_none());
    assert_eq!(
        client
            .runtime
            .broker_order_index
            .lock()
            .unwrap()
            .known_stop_broker_order_ids(),
        vec!["request-shaped-stop-id".to_string()]
    );
}

#[tokio::test]
async fn query_fills_pages_until_cursor_exhausted() {
    let service = MockOperationsService::default();
    let calls = Arc::clone(&service.calls);
    {
        let mut pages = service.pages.lock().unwrap();
        pages.push_back(GetOperationsByCursorResponse {
            has_next: true,
            next_cursor: "cursor-2".to_string(),
            items: vec![OperationItem {
                id: "operation-1".to_string(),
                ..OperationItem::default()
            }],
        });
        pages.push_back(GetOperationsByCursorResponse {
            has_next: false,
            next_cursor: String::new(),
            items: vec![OperationItem {
                id: "operation-2".to_string(),
                ..OperationItem::default()
            }],
        });
    }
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
    client
        .runtime
        .connect(&mut client.task_owner)
        .await
        .unwrap();

    let response = client
        .runtime
        .query_fills(Some("SBER_TQBR.MOEX".to_string()), None, None)
        .await
        .unwrap();

    assert!(!response.has_next);
    assert_eq!(response.next_cursor, "");
    assert_eq!(
        response
            .items
            .iter()
            .map(|item| item.id.as_str())
            .collect::<Vec<_>>(),
        vec!["operation-1", "operation-2"]
    );

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].account_id, "account-1");
    assert_eq!(calls[0].instrument_id.as_deref(), Some("SBER_TQBR.MOEX"));
    assert_eq!(calls[0].cursor, None);
    assert_eq!(calls[0].limit, Some(1000));
    assert_eq!(calls[1].cursor.as_deref(), Some("cursor-2"));
}

#[tokio::test]
async fn generate_fill_reports_returns_operation_history_trades() {
    let service = MockOperationsService::default();
    let operation_started = Arc::new(tokio::sync::Notify::new());
    let operation_release = Arc::new(tokio::sync::Notify::new());
    *service.cursor_gate.lock().unwrap() = Some((
        Arc::clone(&operation_started),
        Arc::clone(&operation_release),
    ));
    let operation_calls = Arc::clone(&service.calls);
    {
        let mut pages = service.pages.lock().unwrap();
        let response = GetOperationsByCursorResponse {
            has_next: false,
            items: vec![
                OperationItem {
                    id: "unsupported-operation".to_string(),
                    r#type: TbankOperationType::Buy as i32,
                    state: OperationState::Executed as i32,
                    instrument_uid: "unsupported-uid".to_string(),
                    figi: "unsupported-figi".to_string(),
                    ticker: "BOND".to_string(),
                    class_code: "TQTF".to_string(),
                    ..OperationItem::default()
                },
                OperationItem {
                    id: "operation-1".to_string(),
                    r#type: TbankOperationType::Buy as i32,
                    state: OperationState::Executed as i32,
                    instrument_uid: "sber-uid".to_string(),
                    figi: "BBG004730N88".to_string(),
                    ticker: "SBER".to_string(),
                    class_code: "TQBR".to_string(),
                    commission: Some(MoneyValue {
                        currency: "rub".to_string(),
                        units: 1,
                        nano: 0,
                    }),
                    trades_info: Some(OperationItemTrades {
                        trades: vec![OperationItemTrade {
                            num: "trade-1".to_string(),
                            quantity: 10,
                            price: Some(MoneyValue {
                                currency: "rub".to_string(),
                                units: 275,
                                nano: 0,
                            }),
                            ..OperationItemTrade::default()
                        }],
                    }),
                    ..OperationItem::default()
                },
                OperationItem {
                    id: "operation-without-commission".to_string(),
                    r#type: TbankOperationType::Buy as i32,
                    state: OperationState::Executed as i32,
                    instrument_uid: "sber-uid".to_string(),
                    figi: "BBG004730N88".to_string(),
                    ticker: "SBER".to_string(),
                    class_code: "TQBR".to_string(),
                    trades_info: Some(OperationItemTrades {
                        trades: vec![OperationItemTrade {
                            num: "trade-without-commission".to_string(),
                            quantity: 5,
                            price: Some(MoneyValue {
                                currency: "rub".to_string(),
                                units: 275,
                                nano: 0,
                            }),
                            ..OperationItemTrade::default()
                        }],
                    }),
                    ..OperationItem::default()
                },
            ],
            ..GetOperationsByCursorResponse::default()
        };
        pages.push_back(response.clone());
        pages.push_back(response);
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let orders_service = MockOrdersService::default();
    let stop_orders_service = MockStopOrdersService::default();
    *stop_orders_service.get_response.lock().unwrap() = Some(GetStopOrdersResponse {
        stop_orders: vec![StopOrder {
            stop_order_id: "stop-order-1".to_string(),
            status: StopOrderStatusOption::StopOrderStatusExecuted as i32,
            exchange_order_id: Some("broker-order-1".to_string()),
            ..StopOrder::default()
        }],
    });
    let order_requests = Arc::clone(&orders_service.get_orders_requests);
    *orders_service.get_orders_response.lock().unwrap() = Some(GetOrdersResponse {
        orders: vec![OrderState {
            order_id: "broker-order-1".to_string(),
            stages: vec![
                crate::grpc::generated::OrderStage {
                    trade_id: "trade-1".to_string(),
                    quantity: 10,
                    ..crate::grpc::generated::OrderStage::default()
                },
                crate::grpc::generated::OrderStage {
                    trade_id: "trade-without-commission".to_string(),
                    quantity: 5,
                    ..crate::grpc::generated::OrderStage::default()
                },
            ],
            ..OrderState::default()
        }],
    });

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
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
    seed_sber_metadata(&mut client);
    let mut out_of_scope_metadata = sber_metadata();
    out_of_scope_metadata.instrument_id = "BOND_TQTF.MOEX".to_string();
    out_of_scope_metadata.instrument_uid = "unsupported-uid".to_string();
    out_of_scope_metadata.figi = "unsupported-figi".to_string();
    out_of_scope_metadata.ticker = "BOND".to_string();
    out_of_scope_metadata.class_code = "TQTF".to_string();
    client.runtime.instruments.lock().unwrap().insert(
        out_of_scope_metadata.instrument_id.clone(),
        out_of_scope_metadata,
    );
    let (today, _) = super::current_utc_day_bounds();
    let today_start = UnixNanos::from(u64::try_from(today.seconds).unwrap() * 1_000_000_000);
    let requested_start = today_start.as_u64() + 3_600_000_000_000;
    let expected_operation_start =
        crate::common::time::unix_nanos_to_timestamp(i128::from(requested_start)).unwrap();
    let (stale_sender, mut stale_receiver) = tokio::sync::mpsc::unbounded_channel();
    // Connect before replacing the runner sender, then replace it again while the history RPC is
    // blocked. Provenance must use the channel current at publication time.
    nautilus_common::live::runner::replace_data_event_sender(stale_sender);
    client.connect_for_queries().await.unwrap();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    nautilus_common::live::runner::replace_data_event_sender(sender);

    let missing_start_error =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_fill_reports(
            &client,
            GenerateFillReports::new(
                UUID4::new(),
                current_unix_nanos(),
                None,
                None,
                None,
                None,
                None,
                None,
            ),
        )
        .await
        .expect_err("an unbounded snapshot cannot be represented completely by T-Bank");
    assert!(
        missing_start_error
            .to_string()
            .contains("requires an explicit start")
    );
    assert!(operation_calls.lock().unwrap().is_empty());
    assert!(order_requests.lock().unwrap().is_empty());

    let command = GenerateFillReports::new(
        UUID4::new(), current_unix_nanos(), None, None, Some(UnixNanos::from(requested_start)),
        None, None, None,
    );
    let task = client.generate_fill_reports_task(&command).unwrap();
    let worker = tokio::spawn(task.collection);
    tokio::time::timeout(std::time::Duration::from_secs(3), operation_started.notified())
        .await.expect("fill worker did not reach its blocked operation query");
    assert_eq!(client.runtime.report_requests.in_flight(), 1);
    let (late_sender, mut late_receiver) = tokio::sync::mpsc::unbounded_channel();
    nautilus_common::live::runner::replace_data_event_sender(late_sender);
    operation_release.notify_one();
    worker.await.unwrap();
    assert_eq!(client.runtime.report_requests.in_flight(), 0);
    assert!(late_receiver.try_recv().is_err(), "worker published before core finalization");
    let first = (task.finish)().unwrap();
    assert!(first.iter().all(|fill| !fill.is_settlement));
    let second = client.generate_fill_reports(command).await.unwrap();

    assert_eq!(first.len(), 2);
    assert_eq!(first[0].venue_order_id.to_string(), "stop-order-1");
    assert_eq!(first[0].trade_id.to_string(), "trade-1");
    assert_eq!(first[0].instrument_id.to_string(), "SBER_TQBR.MOEX");
    assert_eq!(first[0].last_qty.as_decimal(), Decimal::from(10));
    assert_eq!(first[0].last_px.as_decimal(), Decimal::from(275));
    assert_eq!(first[0].commission.as_decimal(), Decimal::ONE);
    assert_eq!(first[1].trade_id.to_string(), "trade-without-commission");
    assert_eq!(first[1].last_qty.as_decimal(), Decimal::from(5));
    assert_eq!(first[1].last_px.as_decimal(), Decimal::from(275));
    assert_eq!(first[1].commission.as_decimal(), Decimal::ZERO);
    assert_eq!(second.len(), 2, "history snapshots must be repeatable");
    assert_eq!(second[0].trade_id.to_string(), "trade-1");
    assert_eq!(second[1].trade_id.to_string(), "trade-without-commission");
    assert!(
        client
            .runtime
            .fill_projection
            .lock()
            .unwrap()
            .orders
            .is_empty(),
        "history projection must not consume the live fill ledger"
    );
    {
        let order_requests = order_requests.lock().unwrap();
        assert!(!order_requests.is_empty());
        assert_eq!(
            order_requests[0]
                .advanced_filters
                .as_ref()
                .and_then(|filters| filters.from),
            Some(today),
            "identity warmup must start at the broker's full current-day boundary"
        );
    }
    {
        let operation_calls = operation_calls.lock().unwrap();
        assert_eq!(operation_calls[0].from, Some(expected_operation_start));
    }
    for _ in 0..2 {
        assert!(matches!(
            late_receiver
                .try_recv()
                .expect("reported commission provenance on the current sender"),
            nautilus_common::messages::DataEvent::Data(
                nautilus_model::data::Data::Custom(data)
            ) if matches!(
                data.data
                    .as_any()
                    .downcast_ref::<crate::execution::events::TbankExecutionEvent>(),
                Some(crate::execution::events::TbankExecutionEvent::FillCommission {
                    trade_id,
                    status: crate::execution::events::TbankFillCommissionStatus::Reported,
                    amount: Some(_),
                    currency: Some(currency),
                    source: TbankFillCommissionSource::OperationsCursor,
                    ..
                }) if trade_id == "trade-1" && currency == "RUB"
            )
        ));
        assert!(matches!(
            late_receiver
                .try_recv()
                .expect("unknown commission provenance on the current sender"),
            nautilus_common::messages::DataEvent::Data(
                nautilus_model::data::Data::Custom(data)
            ) if matches!(
                data.data
                    .as_any()
                    .downcast_ref::<crate::execution::events::TbankExecutionEvent>(),
                Some(crate::execution::events::TbankExecutionEvent::FillCommission {
                    trade_id,
                    status: crate::execution::events::TbankFillCommissionStatus::Unknown,
                    amount: None,
                    source: TbankFillCommissionSource::OperationsCursor,
                    ..
                }) if trade_id == "trade-without-commission"
            )
        ));
    }
    assert!(
        receiver.try_recv().is_err(),
        "the replaced sender must stay unused"
    );
    assert!(late_receiver.try_recv().is_err());
    assert!(stale_receiver.try_recv().is_err());

    let before_today =
        UnixNanos::from(u64::try_from(today.seconds - 86_400).unwrap() * 1_000_000_000);
    let error =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_fill_reports(
            &client,
            GenerateFillReports::new(
                UUID4::new(),
                current_unix_nanos(),
                None,
                None,
                Some(before_today),
                None,
                None,
                None,
            ),
        )
        .await
        .expect_err("historical identity recovery must fail closed before querying operations");
    assert!(error.to_string().contains("refusing incomplete recovery"));
}

#[tokio::test]
async fn order_identity_recovery_rejects_history_before_current_day() {
    let mut client = test_client(TbankExecutionClientConfig::default());
    let (today, _) = super::current_utc_day_bounds();
    let before_today = i128::from(today.seconds - 86_400) * 1_000_000_000;

    let error = client
        .runtime
        .query_orders_since(before_today)
        .await
        .expect_err("historical identity recovery must fail closed");

    assert!(error.to_string().contains("refusing incomplete recovery"));
}

#[tokio::test]
async fn fill_report_identity_queries_only_unresolved_current_operations() {
    let operations_service = MockOperationsService::default();
    operations_service
        .pages
        .lock()
        .unwrap()
        .push_back(GetOperationsByCursorResponse {
            items: vec![OperationItem {
                id: "operation-1".to_string(),
                r#type: TbankOperationType::Buy as i32,
                state: OperationState::Executed as i32,
                instrument_uid: "sber-uid".to_string(),
                figi: "BBG004730N88".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                trades_info: Some(OperationItemTrades {
                    trades: vec![OperationItemTrade {
                        num: "trade-from-known-order".to_string(),
                        quantity: 1,
                        price: Some(MoneyValue {
                            currency: "rub".to_string(),
                            units: 275,
                            ..MoneyValue::default()
                        }),
                        ..OperationItemTrade::default()
                    }],
                }),
                ..OperationItem::default()
            }],
            ..GetOperationsByCursorResponse::default()
        });

    let orders_service = MockOrdersService::default();
    *orders_service.get_orders_response.lock().unwrap() = Some(GetOrdersResponse::default());
    let state_calls = Arc::clone(&orders_service.state_calls);
    *orders_service.state_response.lock().unwrap() = Some(OrderState {
        order_id: "regular-broker-order-1".to_string(),
        stages: vec![crate::grpc::generated::OrderStage {
            trade_id: "trade-from-known-order".to_string(),
            quantity: 1,
            ..crate::grpc::generated::OrderStage::default()
        }],
        ..OrderState::default()
    });
    let stop_orders_service = MockStopOrdersService::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
            .add_service(OperationsServiceServer::new(operations_service))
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
    seed_sber_metadata(&mut client);
    client.runtime.record_broker_order_mapping(
        TbankBrokerOrderRoute::RegularOrder,
        "client-order-1",
        "regular-broker-order-1",
    );
    client.connect_for_queries().await.unwrap();

    let (today, _) = super::current_utc_day_bounds();
    let requested_start = UnixNanos::from(u64::try_from(today.seconds).unwrap() * 1_000_000_000);
    let reports = <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_fill_reports(
        &client,
        GenerateFillReports::new(
            UUID4::new(),
            current_unix_nanos(),
            None,
            None,
            Some(requested_start),
            None,
            None,
            None,
        ),
    )
    .await
    .unwrap();

    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].venue_order_id.to_string(), "regular-broker-order-1");
    assert_eq!(reports[0].trade_id.to_string(), "trade-from-known-order");
    let state_calls = state_calls.lock().unwrap();
    assert_eq!(state_calls.len(), 1);
    assert_eq!(state_calls[0].account_id, "account-1");
    assert_eq!(state_calls[0].order_id, "operation-1");
}

#[tokio::test]
async fn mass_status_skips_identity_recovery_for_out_of_scope_operations() {
    let operations_service = MockOperationsService::default();
    operations_service
        .pages
        .lock()
        .unwrap()
        .push_back(GetOperationsByCursorResponse {
            items: vec![OperationItem {
                id: "unsupported-operation".to_string(),
                r#type: TbankOperationType::Buy as i32,
                state: OperationState::Executed as i32,
                instrument_uid: "unsupported-uid".to_string(),
                figi: "BBG-UNSUPPORTED".to_string(),
                ticker: "UNSUPPORTED".to_string(),
                class_code: "TQTF".to_string(),
                trades_info: Some(OperationItemTrades {
                    trades: vec![OperationItemTrade {
                        num: "unsupported-trade".to_string(),
                        quantity: 1,
                        price: Some(MoneyValue {
                            currency: "rub".to_string(),
                            units: 100,
                            ..MoneyValue::default()
                        }),
                        ..OperationItemTrade::default()
                    }],
                }),
                ..OperationItem::default()
            }],
            ..GetOperationsByCursorResponse::default()
        });
    *operations_service.positions_response.lock().unwrap() = Some(PositionsResponse::default());

    let orders_service = MockOrdersService::default();
    let state_calls = Arc::clone(&orders_service.state_calls);
    *orders_service.state_error.lock().unwrap() = Some((
        tonic::Code::Unavailable,
        "unexpected GetOrderState for an out-of-scope operation".to_string(),
    ));
    *orders_service.get_orders_response.lock().unwrap() = Some(GetOrdersResponse::default());
    *orders_service
        .get_orders_unfiltered_response
        .lock()
        .unwrap() = Some(GetOrdersResponse {
        orders: vec![OrderState {
            order_id: "independent-working-order".to_string(),
            instrument_uid: "sber-uid".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            direction: OrderDirection::Buy as i32,
            order_type: crate::grpc::generated::OrderType::Market as i32,
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew as i32,
            lots_requested: 1,
            order_date: Some(crate::common::time::unix_nanos_to_timestamp(i128::from(
                current_unix_nanos().as_u64(),
            ))
            .unwrap()),
            ..OrderState::default()
        }],
    });
    let stop_orders_service = MockStopOrdersService::default();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
            .add_service(OperationsServiceServer::new(operations_service))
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
    let mut sber = sber_metadata();
    sber.instrument_uid = "sber-uid".to_string();
    client.runtime.cache_instrument_metadata(sber);
    let mut unsupported = sber_metadata();
    unsupported.instrument_id = "UNSUPPORTED_TQTF.MOEX".to_string();
    unsupported.ticker = "UNSUPPORTED".to_string();
    unsupported.figi = "BBG-UNSUPPORTED".to_string();
    unsupported.instrument_uid = "unsupported-uid".to_string();
    unsupported.class_code = "TQTF".to_string();
    client.runtime.cache_instrument_metadata(unsupported);
    client.connect_for_queries().await.unwrap();

    let status =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_mass_status(
            &client,
            Some(60),
        )
        .await
        .expect("an unsupported operation must not make mass status fail")
        .unwrap();

    assert_eq!(status.order_reports().len(), 1);
    assert_eq!(
        status.order_reports()[0].venue_order_id.as_str(),
        "independent-working-order"
    );
    assert!(status.fill_reports().is_empty());
    assert!(state_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn fill_report_identity_recovers_from_operation_id_when_order_history_omits_it() {
    let operations_service = MockOperationsService::default();
    operations_service
        .pages
        .lock()
        .unwrap()
        .push_back(GetOperationsByCursorResponse {
            items: vec![OperationItem {
                id: "operation-order-lookup-id".to_string(),
                r#type: TbankOperationType::Buy as i32,
                state: OperationState::Executed as i32,
                instrument_uid: "sber-uid".to_string(),
                figi: "BBG004730N88".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                trades_info: Some(OperationItemTrades {
                    trades: vec![OperationItemTrade {
                        // Operations and Orders may expose different trade IDs. The operation
                        // ID still authoritatively resolves the owning order through GetOrderState.
                        num: "operation-trade-id".to_string(),
                        quantity: 1,
                        price: Some(MoneyValue {
                            currency: "rub".to_string(),
                            units: 275,
                            ..MoneyValue::default()
                        }),
                        ..OperationItemTrade::default()
                    }],
                }),
                ..OperationItem::default()
            }],
            ..GetOperationsByCursorResponse::default()
        });

    let orders_service = MockOrdersService::default();
    *orders_service.get_orders_response.lock().unwrap() = Some(GetOrdersResponse::default());
    let state_calls = Arc::clone(&orders_service.state_calls);
    *orders_service.state_response.lock().unwrap() = Some(OrderState {
        order_id: "regular-broker-order-from-operation".to_string(),
        stages: vec![crate::grpc::generated::OrderStage {
            trade_id: "orders-service-trade-id".to_string(),
            quantity: 1,
            ..crate::grpc::generated::OrderStage::default()
        }],
        ..OrderState::default()
    });
    let stop_orders_service = MockStopOrdersService::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
            .add_service(OperationsServiceServer::new(operations_service))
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
    seed_sber_metadata(&mut client);
    client.connect_for_queries().await.unwrap();

    let (today, _) = super::current_utc_day_bounds();
    let requested_start = UnixNanos::from(u64::try_from(today.seconds).unwrap() * 1_000_000_000);
    let reports = <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_fill_reports(
        &client,
        GenerateFillReports::new(
            UUID4::new(),
            current_unix_nanos(),
            None,
            None,
            Some(requested_start),
            None,
            None,
            None,
        ),
    )
    .await
    .unwrap();

    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].venue_order_id.to_string(), "regular-broker-order-from-operation");
    assert_eq!(reports[0].trade_id.to_string(), "operation-trade-id");
    let state_calls = state_calls.lock().unwrap();
    assert_eq!(state_calls.len(), 1);
    assert_eq!(state_calls[0].account_id, "account-1");
    assert_eq!(state_calls[0].order_id, "operation-order-lookup-id");
}

#[tokio::test]
async fn fill_report_identity_queries_operation_uuid_without_order_id_namespace() {
    let operations_service = MockOperationsService::default();
    operations_service
        .pages
        .lock()
        .unwrap()
        .push_back(GetOperationsByCursorResponse {
            items: vec![OperationItem {
                id: "operation-request-uuid".to_string(),
                r#type: TbankOperationType::Buy as i32,
                state: OperationState::Executed as i32,
                instrument_uid: "sber-uid".to_string(),
                figi: "BBG004730N88".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                trades_info: Some(OperationItemTrades {
                    trades: vec![OperationItemTrade {
                        num: "sandbox-operation-trade".to_string(),
                        quantity: 1,
                        price: Some(MoneyValue {
                            currency: "rub".to_string(),
                            units: 275,
                            ..MoneyValue::default()
                        }),
                        ..OperationItemTrade::default()
                    }],
                }),
                ..OperationItem::default()
            }],
            ..GetOperationsByCursorResponse::default()
        });

    let orders_service = MockOrdersService::default();
    *orders_service.get_orders_response.lock().unwrap() = Some(GetOrdersResponse::default());
    *orders_service.state_response.lock().unwrap() = Some(OrderState {
        order_id: "sandbox-exchange-order".to_string(),
        order_request_id: "operation-request-uuid".to_string(),
        ..OrderState::default()
    });
    let state_calls = Arc::clone(&orders_service.state_calls);
    let stop_orders_service = MockStopOrdersService::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
            .add_service(OperationsServiceServer::new(operations_service))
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
    seed_sber_metadata(&mut client);
    client.connect_for_queries().await.unwrap();
    let (today, _) = super::current_utc_day_bounds();
    let reports = <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_fill_reports(
        &client,
        GenerateFillReports::new(
            UUID4::new(),
            current_unix_nanos(),
            None,
            None,
            Some(UnixNanos::from(u64::try_from(today.seconds).unwrap() * 1_000_000_000)),
            None,
            None,
            None,
        ),
    )
    .await
    .unwrap();

    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].venue_order_id.to_string(), "sandbox-exchange-order");
    assert_eq!(reports[0].trade_id.to_string(), "sandbox-operation-trade");
    let calls = state_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].order_id, "operation-request-uuid");
    assert_eq!(calls[0].order_id_type, Some(OrderIdType::Unspecified as i32));
}

#[tokio::test]
async fn generate_mass_status_clamps_cross_day_lookback_to_current_day() {
    const NANOS_PER_DAY: u64 = 86_400 * 1_000_000_000;

    let operations_service = MockOperationsService::default();
    let operation_calls = Arc::clone(&operations_service.calls);
    operations_service
        .pages
        .lock()
        .unwrap()
        .push_back(GetOperationsByCursorResponse::default());
    *operations_service.positions_response.lock().unwrap() = Some(PositionsResponse::default());

    let orders_service = MockOrdersService::default();
    let order_requests = Arc::clone(&orders_service.get_orders_requests);
    *orders_service.get_orders_response.lock().unwrap() = Some(GetOrdersResponse::default());
    let (today, _) = super::current_utc_day_bounds();
    *orders_service
        .get_orders_unfiltered_response
        .lock()
        .unwrap() = Some(GetOrdersResponse {
        orders: vec![OrderState {
            order_id: "previous-day-working-order".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            instrument_uid: "sber-uid".to_string(),
            order_date: Some(prost_types::Timestamp {
                seconds: today.seconds - 3_600,
                nanos: 0,
            }),
            direction: OrderDirection::Buy as i32,
            order_type: crate::grpc::generated::OrderType::Market as i32,
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusNew as i32,
            lots_requested: 1,
            ..OrderState::default()
        }],
    });
    let stop_orders_service = MockStopOrdersService::default();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
            .add_service(OperationsServiceServer::new(operations_service))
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
    let mut metadata = sber_metadata();
    metadata.instrument_uid = "sber-uid".to_string();
    client.runtime.cache_instrument_metadata(metadata);
    client.connect_for_queries().await.unwrap();

    let status =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_mass_status(
            &client,
            Some(1_500),
        )
        .await
        .unwrap()
        .unwrap();

    let day_start = UnixNanos::from(status.ts_init.as_u64() / NANOS_PER_DAY * NANOS_PER_DAY);
    assert_eq!(status.lookback_start(), Some(day_start));
    assert_eq!(status.order_reports().len(), 1);
    assert_eq!(
        status.order_reports()[0].venue_order_id.as_str(),
        "previous-day-working-order"
    );
    assert!(
        !status.reports_complete(),
        "a lookback clipped to today's history must disclose incomplete coverage"
    );

    let order_requests = order_requests.lock().unwrap();
    assert!(!order_requests.is_empty());
    let requested_starts = order_requests
        .iter()
        .filter_map(|request| {
            request
                .advanced_filters
                .as_ref()
                .and_then(|filters| filters.from.as_ref())
                .map(|from| from.seconds)
        })
        .collect::<Vec<_>>();
    let day_start_seconds = (day_start.as_u64() / 1_000_000_000) as i64;
    assert_eq!(requested_starts.first().copied(), Some(day_start_seconds));
    assert!(
        requested_starts
            .iter()
            .all(|start| *start >= day_start_seconds),
        "order history starts were {requested_starts:?}"
    );
    assert_eq!(
        order_requests
            .iter()
            .filter(|request| request.advanced_filters.is_none())
            .count(),
        1,
        "the open-order request must remain unbounded by creation time"
    );
    let operation_calls = operation_calls.lock().unwrap();
    assert_eq!(operation_calls.len(), 1);
    assert_eq!(
        operation_calls[0].from,
        Some(crate::common::time::unix_nanos_to_timestamp(i128::from(day_start.as_u64())).unwrap()),
        "fill identity recovery and order history must share the clipped day boundary"
    );
}

#[tokio::test]
async fn generate_mass_status_handles_empty_order_id_as_unresolved_fill_identity() {
    let operations_service = MockOperationsService::default();
    let operation_calls = Arc::clone(&operations_service.calls);
    let operations_page = GetOperationsByCursorResponse {
        items: vec![
            OperationItem {
                id: "operation-with-order-identity".to_string(),
                r#type: TbankOperationType::Buy as i32,
                state: OperationState::Executed as i32,
                instrument_uid: "e6123145-9665-43e0-8413-cd61b8aa9b13".to_string(),
                figi: "BBG004730N88".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                commission: Some(MoneyValue {
                    currency: "rub".to_string(),
                    units: 1,
                    nano: 0,
                }),
                trades_info: Some(OperationItemTrades {
                    trades: vec![OperationItemTrade {
                        num: "mapped-trade".to_string(),
                        quantity: 1,
                        price: Some(MoneyValue {
                            currency: "rub".to_string(),
                            units: 275,
                            nano: 0,
                        }),
                        ..OperationItemTrade::default()
                    }],
                }),
                ..OperationItem::default()
            },
            OperationItem {
                id: "operation-without-order-identity".to_string(),
                r#type: TbankOperationType::Buy as i32,
                state: OperationState::Executed as i32,
                instrument_uid: "e6123145-9665-43e0-8413-cd61b8aa9b13".to_string(),
                figi: "BBG004730N88".to_string(),
                ticker: "SBER".to_string(),
                class_code: "TQBR".to_string(),
                trades_info: Some(OperationItemTrades {
                    trades: vec![OperationItemTrade {
                        num: "unmapped-trade".to_string(),
                        quantity: 1,
                        price: Some(MoneyValue {
                            currency: "rub".to_string(),
                            units: 275,
                            nano: 0,
                        }),
                        ..OperationItemTrade::default()
                    }],
                }),
                ..OperationItem::default()
            },
        ],
        ..GetOperationsByCursorResponse::default()
    };
    let operations_pages = Arc::clone(&operations_service.pages);
    operations_pages
        .lock()
        .unwrap()
        .push_back(operations_page.clone());
    *operations_service.positions_response.lock().unwrap() = Some(PositionsResponse {
        securities: vec![PositionsSecurities {
            instrument_uid: "e6123145-9665-43e0-8413-cd61b8aa9b13".to_string(),
            figi: "BBG004730N88".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            balance: 10,
            ..PositionsSecurities::default()
        }],
        ..PositionsResponse::default()
    });

    let orders_service = MockOrdersService::default();
    *orders_service.get_orders_response.lock().unwrap() = Some(GetOrdersResponse {
        orders: vec![OrderState {
            order_id: "broker-order-1".to_string(),
            instrument_uid: "e6123145-9665-43e0-8413-cd61b8aa9b13".to_string(),
            figi: "BBG004730N88".to_string(),
            ticker: "SBER".to_string(),
            class_code: "TQBR".to_string(),
            direction: OrderDirection::Buy as i32,
            order_type: crate::grpc::generated::OrderType::Market as i32,
            execution_report_status: OrderExecutionReportStatus::ExecutionReportStatusFill as i32,
            lots_requested: 1,
            lots_executed: 1,
            order_date: Some(
                crate::common::time::unix_nanos_to_timestamp(i128::from(
                    current_unix_nanos().as_u64(),
                ))
                .unwrap(),
            ),
            stages: vec![crate::grpc::generated::OrderStage {
                trade_id: "mapped-trade".to_string(),
                quantity: 1,
                ..crate::grpc::generated::OrderStage::default()
            }],
            ..OrderState::default()
        }],
    });
    *orders_service.state_response.lock().unwrap() = Some(OrderState::default());
    let state_error = Arc::clone(&orders_service.state_error);
    let stop_orders_service = MockStopOrdersService::default();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(crate::grpc::generated::users_service_server::UsersServiceServer::new(crate::testing::QuotaUsersService))
            .add_service(OrdersServiceServer::new(orders_service))
            .add_service(StopOrdersServiceServer::new(stop_orders_service))
            .add_service(OperationsServiceServer::new(operations_service))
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
    client.runtime.cache_instrument_metadata(sber_metadata());
    client.connect_for_queries().await.unwrap();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    nautilus_common::live::runner::replace_data_event_sender(sender);

    let status =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_mass_status(
            &client,
            Some(60),
        )
        .await
        .unwrap()
        .unwrap();

    assert_eq!(operation_calls.lock().unwrap().len(), 1);
    assert!(!status.reports_complete());
    assert!(status.fill_reports().is_empty());
    assert_eq!(status.order_reports().len(), 1);
    assert_eq!(
        status.order_reports()[0].venue_order_id.as_str(),
        "broker-order-1"
    );
    assert_eq!(
        status
            .position_reports()
            .values()
            .map(Vec::len)
            .sum::<usize>(),
        1
    );

    operations_pages
        .lock()
        .unwrap()
        .push_back(operations_page.clone());
    let (today, _) = super::current_utc_day_bounds();
    let requested_start = UnixNanos::from(u64::try_from(today.seconds).unwrap() * 1_000_000_000);
    let fill_error =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_fill_reports(
            &client,
            GenerateFillReports::new(
                UUID4::new(),
                current_unix_nanos(),
                None,
                None,
                Some(requested_start),
                None,
                None,
                None,
            ),
        )
        .await
        .expect_err("individual fill reports must reject unresolved identity");
    assert!(fill_error.to_string().contains("without canonical broker order identity"));

    *state_error.lock().unwrap() = Some((
        tonic::Code::NotFound,
        "50005: order not found".to_string(),
    ));
    operations_pages.lock().unwrap().push_back(operations_page);
    let absent_status =
        <TbankExecutionClient as nautilus_common::clients::ExecutionClient>::generate_mass_status(
            &client,
            Some(60),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(!absent_status.reports_complete());
    assert!(absent_status.fill_reports().is_empty());
    assert_eq!(absent_status.order_reports().len(), 1);
    assert_eq!(
        absent_status
            .position_reports()
            .values()
            .map(Vec::len)
            .sum::<usize>(),
        1
    );
    assert_eq!(operation_calls.lock().unwrap().len(), 3);
    assert!(
        receiver.try_recv().is_err(),
        "an incomplete mass-status snapshot must not publish fill provenance"
    );
}

#[tokio::test]
async fn scoped_fill_snapshot_queries_order_state_repeats_and_filters_after_commission_allocation()
{
    let orders = MockOrdersService::default();
    *orders.state_response.lock().unwrap() = Some(scoped_stage_state());
    let state_calls = Arc::clone(&orders.state_calls);
    let state_error = Arc::clone(&orders.state_error);
    let state_response = Arc::clone(&orders.state_response);
    let order_history_calls = Arc::clone(&orders.get_orders_calls);
    let operations = MockOperationsService::default();
    let operation_calls = Arc::clone(&operations.calls);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(
                crate::grpc::generated::users_service_server::UsersServiceServer::new(
                    crate::testing::QuotaUsersService,
                ),
            )
            .add_service(OrdersServiceServer::new(orders))
            .add_service(OperationsServiceServer::new(operations))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let mut client = test_client(TbankExecutionClientConfig {
        environment: TbankEnvironment::Live,
        token: Some("test-token".into()),
        account_id: Some("account-1".into()),
        endpoint: Some(format!("http://{addr}")),
        ..TbankExecutionClientConfig::default()
    });
    seed_sber_metadata(&mut client);
    client.runtime.record_broker_order_mapping(
        TbankBrokerOrderRoute::RegularOrder,
        "client-1",
        "scoped-order",
    );
    client.connect_for_queries().await.unwrap();
    for _ in 0..2 {
        let reports = ExecutionClient::generate_fill_reports(
            &client,
            GenerateFillReports::new(
                UUID4::new(),
                UnixNanos::from(300),
                None,
                Some("scoped-order".into()),
                None,
                None,
                None,
                None,
            ),
        )
        .await
        .unwrap();
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].trade_id.as_str(), "stage-a");
        assert_eq!(
            reports
                .iter()
                .map(|r| r.commission.as_decimal())
                .sum::<Decimal>(),
            Decimal::new(301, 2)
        );
    }
    let filtered = ExecutionClient::generate_fill_reports(
        &client,
        GenerateFillReports::new(
            UUID4::new(),
            UnixNanos::from(300),
            None,
            Some("scoped-order".into()),
            Some(UnixNanos::from(150)),
            None,
            None,
            None,
        ),
    )
    .await
    .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].trade_id.as_str(), "stage-b");
    assert_eq!(filtered[0].commission.as_decimal(), Decimal::new(101, 2));
    assert_eq!(state_calls.lock().unwrap().len(), 3);
    assert_eq!(order_history_calls.load(Ordering::SeqCst), 0);
    assert!(operation_calls.lock().unwrap().is_empty());
    *state_response.lock().unwrap()=Some(final_summary_state());
    let summary=ExecutionClient::generate_fill_reports(&client,GenerateFillReports::new(UUID4::new(),UnixNanos::from(300),None,Some("scoped-order".into()),Some(UnixNanos::from(0)),None,None,None)).await.unwrap();
    assert_eq!(summary.len(),1);
    assert_eq!(summary[0].ts_event,UnixNanos::from(50));
    for (start,end) in [(Some(UnixNanos::from(100)),None),(None,Some(UnixNanos::from(250)))] {
        let error=ExecutionClient::generate_fill_reports(&client,GenerateFillReports::new(UUID4::new(),UnixNanos::from(300),None,Some("scoped-order".into()),start,end,None,None)).await.unwrap_err();
        assert!(error.to_string().contains("partial execution-time window"));
    }
    *state_error.lock().unwrap() = Some((Code::NotFound, "missing scoped order".into()));
    assert!(
        ExecutionClient::generate_fill_reports(
            &client,
            GenerateFillReports::new(
                UUID4::new(),
                UnixNanos::from(300),
                None,
                Some("scoped-order".into()),
                None,
                None,
                None,
                None
            )
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn position_worker_commits_only_on_current_session_finish() {
    let service = MockOperationsService::default();
    *service.positions_response.lock().unwrap() = Some(PositionsResponse::default());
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
    let cmd = GeneratePositionStatusReports::new(UUID4::new(), current_unix_nanos(), None, None, None, None, None);
    let projection = Arc::clone(&client.runtime.position_projection);
    for id in ["SBER_TQBR.MOEX", "BOND_TQTF.MOEX"] {
        super::record_position_projection(&projection, &nautilus_model::reports::PositionStatusReport::new(
            client.account_id(), InstrumentId::from(id), PositionSide::Long, Quantity::from(1),
            UnixNanos::from(1), UnixNanos::from(1), None, None, None,
        ));
    }
    drop(client.generate_position_status_reports_task(&cmd).unwrap());
    assert_eq!(client.runtime.report_requests.in_flight(), 0);
    let stale = client.generate_position_status_reports_task(&cmd).unwrap();
    tokio::spawn(stale.collection).await.unwrap();
    client.disconnect_async().await.unwrap();
    client.connect_for_queries().await.unwrap();
    assert!((stale.finish)().is_err());
    let task = client.generate_position_status_reports_task(&cmd).unwrap();
    tokio::spawn(task.collection).await.unwrap();
    assert!(projection.lock().unwrap().values().all(|p| !p.is_flat));
    let reports = (task.finish)().unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].instrument_id, InstrumentId::from("SBER_TQBR.MOEX"));
    assert_eq!(reports[0].position_side, PositionSide::Flat);
    assert_eq!(projection.lock().unwrap().values().filter(|p| !p.is_flat).count(), 1);
}
