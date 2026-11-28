package com.dm8.cdc.connector.debezium;

import org.apache.flink.cdc.common.factories.DataSourceFactory;

/**
 * Service interface for a separately distributed DM8 Debezium implementation.
 * The adapter receives the standard Dameng source options and provides Flink CDC
 * events. It owns snapshot and schema history state and must restore offsets
 * from Flink checkpoints. It must reject unsupported options and resume modes.
 */
public interface DamengDebeziumAdapter extends DataSourceFactory {}
