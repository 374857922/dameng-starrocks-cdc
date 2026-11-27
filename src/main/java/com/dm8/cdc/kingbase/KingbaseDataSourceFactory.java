package com.dm8.cdc.kingbase;

import com.dm8.cdc.connector.config.DamengSourceConfig;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.EventSourceProvider;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 人大金仓 KingbaseES (V8/V9) Flink CDC 3.7.0 Pipeline 数据源 SPI 工厂（YAML 中
 * {@code source.type: kingbase}）。
 *
 * <p>
 * 运维前提：金仓实例需在 {@code kingbase.conf} 配置
 * {@code wal_level = logical}、{@code max_replication_slots >= 4}
 * 与 {@code max_wal_senders >= 4}，并授予连接账号 {@code REPLICATION} 或超级用户权限。
 */
public class KingbaseDataSourceFactory implements DataSourceFactory {

    public static final String IDENTIFIER = "kingbase";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> req = new HashSet<>();
        req.add(KingbaseDataSourceOptions.HOSTNAME);
        req.add(KingbaseDataSourceOptions.USERNAME);
        req.add(KingbaseDataSourceOptions.PASSWORD);
        req.add(KingbaseDataSourceOptions.TABLES);
        return req;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> opt = new HashSet<>();
        opt.add(KingbaseDataSourceOptions.PORT);
        opt.add(KingbaseDataSourceOptions.DATABASE_NAME);
        opt.add(KingbaseDataSourceOptions.TABLES_EXCLUDE);
        opt.add(KingbaseDataSourceOptions.SLOT_NAME);
        opt.add(KingbaseDataSourceOptions.DECODING_PLUGIN_NAME);
        opt.add(KingbaseDataSourceOptions.SCAN_STARTUP_MODE);
        opt.add(KingbaseDataSourceOptions.POLL_INTERVAL_MS);
        opt.add(KingbaseDataSourceOptions.SNAPSHOT_FETCH_SIZE);
        opt.add(KingbaseDataSourceOptions.SCHEMA_CHANGE_ENABLED);
        opt.add(KingbaseDataSourceOptions.SERVER_TIME_ZONE);
        return opt;
    }

    @Override
    public DataSource createDataSource(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        Configuration cfg = context.getFactoryConfiguration();

        KingbaseSourceConfig sourceConfig = new KingbaseSourceConfig(
                cfg.get(KingbaseDataSourceOptions.HOSTNAME),
                cfg.get(KingbaseDataSourceOptions.PORT),
                cfg.get(KingbaseDataSourceOptions.USERNAME),
                cfg.get(KingbaseDataSourceOptions.PASSWORD),
                cfg.get(KingbaseDataSourceOptions.DATABASE_NAME),
                DamengSourceConfig.splitPatterns(cfg.get(KingbaseDataSourceOptions.TABLES)),
                DamengSourceConfig.splitPatterns(
                        cfg.get(KingbaseDataSourceOptions.TABLES_EXCLUDE)),
                cfg.get(KingbaseDataSourceOptions.SLOT_NAME),
                cfg.get(KingbaseDataSourceOptions.DECODING_PLUGIN_NAME),
                DamengSourceConfig.StartupMode.fromString(
                        cfg.get(KingbaseDataSourceOptions.SCAN_STARTUP_MODE)),
                cfg.get(KingbaseDataSourceOptions.POLL_INTERVAL_MS),
                cfg.get(KingbaseDataSourceOptions.SNAPSHOT_FETCH_SIZE),
                cfg.get(KingbaseDataSourceOptions.SCHEMA_CHANGE_ENABLED),
                cfg.get(KingbaseDataSourceOptions.SERVER_TIME_ZONE));

        return new DataSource() {
            @Override
            public EventSourceProvider getEventSourceProvider() {
                return FlinkSourceProvider.of(new KingbaseSource(sourceConfig));
            }

            @Override
            public MetadataAccessor getMetadataAccessor() {
                return new MetadataAccessor() {
                    @Override
                    public List<String> listNamespaces() {
                        return Collections.singletonList(sourceConfig.getDatabaseName());
                    }

                    @Override
                    public List<String> listSchemas(String namespace) {
                        return Collections.singletonList("public");
                    }

                    @Override
                    public List<TableId> listTables(String namespace, String schemaName) {
                        try (Connection conn = KingbaseSource.openConnection(sourceConfig)) {
                            List<TableId> all = KingbaseSource.listMatchedTables(conn, sourceConfig);
                            if (schemaName == null || schemaName.isBlank())
                                return all;
                            return all.stream()
                                    .filter(t -> schemaName.equals(t.getSchemaName()))
                                    .collect(Collectors.toList());
                        } catch (SQLException e) {
                            throw new RuntimeException("Failed to list KingbaseES tables", e);
                        }
                    }

                    @Override
                    public Schema getTableSchema(TableId tableId) {
                        try (Connection conn = KingbaseSource.openConnection(sourceConfig)) {
                            return KingbaseSource.loadTableSchema(conn, tableId);
                        } catch (SQLException e) {
                            throw new RuntimeException("Failed to get KingbaseES schema for " + tableId, e);
                        }
                    }
                };
            }
        };
    }
}
