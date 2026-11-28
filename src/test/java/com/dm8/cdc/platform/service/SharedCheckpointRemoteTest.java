package com.dm8.cdc.platform.service;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

/** Real storage round trip; not a real Flink checkpoint or CDC recovery. */
@EnabledIfEnvironmentVariable(named="CDC_SHARED_STORAGE_IT",matches="YES")
class SharedCheckpointRemoteTest {
    @TempDir java.nio.file.Path local;

    @Test void realRemoteStoreMarkerAndRestoreSelection()throws Exception{
        var storage=SharedCheckpointStorage.fromEnvironment();
        assertNotNull(storage);
        String task="it-"+UUID.randomUUID();
        var root=new Path(System.getenv("CDC_SHARED_CHECKPOINT_URI"));
        var dir=new Path(new Path(root,System.getenv("CDC_SHARED_CHECKPOINT_ID")),task);
        var fs=dir.getFileSystem();
        try{
            assertTrue(storage.prepare(new Configuration(),task,local,"fixture-fingerprint").isEmpty());
            var chk=new Path(new Path(dir,"a".repeat(32)),"chk-17");
            fs.mkdirs(chk);
            try(var out=fs.create(new Path(chk,"_metadata"),FileSystem.WriteMode.NO_OVERWRITE)){
                out.write("synthetic-metadata-only".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
            var cfg=new Configuration();
            assertEquals(17,storage.prepare(cfg,task,local,"fixture-fingerprint").orElseThrow().id());
            assertTrue(cfg.get(StateRecoveryOptions.SAVEPOINT_PATH).endsWith("chk-17"));
            assertThrows(Exception.class,()->storage.prepare(new Configuration(),task,local,"changed"));
            assertThrows(Exception.class,()->SharedCheckpointStorage.requireLocal(local));
        }finally{
            // Only our generated test task under the dedicated CI fixture prefix.
            fs.delete(dir,true);
        }
    }
}
