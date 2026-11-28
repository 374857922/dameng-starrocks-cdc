package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.Semaphore;
import static org.junit.jupiter.api.Assertions.*;

class QualityCenterTest {
    @TempDir Path dir;
    static final Instant NOW=Instant.parse("2026-01-01T00:00:00Z");
    static final String TABLE="app.orders";
    static class MutableClock extends Clock {
        Instant now=NOW;
        public ZoneId getZone(){return ZoneOffset.UTC;}
        public Clock withZone(ZoneId zone){return Clock.fixed(now,zone);}
        public Instant instant(){return now;}
    }
    private static DataSourceConfig source(int port){
        var d=new DataSourceConfig();d.type="mysql";d.host="localhost";d.port=port;
        d.databaseName="app";d.username="test";d.password="fixture-password";return d;
    }
    private SyncTaskConfig task(PlatformStore store){
        var task=new SyncTaskConfig();
        task.sourceId=store.saveDataSource(source(3306)).id;
        task.sinkId=store.saveDataSource(source(3307)).id;
        task.tables=List.of(TABLE);task.tablePrimaryKeys=Map.of(TABLE,List.of("id"));
        return store.saveTask(task);
    }
    private static ParityService.Request request(){
        return new ParityService.Request(TABLE,null,null,null,List.of("1"),Map.of("1","a".repeat(64)),false);
    }
    private QualityCenter center(PlatformStore store,Clock clock){
        return new QualityCenter(dir.resolve("quality.json"),store,new ParityService(),new Semaphore(2),clock);
    }
    @Test void scheduleWindowsAndDurableClaim(){
        var store=new PlatformStore(dir.toFile(),"TestPassword@2026");
        var task=task(store);var clock=new MutableClock();
        var input=new QualityCenter.ScheduleInput(TABLE,"updated_at",60,120,15,true);
        var window=QualityCenter.window(input,NOW);
        assertEquals("2026-01-01T05:45",window.from());
        assertEquals("2026-01-01T07:45",window.to());
        assertThrows(IllegalArgumentException.class,()->QualityCenter.validateSchedule(
                new QualityCenter.ScheduleInput(TABLE,"",60,30,0,true)));
        try(var q=center(store,clock)){
            q.configure(task.id,input);assertNull(q.claimDue());
        }
        clock.now=NOW.plusSeconds(3600);
        try(var q=center(store,clock)){
            assertEquals(task.id,q.claimDue().taskId());assertNull(q.claimDue());
        }
        try(var q=center(store,clock)){assertNull(q.claimDue());assertEquals(clock.millis()+3600000,q.schedule(task.id).nextAt());}
    }
    @Test void approvalsAreSeparateExpireAndSurviveRestart(){
        var store=new PlatformStore(dir.toFile(),"TestPassword@2026");
        var task=task(store);var clock=new MutableClock();String id;
        try(var q=center(store,clock)){
            var plan=q.createPlan(task.id,"operator",request());id=plan.id();
            assertThrows(SecurityException.class,()->q.approve(task.id,id,"OPERATOR",true));
            assertThrows(IllegalStateException.class,()->q.claimRepair(task.id,id,true));
            q.approve(task.id,id,"admin2",true);
            assertThrows(IllegalStateException.class,()->q.claimRepair(task.id,id,false));
        }
        try(var q=center(store,clock)){
            assertEquals("APPROVED",q.plans(task.id).get(0).state());
            assertTrue(q.claimRepair(task.id,id,true).confirmQuiesced());
            assertThrows(IllegalStateException.class,()->q.claimRepair(task.id,id,true));
        }
        try(var q=center(store,clock)){
            assertEquals("UNKNOWN",q.plans(task.id).get(0).state());
            assertThrows(IllegalStateException.class,()->q.claimRepair(task.id,id,true));
            var p=q.createPlan(task.id,"operator",request());
            clock.now=NOW.plusMillis(QualityCenter.PLAN_TTL);
            assertThrows(IllegalStateException.class,()->q.approve(task.id,p.id(),"admin2",true));
        }
    }
    @Test void configurationChangeInvalidatesApprovedPlan(){
        var store=new PlatformStore(dir.toFile(),"TestPassword@2026");var task=task(store);
        try(var q=center(store,new MutableClock())){
            var plan=q.createPlan(task.id,"operator",request());
            q.approve(task.id,plan.id(),"admin2",true);
            task.tablePrefix="new_";store.saveTask(task);
            assertThrows(IllegalStateException.class,()->q.claimRepair(task.id,plan.id(),true));
        }
    }
}
