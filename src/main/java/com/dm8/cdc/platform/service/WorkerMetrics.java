package com.dm8.cdc.platform.service;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** Advisory metrics: unsupported counters are omitted, never reported as zero. */
final class WorkerMetrics {
    static Map<String,Object> snapshot(Path dataDir){
        var out=new LinkedHashMap<String,Object>();
        var runtime=Runtime.getRuntime();
        var heap=ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        out.put("processors",runtime.availableProcessors());
        out.put("heapUsed",heap.getUsed());
        if(heap.getMax()>0)out.put("heapMax",heap.getMax());
        out.put("uptimeMs",ManagementFactory.getRuntimeMXBean().getUptime());
        try{
            if(ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os){
                if(os.getCpuLoad()>=0)out.put("cpuLoad",os.getCpuLoad());
                if(os.getProcessCpuLoad()>=0)out.put("processCpuLoad",os.getProcessCpuLoad());
                if(os.getTotalMemorySize()>0)out.put("memoryTotal",os.getTotalMemorySize());
                if(os.getFreeMemorySize()>=0)out.put("memoryFree",os.getFreeMemorySize());
            }
        }catch(RuntimeException ignored){}
        try{
            var fs=Files.getFileStore(dataDir);out.put("diskTotal",fs.getTotalSpace());out.put("diskUsable",fs.getUsableSpace());
        }catch(java.io.IOException|RuntimeException ignored){}
        return out;
    }
}
