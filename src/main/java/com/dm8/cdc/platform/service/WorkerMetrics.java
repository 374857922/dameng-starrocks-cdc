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
                double cpu=os.getCpuLoad(), process=os.getProcessCpuLoad();
                if(Double.isFinite(cpu)&&cpu>=0&&cpu<=1)out.put("cpuLoad",cpu);
                if(Double.isFinite(process)&&process>=0&&process<=1)out.put("processCpuLoad",process);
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
